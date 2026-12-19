use crate::callback::OptionalCallback;
use crate::transport::TransportType;

use crate::error::{Error, Result};
use crate::packet::{HandshakePacket, Packet, PacketId};
use bytes::Bytes;
use std::sync::RwLock;
use std::time::Duration;
use std::{fmt::Debug, sync::atomic::Ordering};
use std::{
    sync::{Arc, Mutex, atomic::AtomicBool},
    time::Instant,
};

/// An `engine.io` socket which manages a connection with the server and allows
/// it to register common callbacks.
#[derive(Clone)]
pub struct Socket {
    transport: Arc<TransportType>,
    on_close: OptionalCallback<()>,
    on_data: OptionalCallback<Bytes>,
    on_error: OptionalCallback<String>,
    on_open: OptionalCallback<()>,
    on_packet: OptionalCallback<Packet>,
    connected: Arc<AtomicBool>,
    last_ping: Arc<Mutex<Instant>>,
    last_pong: Arc<Mutex<Instant>>,
    connection_data: Arc<HandshakePacket>,
    /// Since we get packets in payloads it's possible to have a state where only some of the packets have been consumed.
    remaining_packets: Arc<RwLock<Option<std::vec::IntoIter<Packet>>>>,
    max_ping_timeout: u64,
}

impl Socket {
    pub(crate) fn new(
        transport: TransportType,
        handshake: HandshakePacket,
        // 握手响应里跟着的其它包，按顺序先于新数据交给上层。
        pending: Vec<Packet>,
        on_close: OptionalCallback<()>,
        on_data: OptionalCallback<Bytes>,
        on_error: OptionalCallback<String>,
        on_open: OptionalCallback<()>,
        on_packet: OptionalCallback<Packet>,
    ) -> Self {
        let max_ping_timeout = handshake.ping_interval + handshake.ping_timeout;

        Socket {
            on_close,
            on_data,
            on_error,
            on_open,
            on_packet,
            transport: Arc::new(transport),
            connected: Arc::new(AtomicBool::default()),
            last_ping: Arc::new(Mutex::new(Instant::now())),
            last_pong: Arc::new(Mutex::new(Instant::now())),
            connection_data: Arc::new(handshake),
            remaining_packets: Arc::new(RwLock::new(Some(pending.into_iter()))),
            max_ping_timeout,
        }
    }

    /// Opens the connection to a specified server. The first Pong packet is sent
    /// to the server to trigger the Ping-cycle.
    pub fn connect(&self) -> Result<()> {
        // set the last ping to now and set the connected state
        *self.last_ping.lock()? = Instant::now();

        // emit a pong packet to keep trigger the ping cycle on the server
        // 首次 Pong 发成功才算真的连上：失败时不能留下"已连接"的假状态。
        self.emit_unchecked(Packet::new(PacketId::Pong, Bytes::new()))?;

        // SAFETY: Has valid handshake due to type
        self.connected.store(true, Ordering::Release);

        if let Some(on_open) = self.on_open.as_ref() {
            spawn_scoped!(on_open(()));
        }

        Ok(())
    }

    pub fn disconnect(&self) -> Result<()> {
        if self.connected.swap(false, Ordering::AcqRel) {
            // 先结束本地状态；尝试通知对端的写入不再走普通的连接状态检查。
            let _ = self.emit_unchecked(Packet::new(PacketId::Close, Bytes::new()));
            self.call_close_callback();
        }

        Ok(())
    }

    pub(crate) fn disconnect_with_timeout(&self, timeout: Duration) -> Result<()> {
        if !self.connected.swap(false, Ordering::AcqRel) {
            return Ok(());
        }
        let result = Instant::now()
            .checked_add(timeout)
            .ok_or(Error::WriteTimeout())
            .and_then(|deadline| {
                self.write(Packet::new(PacketId::Close, Bytes::new()), Some(deadline))
            });
        self.call_close_callback();
        result
    }

    /// Sends a packet to the server.
    pub fn emit(&self, packet: Packet) -> Result<()> {
        if !self.connected.load(Ordering::Acquire) {
            let error = Error::IllegalActionBeforeOpen();
            self.call_error_callback(format!("{}", error));
            return Err(error);
        }

        self.emit_unchecked(packet)
    }

    /// 不做连接状态检查的发送：供 `connect()` 在置位前发送首个 Pong。
    fn emit_unchecked(&self, packet: Packet) -> Result<()> {
        self.write(packet, None)
    }

    pub(crate) fn pong_until(&self, deadline: Instant) -> Result<()> {
        if !self.connected.load(Ordering::Acquire) {
            return Err(Error::IllegalActionBeforeOpen());
        }
        self.write(Packet::new(PacketId::Pong, Bytes::new()), Some(deadline))
    }

    fn write(&self, packet: Packet, deadline: Option<Instant>) -> Result<()> {
        let is_binary = packet.packet_id == PacketId::MessageBinary;

        // send a post request with the encoded payload as body
        // if this is a binary attachment, then send the raw bytes
        let data: Bytes = if is_binary {
            packet.data
        } else {
            packet.into()
        };

        let transport = self.transport.as_transport();
        let written = match deadline {
            Some(deadline) => {
                let remaining = Self::remaining(deadline)?;
                transport
                    .emit_with_timeout(data, is_binary, remaining)
                    .map_err(|error| {
                        if Instant::now() >= deadline {
                            Error::ReadDeadline()
                        } else {
                            error
                        }
                    })
            }
            None => transport.emit(data, is_binary),
        };
        if let Err(error) = written {
            self.call_error_callback(error.to_string());
            return Err(error);
        }

        Ok(())
    }

    /// Polls for next payload
    pub(crate) fn poll(&self, deadline: Option<Instant>) -> Result<Option<Packet>> {
        loop {
            if let Some(deadline) = deadline {
                Self::remaining(deadline)?;
            }
            if self.connected.load(Ordering::Acquire) {
                if self.remaining_packets.read()?.is_some() {
                    // SAFETY: checked is some above
                    let mut iter = self.remaining_packets.write()?;
                    let iter = iter.as_mut().unwrap();
                    if let Some(packet) = iter.next() {
                        return Ok(Some(packet));
                    }
                }

                // Iterator has run out of packets, get a new payload.
                // Make sure that payload is received within time_to_next_ping, as otherwise the heart
                // stopped beating and we disconnect.
                let mut timeout = Duration::from_millis(self.time_to_next_ping()?);
                if let Some(deadline) = deadline {
                    timeout = timeout.min(Self::remaining(deadline)?);
                }
                let data = self
                    .transport
                    .as_transport()
                    .poll(timeout)
                    .map_err(|error| {
                        if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
                            Error::ReadDeadline()
                        } else {
                            error
                        }
                    })?;

                if data.is_empty() {
                    continue;
                }

                let packets = self.transport.decode(data)?;
                let mut iter = packets.into_iter();

                if let Some(packet) = iter.next() {
                    *self.remaining_packets.write()? = Some(iter);
                    return Ok(Some(packet));
                }
            } else {
                return Ok(None);
            }
        }
    }

    fn remaining(deadline: Instant) -> Result<Duration> {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(Error::ReadDeadline());
        }
        Ok(remaining)
    }

    /// Calls the error callback with a given message.
    #[inline]
    fn call_error_callback(&self, text: String) {
        if let Some(function) = self.on_error.as_ref() {
            spawn_scoped!(function(text));
        }
    }

    // Check if the underlying transport client is connected.
    pub(crate) fn is_connected(&self) -> Result<bool> {
        Ok(self.connected.load(Ordering::Acquire))
    }

    pub(crate) fn pinged(&self) -> Result<()> {
        *self.last_ping.lock()? = Instant::now();
        Ok(())
    }

    /// Returns the time in milliseconds that is left until a new ping must be received.
    /// This is used to detect whether we have been disconnected from the server.
    /// See https://socket.io/docs/v4/how-it-works/#disconnection-detection
    fn time_to_next_ping(&self) -> Result<u64> {
        match Instant::now().checked_duration_since(*self.last_ping.lock()?) {
            Some(since_last_ping) => {
                let since_last_ping = since_last_ping.as_millis() as u64;
                Ok(self.max_ping_timeout.saturating_sub(since_last_ping))
            }
            None => Ok(0),
        }
    }

    pub(crate) fn handle_packet(&self, packet: Packet) {
        if let Some(on_packet) = self.on_packet.as_ref() {
            spawn_scoped!(on_packet(packet));
        }
    }

    pub(crate) fn handle_data(&self, data: Bytes) {
        if let Some(on_data) = self.on_data.as_ref() {
            spawn_scoped!(on_data(data));
        }
    }

    pub(crate) fn handle_close(&self) {
        if self.connected.swap(false, Ordering::AcqRel) {
            self.call_close_callback();
        }
    }

    fn call_close_callback(&self) {
        if let Some(on_close) = self.on_close.as_ref() {
            spawn_scoped!(on_close(()));
        }
    }
}

#[cfg_attr(tarpaulin, ignore)]
impl Debug for Socket {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.write_fmt(format_args!(
            "EngineSocket(transport: {:?}, on_error: {:?}, on_open: {:?}, on_close: {:?}, on_packet: {:?}, on_data: {:?}, connected: {:?}, last_ping: {:?}, last_pong: {:?}, connection_data: {:?})",
            self.transport,
            self.on_error,
            self.on_open,
            self.on_close,
            self.on_packet,
            self.on_data,
            self.connected,
            self.last_ping,
            self.last_pong,
            self.connection_data,
        ))
    }
}
