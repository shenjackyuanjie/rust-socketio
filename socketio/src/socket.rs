use crate::error::{Error, Result};
use crate::packet::{Packet, PacketId};
use bytes::Bytes;
use rust_engineio::{Client as EngineClient, Packet as EnginePacket, PacketId as EnginePacketId};
use std::convert::TryFrom;
use std::sync::{atomic::AtomicBool, Arc, Mutex};
use std::time::{Duration, Instant};
use std::{fmt::Debug, sync::atomic::Ordering};

use crate::attachment::{incomplete_attachment, AttachmentCollector, ATTACHMENT_TIMEOUT};

/// Handles communication in the `socket.io` protocol.
#[derive(Clone, Debug)]
pub(crate) struct Socket {
    //TODO: 0.4.0 refactor this
    engine_client: Arc<EngineClient>,
    connected: Arc<AtomicBool>,
    namespace: String,
    confirmed: Arc<Mutex<Option<Packet>>>,
    /// 一次 Socket.IO 包由"头 + 若干附件"多帧组成，必须成组发出。
    send_lock: Arc<std::sync::Mutex<()>>,
}

impl Socket {
    /// Creates an instance of `Socket`.
    pub(super) fn new(engine_client: EngineClient, namespace: String) -> Result<Self> {
        Ok(Socket {
            engine_client: Arc::new(engine_client),
            connected: Arc::new(AtomicBool::default()),
            namespace,
            confirmed: Arc::new(Mutex::new(None)),
            send_lock: Arc::new(std::sync::Mutex::new(())),
        })
    }

    /// Connects to the server. This includes a connection of the underlying
    /// engine.io client and afterwards an opening socket.io request.
    pub fn connect(&self) -> Result<()> {
        self.engine_client.connect()?;

        // store the connected value as true, if the connection process fails
        // later, the value will be updated
        self.connected.store(true, Ordering::Release);

        Ok(())
    }

    /// Disconnects from the server by sending a socket.io `Disconnect` packet. This results
    /// in the underlying engine.io transport to get closed as well.
    pub fn disconnect(&self) -> Result<()> {
        self.mark_closed();
        if self.is_engineio_connected()? {
            self.engine_client.disconnect()?;
        }
        Ok(())
    }

    /// Sends a `socket.io` packet to the server using the `engine.io` client.
    pub fn send(&self, packet: Packet) -> Result<()> {
        self.send_if(packet, || true)
    }

    pub(crate) fn send_if(&self, packet: Packet, should_send: impl FnOnce() -> bool) -> Result<()> {
        if !self.is_engineio_connected()? || !self.connected.load(Ordering::Acquire) {
            return Err(Error::IllegalActionBeforeOpen());
        }

        // 头与附件必须连续发出：两个并发请求交错会让对端按错误的顺序重组附件。
        let _sending = self.send_lock.lock()?;

        // 拿到发送锁后再查一次状态：排在前面的发送可能已经把连接标记为关闭。
        if !self.is_engineio_connected()?
            || !self.connected.load(Ordering::Acquire)
            || !should_send()
        {
            return Err(Error::IllegalActionBeforeOpen());
        }

        // the packet, encoded as an engine.io message packet
        let engine_packet = EnginePacket::new(EnginePacketId::Message, Bytes::from(&packet));
        self.write_frame(engine_packet)?;

        if let Some(attachments) = packet.attachments {
            for attachment in attachments {
                let engine_packet = EnginePacket::new(EnginePacketId::MessageBinary, attachment);
                self.write_frame(engine_packet)?;
            }
        }

        Ok(())
    }

    // A failed write can leave the peer waiting for the rest of a binary group.
    // Retire the connection before releasing send_lock; never follow with another header.
    fn write_frame(&self, packet: EnginePacket) -> Result<()> {
        if let Err(error) = self.engine_client.emit(packet) {
            self.retire();
            return Err(error.into());
        }
        Ok(())
    }

    pub(super) fn retire(&self) {
        self.mark_closed();
        let _ = self
            .engine_client
            .disconnect_with_timeout(Duration::from_secs(1));
    }

    pub(crate) fn confirm(&self, timeout: Duration) -> Result<()> {
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or(Error::NamespaceTimeout)?;
        loop {
            let packet = self
                .poll_packet(Some(deadline))
                .map_err(|error| match error {
                    Error::IncompleteResponseFromEngineIo(rust_engineio::Error::ReadDeadline()) => {
                        Error::NamespaceTimeout
                    }
                    error => error,
                })?
                .ok_or(Error::StoppedEngineIoSocket)?;
            if packet.namespace_confirmation(&self.namespace)? {
                // Leave CONNECT for the ordinary driver, which calls Event::Connect once.
                *self.confirmed.lock()? = Some(packet);
                return Ok(());
            }
        }
    }

    pub(crate) fn poll(&self) -> Result<Option<Packet>> {
        if let Some(packet) = self.confirmed.lock()?.take() {
            return Ok(Some(packet));
        }
        self.poll_packet(None)
    }

    fn poll_engineio(
        &self,
        deadline: Option<Instant>,
    ) -> std::result::Result<Option<EnginePacket>, rust_engineio::Error> {
        match deadline {
            Some(deadline) => self.engine_client.poll_until(deadline),
            None => self.engine_client.poll(),
        }
    }

    fn poll_packet(&self, deadline: Option<Instant>) -> Result<Option<Packet>> {
        while self.connected.load(Ordering::Acquire) {
            match self.poll_engineio(deadline) {
                Ok(Some(_)) if !self.connected.load(Ordering::Acquire) => return Ok(None),
                Ok(Some(packet)) => {
                    if packet.packet_id == EnginePacketId::Message
                        || packet.packet_id == EnginePacketId::MessageBinary
                    {
                        let packet = match self.handle_engineio_packet(packet, deadline) {
                            Ok(packet) => packet,
                            Err(error) => {
                                if deadline.is_none() {
                                    self.retire();
                                } else {
                                    self.mark_closed();
                                }
                                return Err(error);
                            }
                        };
                        self.handle_socketio_packet(&packet);
                        return Ok(Some(packet));
                    } else {
                        continue;
                    }
                }
                Ok(None) => {
                    return Ok(None);
                }
                Err(err) => return Err(err.into()),
            }
        }
        Ok(None)
    }

    /// Handles the connection/disconnection.
    #[inline]
    fn handle_socketio_packet(&self, socket_packet: &Packet) {
        if socket_packet.nsp == self.namespace
            && matches!(
                socket_packet.packet_type,
                PacketId::ConnectError | PacketId::Disconnect
            )
        {
            self.mark_closed();
        }
    }

    /// Handles new incoming engineio packets
    fn handle_engineio_packet(
        &self,
        packet: EnginePacket,
        deadline: Option<Instant>,
    ) -> Result<Packet> {
        if packet.packet_id == EnginePacketId::MessageBinary {
            return Err(Error::InvalidPacket());
        }
        let mut socket_packet = Packet::try_from(&packet.data)?;

        // Only handle attachments if there are any
        if socket_packet.attachment_count > 0 {
            let mut collector = AttachmentCollector::new(socket_packet.attachment_count)?;
            let attachment_deadline = Instant::now() + ATTACHMENT_TIMEOUT;
            let deadline = deadline.unwrap_or(attachment_deadline);
            let read_deadline = deadline.min(attachment_deadline);
            while collector.wants_more() {
                let next = match self.poll_engineio(Some(read_deadline)) {
                    Err(rust_engineio::Error::ReadDeadline())
                        if attachment_deadline <= deadline =>
                    {
                        return Err(Error::AttachmentTimeout);
                    }
                    result => result?.ok_or_else(incomplete_attachment)?,
                };
                collector.push(next)?;
            }
            collector.finish(&mut socket_packet);
        }

        Ok(socket_packet)
    }

    /// 标记这条连接已经不可用：后续 `send` 会直接报错。
    pub(super) fn mark_closed(&self) {
        self.connected.store(false, Ordering::Release);
    }

    fn is_engineio_connected(&self) -> Result<bool> {
        Ok(self.engine_client.is_connected()?)
    }
}
