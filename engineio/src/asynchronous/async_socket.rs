use std::{fmt::Debug, pin::Pin, sync::Arc};

use async_stream::try_stream;
use bytes::Bytes;
use futures_util::{Stream, StreamExt, stream};
use tokio::{
    runtime::Handle,
    sync::{Mutex, watch},
    time::{Duration, Instant, timeout},
};

#[cfg(feature = "async-callbacks")]
use super::callback::OptionalCallback;
use crate::{
    Error, Packet, PacketId, asynchronous::transport::AsyncTransportType, error::Result,
    packet::HandshakePacket,
};

const CLOSE_TIMEOUT: Duration = Duration::from_secs(1);

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum State {
    Opening,
    Connected,
    Closed,
}

#[derive(Clone)]
pub struct Socket {
    handle: Handle,
    transport: Arc<Mutex<AsyncTransportType>>,
    transport_raw: AsyncTransportType,
    state: Arc<watch::Sender<State>>,
    last_ping: Arc<Mutex<Instant>>,
    last_pong: Arc<Mutex<Instant>>,
    connection_data: Arc<HandshakePacket>,
    /// 握手响应里同批到达的其它包，先于新数据交给上层；只交付一次。
    pending: Arc<Mutex<Option<Vec<Packet>>>>,
    max_ping_timeout: u64,
    // Bellow are the fields that are only used when the async-callbacks feature is enabled.
    #[cfg(feature = "async-callbacks")]
    on_close: OptionalCallback<()>,
    #[cfg(feature = "async-callbacks")]
    on_data: OptionalCallback<Bytes>,
    #[cfg(feature = "async-callbacks")]
    on_error: OptionalCallback<String>,
    #[cfg(feature = "async-callbacks")]
    on_open: OptionalCallback<()>,
    #[cfg(feature = "async-callbacks")]
    on_packet: OptionalCallback<Packet>,
}

impl Socket {
    pub(crate) fn new(
        transport: AsyncTransportType,
        handshake: HandshakePacket,
        pending: Vec<Packet>,
        #[cfg(feature = "async-callbacks")] on_close: OptionalCallback<()>,
        #[cfg(feature = "async-callbacks")] on_data: OptionalCallback<Bytes>,
        #[cfg(feature = "async-callbacks")] on_error: OptionalCallback<String>,
        #[cfg(feature = "async-callbacks")] on_open: OptionalCallback<()>,
        #[cfg(feature = "async-callbacks")] on_packet: OptionalCallback<Packet>,
    ) -> Self {
        let max_ping_timeout = handshake.ping_interval + handshake.ping_timeout;

        Socket {
            handle: Handle::current(),
            transport: Arc::new(Mutex::new(transport.clone())),
            transport_raw: transport,
            state: Arc::new(watch::channel(State::Opening).0),
            last_ping: Arc::new(Mutex::new(Instant::now())),
            last_pong: Arc::new(Mutex::new(Instant::now())),
            connection_data: Arc::new(handshake),
            pending: Arc::new(Mutex::new(Some(pending))),
            max_ping_timeout,
            #[cfg(feature = "async-callbacks")]
            on_close,
            #[cfg(feature = "async-callbacks")]
            on_data,
            #[cfg(feature = "async-callbacks")]
            on_error,
            #[cfg(feature = "async-callbacks")]
            on_open,
            #[cfg(feature = "async-callbacks")]
            on_packet,
        }
    }

    /// Opens the connection to a specified server. The first Pong packet is sent
    /// to the server to trigger the Ping-cycle.
    pub async fn connect(&self) -> Result<()> {
        // set the last ping to now and set the connected state
        *self.last_ping.lock().await = Instant::now();

        // emit a pong packet to keep trigger the ping cycle on the server
        // 首次 Pong 发成功才算真的连上：失败或被取消时不能留下"已连接"的假状态。
        self.write_if(Packet::new(PacketId::Pong, Bytes::new()), || true)
            .await?;

        // A concurrent disconnect must not be overwritten by a successful write.
        if !self.state.send_if_modified(|state| {
            if *state == State::Closed {
                return false;
            }
            *state = State::Connected;
            true
        }) {
            return Err(Error::IllegalActionBeforeOpen());
        }

        #[cfg(feature = "async-callbacks")]
        if let Some(on_open) = self.on_open.as_ref() {
            let on_open = on_open.clone();
            self.handle.spawn(async move { on_open(()).await });
        }

        Ok(())
    }

    /// A helper method that distributes the incoming packets to the appropriate callbacks.
    pub(super) async fn handle_incoming_packet(&self, packet: Packet) -> Result<()> {
        // check for the appropriate action or callback
        #[cfg(feature = "async-callbacks")]
        self.handle_packet(packet.clone());
        match packet.packet_id {
            PacketId::MessageBinary => {
                #[cfg(feature = "async-callbacks")]
                self.handle_data(packet.data.clone());
            }
            PacketId::Message => {
                #[cfg(feature = "async-callbacks")]
                self.handle_data(packet.data.clone());
            }
            PacketId::Close => {
                self.state.send_replace(State::Closed);
                #[cfg(feature = "async-callbacks")]
                self.handle_close();
            }
            PacketId::Upgrade => {
                // this is already checked during the handshake, so just do nothing here
            }
            PacketId::Ping => {
                self.pinged().await;
                self.emit(Packet::new(PacketId::Pong, Bytes::new())).await?;
            }
            PacketId::Pong | PacketId::Open => {
                // this will never happen as the pong and open
                // packets are only sent by the client
                return Err(Error::InvalidPacket());
            }
            PacketId::Noop => (),
        }
        Ok(())
    }

    /// Creates a stream over the incoming packets, uses the streams provided by the
    /// underlying transport types.
    fn stream(
        mut transport: AsyncTransportType,
        pending: Vec<Packet>,
    ) -> Pin<Box<impl Stream<Item = Result<Packet>> + 'static + Send>> {
        // `as_pin_box` 需要可变借用，解码规则则要看传输类型，所以先拷一份解析器。
        let decoder = transport.clone();
        // map the byte stream of the underlying transport
        // to a packet stream
        Box::pin(try_stream! {
            // 握手同批到达的包先交付，顺序不能乱。
            for packet in pending {
                yield packet;
            }
            for await payload in transport.as_pin_box() {
                let payload = payload?;
                // 与同步实现的 poll 一致：空响应不算报文，继续等下一帧。
                if payload.is_empty() {
                    continue;
                }
                for packet in decoder.decode(payload)? {
                    yield packet;
                }
            }
        })
    }

    pub async fn disconnect(&self) -> Result<()> {
        // Stop reads and ordinary writes before trying to tell the peer.
        if self.state.send_replace(State::Closed) != State::Connected {
            return Ok(());
        }

        #[cfg(feature = "async-callbacks")]
        if let Some(on_close) = self.on_close.as_ref() {
            let on_close = on_close.clone();
            self.handle.spawn(async move { on_close(()).await });
        }

        timeout(
            CLOSE_TIMEOUT,
            self.write_packet_if(Packet::new(PacketId::Close, Bytes::new()), || true),
        )
        .await
        .map_err(|_| Error::WriteTimeout())?
        .map(|_| ())
    }

    /// Sends a packet to the server.
    pub async fn emit(&self, packet: Packet) -> Result<()> {
        self.emit_if(packet, || true).await.map(|_| ())
    }

    pub(super) async fn emit_if(
        &self,
        packet: Packet,
        should_send: impl FnOnce() -> bool,
    ) -> Result<bool> {
        if !self.is_connected() {
            let error = Error::IllegalActionBeforeOpen();
            self.call_error_callback(format!("{}", error));
            return Err(error);
        }

        self.write_if(packet, should_send).await
    }

    // 写入期限包含等待传输锁；首个 Pong 也走此路径。
    async fn write_if(&self, packet: Packet, should_send: impl FnOnce() -> bool) -> Result<bool> {
        let is_websocket_text = packet.packet_id != PacketId::MessageBinary
            && matches!(
                self.transport_raw,
                AsyncTransportType::Websocket(_) | AsyncTransportType::WebsocketSecure(_)
            );
        let result = tokio::select! {
            biased;
            _ = self.closed() => return Err(Error::IllegalActionBeforeOpen()),
            result = timeout(crate::DEFAULT_CONNECT_TIMEOUT, self.write_packet_if(packet, should_send)) => {
                result.unwrap_or(Err(Error::WriteTimeout()))
            }
        };
        if let Err(error) = &result {
            // 仅 WebSocket 文本的本地校验明确未写入。传输错误可能留下半帧，
            // 必须结束该连接，不能继续复用。
            if !is_websocket_text || !matches!(error, Error::InvalidUtf8(_)) {
                self.state.send_replace(State::Closed);
            }
            self.call_error_callback(error.to_string());
        }
        result
    }

    async fn write_packet_if(
        &self,
        packet: Packet,
        should_send: impl FnOnce() -> bool,
    ) -> Result<bool> {
        let is_binary = packet.packet_id == PacketId::MessageBinary;

        // send a post request with the encoded payload as body
        // if this is a binary attachment, then send the raw bytes
        let data: Bytes = if is_binary {
            packet.data
        } else {
            packet.into()
        };

        let lock = self.transport.lock().await;
        // 获得传输写锁后才做最终判断，避免心跳占锁期间已取消的请求迟发。
        if !should_send() {
            return Ok(false);
        }
        lock.as_transport().emit(data, is_binary).await?;
        Ok(true)
    }

    /// Calls the error callback with a given message.
    #[inline]
    #[cfg(feature = "async-callbacks")]
    fn call_error_callback(&self, text: String) {
        if let Some(on_error) = self.on_error.as_ref() {
            let on_error = on_error.clone();
            self.handle.spawn(async move { on_error(text).await });
        }
    }

    #[cfg(not(feature = "async-callbacks"))]
    fn call_error_callback(&self, _text: String) {}

    // Check if the underlying transport client is connected.
    pub(crate) fn is_connected(&self) -> bool {
        *self.state.borrow() == State::Connected
    }

    async fn closed(&self) {
        let mut state = self.state.subscribe();
        let _ = state.wait_for(|state| *state == State::Closed).await;
    }

    pub(crate) async fn pinged(&self) {
        *self.last_ping.lock().await = Instant::now();
    }

    /// Returns the time in milliseconds that is left until a new ping must be received.
    /// This is used to detect whether we have been disconnected from the server.
    /// See https://socket.io/docs/v4/how-it-works/#disconnection-detection
    async fn time_to_next_ping(&self) -> u64 {
        match Instant::now().checked_duration_since(*self.last_ping.lock().await) {
            Some(since_last_ping) => {
                let since_last_ping = since_last_ping.as_millis() as u64;
                self.max_ping_timeout.saturating_sub(since_last_ping)
            }
            None => 0,
        }
    }

    #[cfg(feature = "async-callbacks")]
    pub(crate) fn handle_packet(&self, packet: Packet) {
        if let Some(on_packet) = self.on_packet.as_ref() {
            let on_packet = on_packet.clone();
            self.handle.spawn(async move { on_packet(packet).await });
        }
    }

    #[cfg(feature = "async-callbacks")]
    pub(crate) fn handle_data(&self, data: Bytes) {
        if let Some(on_data) = self.on_data.as_ref() {
            let on_data = on_data.clone();
            self.handle.spawn(async move { on_data(data).await });
        }
    }

    #[cfg(feature = "async-callbacks")]
    pub(crate) fn handle_close(&self) {
        if let Some(on_close) = self.on_close.as_ref() {
            let on_close = on_close.clone();
            self.handle.spawn(async move { on_close(()).await });
        }
    }

    /// Returns the packet stream for the client.
    pub(crate) fn as_stream<'a>(
        &'a self,
    ) -> Pin<Box<dyn Stream<Item = Result<Packet>> + Send + 'a>> {
        // 取走而不是复制：同一个 Socket 上多次建流时，握手余包只能交付一次。
        let pending = self
            .pending
            .try_lock()
            .ok()
            .and_then(|mut slot| slot.take())
            .unwrap_or_default();
        stream::unfold(
            Self::stream(self.transport_raw.clone(), pending),
            |mut stream| async {
                let next = tokio::select! {
                    biased;
                    _ = self.closed() => return None,
                    next = async {
                        timeout(Duration::from_millis(self.time_to_next_ping().await), stream.next()).await
                    } => next,
                };
                match next {
                    Ok(Some(packet)) => {
                        if packet.is_err() {
                            self.state.send_replace(State::Closed);
                        }
                        Some((packet, stream))
                    }
                    Ok(None) => {
                        self.state.send_replace(State::Closed);
                        None
                    }
                    // We didn't receive a ping in time and now consider the connection as closed.
                    Err(_) => {
                        // Be nice and disconnect properly.
                        if let Err(e) = self.disconnect().await {
                            Some((Err(e), stream))
                        } else {
                            Some((Err(Error::PingTimeout()), stream))
                        }
                    }
                }
            },
        )
        .boxed()
    }
}

#[cfg_attr(tarpaulin, ignore)]
impl Debug for Socket {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut debug = f.debug_struct("Socket");
        let debug = debug
            .field("transport", &self.transport)
            .field("state", &self.state)
            .field("last_ping", &self.last_ping)
            .field("last_pong", &self.last_pong)
            .field("connection_data", &self.connection_data);

        #[cfg(feature = "async-callbacks")]
        debug
            .field("on_close", &self.on_close)
            .field("on_data", &self.on_data)
            .field("on_error", &self.on_error)
            .field("on_open", &self.on_open)
            .field("on_packet", &self.on_packet);

        debug.finish()
    }
}
