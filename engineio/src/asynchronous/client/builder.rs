use crate::{
    ENGINE_IO_VERSION, Error, Packet, TlsConfig,
    asynchronous::{
        async_socket::Socket as InnerSocket,
        async_transports::{PollingTransport, WebsocketSecureTransport, WebsocketTransport},
        callback::OptionalCallback,
        transport::AsyncTransport,
    },
    error::Result,
    header::HeaderMap,
    packet::HandshakePacket,
};
use bytes::Bytes;
use futures_util::{StreamExt, future::BoxFuture};
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use url::Url;

use super::Client;

#[derive(Clone, Debug)]
pub struct ClientBuilder {
    url: Url,
    tls_config: Option<TlsConfig>,
    headers: Option<HeaderMap>,
    max_polling_response_bytes: usize,
    max_websocket_receive_bytes: Option<usize>,
    handshake: Option<HandshakePacket>,
    /// 握手响应里同批到达的其它包，交给 Socket 先消费。
    pending: Vec<Packet>,
    on_error: OptionalCallback<String>,
    on_open: OptionalCallback<()>,
    on_close: OptionalCallback<()>,
    on_data: OptionalCallback<Bytes>,
    on_packet: OptionalCallback<Packet>,
}

impl ClientBuilder {
    pub fn new(url: Url) -> Self {
        let mut url = url;
        url.query_pairs_mut()
            .append_pair("EIO", &ENGINE_IO_VERSION.to_string());

        // No path add engine.io
        if url.path() == "/" {
            url.set_path("/engine.io/");
        }
        ClientBuilder {
            url,
            headers: None,
            tls_config: None,
            max_polling_response_bytes: crate::DEFAULT_MAX_POLLING_RESPONSE_BYTES,
            max_websocket_receive_bytes: None,
            handshake: None,
            pending: Vec::new(),
            on_close: OptionalCallback::default(),
            on_data: OptionalCallback::default(),
            on_error: OptionalCallback::default(),
            on_open: OptionalCallback::default(),
            on_packet: OptionalCallback::default(),
        }
    }

    /// Specify transport's tls config
    pub fn tls_config(mut self, tls_config: TlsConfig) -> Self {
        self.tls_config = Some(tls_config);
        self
    }

    /// Specify transport's HTTP headers
    pub fn headers(mut self, headers: HeaderMap) -> Self {
        self.headers = Some(headers);
        self
    }

    /// 设置单个 polling GET 响应体的字节上限，包括 polling 握手和回退。
    ///
    /// 默认 64 MiB，是客户端的本地限制而不是 Engine.IO 的协议默认值。可按正常业务报文大小调整；
    /// 等于上限可读，`0` 只接受空响应体。不影响 POST 或 WebSocket。
    pub fn max_polling_response_bytes(mut self, max_bytes: usize) -> Self {
        self.max_polling_response_bytes = max_bytes;
        self
    }

    /// 设置异步 WebSocket 单帧和完整消息各自的接收字节上限（含 Engine.IO 或 Socket.IO 封包）。
    ///
    /// 等于上限可读，`0` 只允许空负载。未设置时保留 tungstenite 默认配置；
    /// 直接 WebSocket 连接与 polling 升级均生效，不影响 polling 本身或发送。
    pub fn max_websocket_receive_bytes(mut self, max_bytes: usize) -> Self {
        self.max_websocket_receive_bytes = Some(max_bytes);
        self
    }

    /// Registers the `on_close` callback.
    #[cfg(feature = "async-callbacks")]
    pub fn on_close<T>(mut self, callback: T) -> Self
    where
        T: 'static + Send + Sync + Fn(()) -> BoxFuture<'static, ()>,
    {
        self.on_close = OptionalCallback::new(callback);
        self
    }

    /// Registers the `on_data` callback.
    #[cfg(feature = "async-callbacks")]
    pub fn on_data<T>(mut self, callback: T) -> Self
    where
        T: 'static + Send + Sync + Fn(Bytes) -> BoxFuture<'static, ()>,
    {
        self.on_data = OptionalCallback::new(callback);
        self
    }

    /// Registers the `on_error` callback.
    #[cfg(feature = "async-callbacks")]
    pub fn on_error<T>(mut self, callback: T) -> Self
    where
        T: 'static + Send + Sync + Fn(String) -> BoxFuture<'static, ()>,
    {
        self.on_error = OptionalCallback::new(callback);
        self
    }

    /// Registers the `on_open` callback.
    #[cfg(feature = "async-callbacks")]
    pub fn on_open<T>(mut self, callback: T) -> Self
    where
        T: 'static + Send + Sync + Fn(()) -> BoxFuture<'static, ()>,
    {
        self.on_open = OptionalCallback::new(callback);
        self
    }

    /// Registers the `on_packet` callback.
    #[cfg(feature = "async-callbacks")]
    pub fn on_packet<T>(mut self, callback: T) -> Self
    where
        T: 'static + Send + Sync + Fn(Packet) -> BoxFuture<'static, ()>,
    {
        self.on_packet = OptionalCallback::new(callback);
        self
    }

    /// Performs the handshake
    async fn handshake_with_transport<T: AsyncTransport + Unpin>(
        &mut self,
        transport: &mut T,
    ) -> Result<()> {
        // No need to handshake twice
        if self.handshake.is_some() {
            return Ok(());
        }

        let mut url = self.url.clone();

        // 服务端接受连接却不回握手包时，这里没有期限就等于永久挂起。
        let first = tokio::time::timeout(crate::DEFAULT_CONNECT_TIMEOUT, transport.next())
            .await
            .map_err(|_| Error::OpenTimeout())?
            .ok_or(Error::IncompletePacket())??;

        // 同理，握手响应按传输规则解；同批到达的其它包不能丢，交给 Socket 先消费。
        let mut packets = transport.decode(first)?;
        if packets.is_empty() {
            return Err(Error::IncompletePacket());
        }
        let first = packets.remove(0);
        self.pending = packets;
        let handshake: HandshakePacket = first.try_into()?;

        // update the base_url with the new sid
        url.query_pairs_mut().append_pair("sid", &handshake.sid[..]);

        self.handshake = Some(handshake);

        self.url = url;

        Ok(())
    }

    async fn handshake(&mut self) -> Result<()> {
        if self.handshake.is_some() {
            return Ok(());
        }

        let headers = if let Some(map) = self.headers.clone() {
            Some(map.try_into()?)
        } else {
            None
        };

        // Start with polling transport
        let mut transport = PollingTransport::new_with_max_response_bytes(
            self.url.clone(),
            self.tls_config.clone(),
            headers,
            self.max_polling_response_bytes,
        );

        self.handshake_with_transport(&mut transport).await
    }

    /// Start with polling and upgrade if the server advertises WebSocket.
    /// A failed upgrade returns an error; use [`Self::build_with_fallback`] to retry with polling.
    pub async fn build(mut self) -> Result<Client> {
        self.handshake().await?;

        if self.websocket_upgrade()? {
            self.build_websocket_with_upgrade().await
        } else {
            self.build_polling().await
        }
    }

    /// Build socket with polling transport
    pub async fn build_polling(mut self) -> Result<Client> {
        self.handshake().await?;

        // Make a polling transport with new sid
        let transport = PollingTransport::new_with_max_response_bytes(
            self.url,
            self.tls_config,
            self.headers.map(TryInto::try_into).transpose()?,
            self.max_polling_response_bytes,
        );

        // SAFETY: handshake function called previously.
        Ok(Client::new(InnerSocket::new(
            transport.into(),
            self.handshake.unwrap(),
            self.pending,
            self.on_close,
            self.on_data,
            self.on_error,
            self.on_open,
            self.on_packet,
        )))
    }

    /// Build socket with a polling transport then upgrade to websocket transport
    pub async fn build_websocket_with_upgrade(mut self) -> Result<Client> {
        self.handshake().await?;

        if self.websocket_upgrade()? {
            self.build_websocket().await
        } else {
            Err(Error::IllegalWebsocketUpgrade())
        }
    }

    /// Build socket with only a websocket transport
    pub async fn build_websocket(mut self) -> Result<Client> {
        let headers = if let Some(map) = self.headers.clone() {
            Some(map.try_into()?)
        } else {
            None
        };
        let config = self.max_websocket_receive_bytes.map(|max_bytes| {
            WebSocketConfig::default()
                .max_frame_size(Some(max_bytes))
                .max_message_size(Some(max_bytes))
        });

        match self.url.scheme() {
            "http" | "ws" => {
                let mut transport =
                    WebsocketTransport::new_with_config(self.url.clone(), headers, config).await?;

                if self.handshake.is_some() {
                    transport.upgrade().await?;
                } else {
                    self.handshake_with_transport(&mut transport).await?;
                }
                // NOTE: Although self.url contains the sid, it does not propagate to the transport
                // SAFETY: handshake function called previously.
                Ok(Client::new(InnerSocket::new(
                    transport.into(),
                    self.handshake.unwrap(),
                    self.pending,
                    self.on_close,
                    self.on_data,
                    self.on_error,
                    self.on_open,
                    self.on_packet,
                )))
            }
            "https" | "wss" => {
                let mut transport = WebsocketSecureTransport::new_with_config(
                    self.url.clone(),
                    self.tls_config.clone(),
                    headers,
                    config,
                )
                .await?;

                if self.handshake.is_some() {
                    transport.upgrade().await?;
                } else {
                    self.handshake_with_transport(&mut transport).await?;
                }
                // NOTE: Although self.url contains the sid, it does not propagate to the transport
                // SAFETY: handshake function called previously.
                Ok(Client::new(InnerSocket::new(
                    transport.into(),
                    self.handshake.unwrap(),
                    self.pending,
                    self.on_close,
                    self.on_data,
                    self.on_error,
                    self.on_open,
                    self.on_packet,
                )))
            }
            _ => Err(Error::InvalidUrlScheme(self.url.scheme().to_string())),
        }
    }

    /// Build websocket if allowed, if not allowed or errored fall back to polling.
    /// WARNING: websocket errors suppressed, no indication of websocket success or failure.
    pub async fn build_with_fallback(self) -> Result<Client> {
        let result = self.clone().build().await;
        if result.is_err() {
            self.build_polling().await
        } else {
            result
        }
    }

    /// Checks the handshake to see if websocket upgrades are allowed
    fn websocket_upgrade(&mut self) -> Result<bool> {
        if self.handshake.is_none() {
            return Ok(false);
        }

        Ok(self
            .handshake
            .as_ref()
            .unwrap()
            .upgrades
            .iter()
            .any(|upgrade| upgrade.to_lowercase() == *"websocket"))
    }
}
