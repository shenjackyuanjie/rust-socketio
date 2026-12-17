use super::transports::{PollingTransport, WebsocketSecureTransport, WebsocketTransport};
use crate::error::Result;
use crate::packet::Packet;
use bytes::Bytes;
use std::time::Duration;
use url::Url;

pub trait Transport {
    /// Sends a packet to the server. This optionally handles sending of a
    /// socketio binary attachment via the boolean attribute `is_binary_att`.
    fn emit(&self, data: Bytes, is_binary_att: bool) -> Result<()>;

    #[doc(hidden)]
    fn emit_with_timeout(
        &self,
        data: Bytes,
        is_binary_att: bool,
        _timeout: Duration,
    ) -> Result<()> {
        self.emit(data, is_binary_att)
    }

    /// Performs the server long polling procedure as long as the client is
    /// connected. This should run separately at all time to ensure proper
    /// response handling from the server.
    fn poll(&self, timeout: Duration) -> Result<Bytes>;

    /// Returns start of the url. ex. http://localhost:2998/engine.io/?EIO=4&transport=polling
    /// Must have EIO and transport already set.
    fn base_url(&self) -> Result<Url>;

    /// Used to update the base path, like when adding the sid.
    fn set_base_url(&self, base_url: Url) -> Result<()>;

    /// Full query address
    fn address(&self) -> Result<Url> {
        self.base_url().map(with_cache_buster)
    }

    /// 把一帧传输数据解成 packet 列表。
    ///
    /// 默认按 polling 的批次规则拆 `\x1e`；websocket 一帧就是一个 packet，
    /// 必须覆盖成单包解析，否则二进制内容里的分隔符会被当成分帧。
    fn decode(&self, data: Bytes) -> Result<Vec<Packet>> {
        crate::packet::Payload::decode(data, true)
    }
}

#[derive(Debug)]
pub enum TransportType {
    Polling(PollingTransport),
    WebsocketSecure(WebsocketSecureTransport),
    Websocket(WebsocketTransport),
}

impl From<PollingTransport> for TransportType {
    fn from(transport: PollingTransport) -> Self {
        TransportType::Polling(transport)
    }
}

impl From<WebsocketSecureTransport> for TransportType {
    fn from(transport: WebsocketSecureTransport) -> Self {
        TransportType::WebsocketSecure(transport)
    }
}

impl From<WebsocketTransport> for TransportType {
    fn from(transport: WebsocketTransport) -> Self {
        TransportType::Websocket(transport)
    }
}

impl TransportType {
    pub fn as_transport(&self) -> &dyn Transport {
        match self {
            TransportType::Polling(transport) => transport,
            TransportType::Websocket(transport) => transport,
            TransportType::WebsocketSecure(transport) => transport,
        }
    }

    /// 把一帧传输数据解成 packet 列表，规则由具体传输决定。
    pub(crate) fn decode(&self, data: Bytes) -> Result<Vec<Packet>> {
        self.as_transport().decode(data)
    }
}

/// 给 URL 追加 Engine.IO 的 `t` 查询参数，避免请求被中间层缓存复用。
pub(crate) fn with_cache_buster(mut url: Url) -> Url {
    url.query_pairs_mut()
        .append_pair("t", &crate::cache_buster());
    url
}

impl std::fmt::Debug for dyn Transport {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.write_fmt(format_args!("Transport(base_url: {:?})", self.base_url(),))
    }
}
