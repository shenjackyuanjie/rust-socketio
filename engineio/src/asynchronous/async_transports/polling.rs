use async_stream::try_stream;
use async_trait::async_trait;
use bytes::Bytes;
use futures_util::{Stream, StreamExt};
use http::HeaderMap;
use reqwest::{Client, ClientBuilder};
use std::fmt::Debug;
use std::{pin::Pin, sync::Arc};
use tokio::sync::RwLock;
use url::Url;

use crate::asynchronous::generator::StreamGenerator;
use crate::polling_response::PollingResponseBody;
use crate::{DEFAULT_MAX_POLLING_RESPONSE_BYTES, TlsConfig};
use crate::{Error, asynchronous::transport::AsyncTransport, error::Result};

/// An asynchronous polling type. Makes use of the nonblocking reqwest types and
/// methods.
#[derive(Clone)]
pub struct PollingTransport {
    client: Client,
    base_url: Arc<RwLock<Url>>,
    generator: StreamGenerator<Bytes>,
}

impl PollingTransport {
    /// 使用 [`DEFAULT_MAX_POLLING_RESPONSE_BYTES`] 创建 polling 传输。
    pub fn new(
        base_url: Url,
        tls_config: Option<TlsConfig>,
        opening_headers: Option<HeaderMap>,
    ) -> Self {
        Self::new_with_max_response_bytes(
            base_url,
            tls_config,
            opening_headers,
            DEFAULT_MAX_POLLING_RESPONSE_BYTES,
        )
    }

    /// 指定每个成功 GET 的响应体字节上限（包含等于上限，`0` 表示仅接受空响应体）。
    pub fn new_with_max_response_bytes(
        base_url: Url,
        tls_config: Option<TlsConfig>,
        opening_headers: Option<HeaderMap>,
        max_response_bytes: usize,
    ) -> Self {
        let client = match (tls_config, opening_headers) {
            (Some(config), Some(map)) => ClientBuilder::new()
                .use_preconfigured_tls(config)
                .default_headers(map)
                .build()
                .unwrap(),
            (Some(config), None) => ClientBuilder::new()
                .use_preconfigured_tls(config)
                .build()
                .unwrap(),
            (None, Some(map)) => ClientBuilder::new().default_headers(map).build().unwrap(),
            (None, None) => Client::new(),
        };

        let mut url = base_url;
        url.query_pairs_mut().append_pair("transport", "polling");
        let base_url = Arc::new(RwLock::new(url));

        PollingTransport {
            client: client.clone(),
            generator: StreamGenerator::new(Self::stream(
                Arc::clone(&base_url),
                client,
                max_response_bytes,
            )),
            base_url,
        }
    }

    fn stream(
        base_url: Arc<RwLock<Url>>,
        client: Client,
        max_response_bytes: usize,
    ) -> Pin<Box<dyn Stream<Item = Result<Bytes>> + 'static + Send>> {
        Box::pin(try_stream! {
            loop {
                // 每次请求前取一次 URL 快照，`set_base_url` 之后 GET 才会用上新的 sid。
                let url = base_url.read().await.clone();
                let mut response = client
                    .get(crate::transport::with_cache_buster(url))
                    .send().await?;
                let status = response.status();
                if !status.is_success() {
                    Err::<(), _>(Error::IncompleteHttp(status.as_u16()))?;
                }
                // 整篇响应读完后才交给解码器：HTTP 分块不是 Engine.IO 的报文边界。
                let mut body = PollingResponseBody::new(max_response_bytes);
                while let Some(chunk) = response.chunk().await? {
                    body.append(&chunk)?;
                }
                drop(response);
                yield body.finish();
            }
        })
    }
}

impl Stream for PollingTransport {
    type Item = Result<Bytes>;

    fn poll_next(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        self.generator.poll_next_unpin(cx)
    }
}

#[async_trait]
impl AsyncTransport for PollingTransport {
    async fn emit(&self, data: Bytes, is_binary_att: bool) -> Result<()> {
        let data_to_send = if is_binary_att {
            // 二进制附件按 Engine.IO 的 `b` + base64 形式编码，复用 `Packet` 的既有实现
            Bytes::from(crate::Packet::new(crate::PacketId::MessageBinary, data))
        } else {
            data
        };

        // 没有期限时，服务端接了请求却不回包会让 `connect()`/`emit()` 一直挂着。
        let status = tokio::time::timeout(
            crate::DEFAULT_CONNECT_TIMEOUT,
            self.client
                .post(self.address().await?)
                .body(data_to_send)
                .send(),
        )
        .await
        .map_err(|_| Error::OpenTimeout())??
        .status()
        .as_u16();

        if status != 200 {
            let error = Error::IncompleteHttp(status);
            return Err(error);
        }

        Ok(())
    }

    async fn base_url(&self) -> Result<Url> {
        Ok(self.base_url.read().await.clone())
    }

    async fn set_base_url(&self, base_url: Url) -> Result<()> {
        let mut url = base_url;
        if !url
            .query_pairs()
            .any(|(k, v)| k == "transport" && v == "polling")
        {
            url.query_pairs_mut().append_pair("transport", "polling");
        }
        *self.base_url.write().await = url;
        Ok(())
    }
}

impl Debug for PollingTransport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PollingTransport")
            .field("client", &self.client)
            .field("base_url", &self.base_url)
            .finish()
    }
}

#[cfg(test)]
mod test {
    use crate::asynchronous::transport::AsyncTransport;

    use super::*;
    use std::str::FromStr;

    #[tokio::test]
    async fn polling_transport_base_url() -> Result<()> {
        let url = crate::test::engine_io_server()?.to_string();
        let transport = PollingTransport::new(Url::from_str(&url[..]).unwrap(), None, None);
        assert_eq!(
            transport.base_url().await?.to_string(),
            url.clone() + "?transport=polling"
        );
        transport
            .set_base_url(Url::parse("https://127.0.0.1")?)
            .await?;
        assert_eq!(
            transport.base_url().await?.to_string(),
            "https://127.0.0.1/?transport=polling"
        );
        assert_ne!(transport.base_url().await?.to_string(), url);

        transport
            .set_base_url(Url::parse("http://127.0.0.1/?transport=polling")?)
            .await?;
        assert_eq!(
            transport.base_url().await?.to_string(),
            "http://127.0.0.1/?transport=polling"
        );
        assert_ne!(transport.base_url().await?.to_string(), url);
        Ok(())
    }
}
