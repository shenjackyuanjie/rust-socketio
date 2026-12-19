use crate::error::{Error, Result};
use crate::polling_response::PollingResponseBody;
use crate::transport::Transport;
use crate::{DEFAULT_MAX_POLLING_RESPONSE_BYTES, TlsConfig};
use bytes::Bytes;
use reqwest::{
    blocking::{Client, ClientBuilder},
    header::HeaderMap,
};
use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::time::{Duration, Instant};
use url::Url;

#[derive(Clone)]
pub struct PollingTransport {
    client: Arc<Client>,
    base_url: Arc<RwLock<Url>>,
    max_response_bytes: usize,
    post_gate: Arc<PostGate>,
}

impl std::fmt::Debug for PollingTransport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PollingTransport")
            .field("client", &self.client)
            .field("base_url", &self.base_url)
            .field("max_response_bytes", &self.max_response_bytes)
            .finish()
    }
}

#[derive(Default)]
struct PostGate {
    // 互斥锁只保护占用状态；HTTP 等待期间不持有它。
    in_flight: Mutex<bool>,
    available: Condvar,
}

impl PostGate {
    fn acquire(&self, deadline: Instant) -> Result<PostPermit<'_>> {
        let in_flight = self.in_flight.lock()?;
        let (mut in_flight, _) = self.available.wait_timeout_while(
            in_flight,
            remaining_write_time(deadline)?,
            |in_flight| *in_flight,
        )?;
        if *in_flight {
            return Err(Error::WriteTimeout());
        }
        *in_flight = true;
        Ok(PostPermit(self))
    }
}

struct PostPermit<'a>(&'a PostGate);

impl Drop for PostPermit<'_> {
    fn drop(&mut self) {
        if let Ok(mut in_flight) = self.0.in_flight.lock() {
            *in_flight = false;
        }
        self.0.available.notify_one();
    }
}

fn remaining_write_time(deadline: Instant) -> Result<Duration> {
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        return Err(Error::WriteTimeout());
    }
    Ok(remaining)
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

        PollingTransport {
            client: Arc::new(client),
            base_url: Arc::new(RwLock::new(url)),
            post_gate: Arc::new(PostGate::default()),
            max_response_bytes,
        }
    }
}

impl Transport for PollingTransport {
    fn emit(&self, data: Bytes, is_binary_att: bool) -> Result<()> {
        self.emit_with_timeout(data, is_binary_att, crate::DEFAULT_CONNECT_TIMEOUT)
    }

    fn emit_with_timeout(&self, data: Bytes, is_binary_att: bool, timeout: Duration) -> Result<()> {
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or(Error::WriteTimeout())?;
        let data_to_send = if is_binary_att {
            // 二进制附件按 Engine.IO 的 `b` + base64 形式编码，复用 `Packet` 的既有实现
            Bytes::from(crate::Packet::new(crate::PacketId::MessageBinary, data))
        } else {
            data
        };
        // 业务包与自动 Pong 共用闸门，读侧长轮询不经过这里。
        let _permit = self.post_gate.acquire(deadline)?;
        let mut response = self
            .client
            .post(self.address()?)
            .body(data_to_send)
            .timeout(remaining_write_time(deadline)?)
            .send()?;
        let status = response.status().as_u16();

        if status != 200 {
            let error = Error::IncompleteHttp(status);
            return Err(error);
        }

        // 收完 POST 响应后再放行下一次写入，不缓存响应体。
        response.copy_to(&mut std::io::sink())?;
        Ok(())
    }

    fn poll(&self, timeout: Duration) -> Result<Bytes> {
        let mut response = self.client.get(self.address()?).timeout(timeout).send()?;
        let status = response.status();
        if !status.is_success() {
            return Err(Error::IncompleteHttp(status.as_u16()));
        }
        PollingResponseBody::new(self.max_response_bytes).read_blocking(&mut response)
    }

    fn base_url(&self) -> Result<Url> {
        Ok(self.base_url.read()?.clone())
    }

    fn set_base_url(&self, base_url: Url) -> Result<()> {
        let mut url = base_url;
        if !url
            .query_pairs()
            .any(|(k, v)| k == "transport" && v == "polling")
        {
            url.query_pairs_mut().append_pair("transport", "polling");
        }
        *self.base_url.write()? = url;
        Ok(())
    }
}

#[cfg(test)]
mod post_tests {
    use super::*;
    use tokio::{
        io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
        net::{TcpListener, TcpStream},
        task::spawn_blocking,
        time::timeout,
    };

    async fn expect_post(listener: &TcpListener, packet: &[u8]) -> TcpStream {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut reader = BufReader::new(&mut stream);
        let mut line = String::new();
        reader.read_line(&mut line).await.unwrap();
        assert!(line.starts_with("POST "));
        loop {
            line.clear();
            assert_ne!(reader.read_line(&mut line).await.unwrap(), 0);
            if line == "\r\n" {
                break;
            }
        }
        let mut body = vec![0; packet.len()];
        reader.read_exact(&mut body).await.unwrap();
        assert_eq!(body, packet);
        stream
    }

    #[tokio::test]
    async fn polling_post_timeout_includes_waiting_for_clone() {
        const WAIT: Duration = Duration::from_secs(5);
        const REPLY: &[u8] = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n";
        timeout(WAIT, async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = Url::parse(&format!(
                "http://{}/engine.io/?EIO=4&sid=local",
                listener.local_addr().unwrap()
            ))
            .unwrap();
            let transport = spawn_blocking(move || PollingTransport::new(url, None, None))
                .await
                .unwrap();
            let first = transport.clone();
            let first = spawn_blocking(move || {
                first.emit_with_timeout(Bytes::from_static(b"4first"), false, WAIT)
            });
            let mut first_peer = expect_post(&listener, b"4first").await;
            // 响应头已到，但第一笔 POST 只有读完正文才算完成。
            first_peer.write_all(REPLY).await.unwrap();

            let second = transport.clone();
            let second = spawn_blocking(move || {
                second.emit_with_timeout(
                    Bytes::from_static(b"4second"),
                    false,
                    Duration::from_millis(200),
                )
            });
            tokio::select! {
                result = second => assert!(matches!(result.unwrap(), Err(Error::WriteTimeout()))),
                _ = listener.accept() => panic!("第一笔 POST 完成前收到了第二笔"),
            }
            first_peer.write_all(b"ok").await.unwrap();
            first.await.unwrap().unwrap();

            let second = spawn_blocking(move || {
                transport.emit_with_timeout(Bytes::from_static(b"4second"), false, WAIT)
            });
            let mut second_peer = expect_post(&listener, b"4second").await;
            second_peer.write_all(REPLY).await.unwrap();
            second_peer.write_all(b"ok").await.unwrap();
            second.await.unwrap().unwrap();
        })
        .await
        .unwrap();
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use std::str::FromStr;
    #[test]
    fn polling_transport_base_url() -> Result<()> {
        let url = crate::test::engine_io_server()?.to_string();
        let transport = PollingTransport::new(Url::from_str(&url[..]).unwrap(), None, None);
        assert_eq!(
            transport.base_url()?.to_string(),
            url.clone() + "?transport=polling"
        );
        transport.set_base_url(Url::parse("https://127.0.0.1")?)?;
        assert_eq!(
            transport.base_url()?.to_string(),
            "https://127.0.0.1/?transport=polling"
        );
        assert_ne!(transport.base_url()?.to_string(), url);

        transport.set_base_url(Url::parse("http://127.0.0.1/?transport=polling")?)?;
        assert_eq!(
            transport.base_url()?.to_string(),
            "http://127.0.0.1/?transport=polling"
        );
        assert_ne!(transport.base_url()?.to_string(), url);
        Ok(())
    }

    #[test]
    fn transport_debug() -> Result<()> {
        let mut url = crate::test::engine_io_server()?;
        let transport =
            PollingTransport::new(Url::from_str(&url.to_string()[..]).unwrap(), None, None);
        url.query_pairs_mut().append_pair("transport", "polling");
        assert_eq!(
            format!(
                "PollingTransport {{ client: {:?}, base_url: RwLock {{ data: {:?}, poisoned: false, .. }}, max_response_bytes: {} }}",
                transport.client, url, transport.max_response_bytes
            ),
            format!("{:?}", transport)
        );
        let test: Box<dyn Transport> = Box::new(transport);
        assert_eq!(
            format!("Transport(base_url: Ok({:?}))", url),
            format!("{:?}", test)
        );
        Ok(())
    }
}
