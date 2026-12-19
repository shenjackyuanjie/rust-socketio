use std::time::Duration;

use bytes::Bytes;
use futures_util::StreamExt;
use rust_engineio::{
    Error, Packet, PacketId,
    asynchronous::{async_transports, transport::AsyncTransport},
    transport::Transport,
    transports::PollingTransport,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
    task::{JoinHandle, spawn_blocking},
    time::timeout,
};
use url::Url;

const WAIT: Duration = Duration::from_secs(5);
// 两条消息完整合并的正文长度，不包含 HTTP 分块的元数据。
const BODY_LEN: usize = b"4hello\x1e4world".len();

async fn polling_server() -> (Url, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = Url::parse(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
    let server = tokio::spawn(async move {
        timeout(WAIT, async {
            // 成功的 HTTP 分块跨过第一条 Engine.IO 消息，再返回正常的维护响应。
            for response in [
                b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n4\r\n4hel\r\n9\r\nlo\x1e4world\r\n0\r\n\r\n".as_slice(),
                b"HTTP/1.1 503 Service Unavailable\r\nContent-Type: text/plain\r\nContent-Length: 19\r\nConnection: close\r\n\r\nService unavailable".as_slice(),
            ] {
                let (socket, _) = listener.accept().await.unwrap();
                let mut socket = BufReader::new(socket);
                let mut line = String::new();
                socket.read_line(&mut line).await.unwrap();
                assert!(line.starts_with("GET "));
                loop {
                    line.clear();
                    assert_ne!(socket.read_line(&mut line).await.unwrap(), 0);
                    if line == "\r\n" {
                        break;
                    }
                }
                socket.get_mut().write_all(response).await.unwrap();
            }
        })
        .await
        .expect("回环服务未及时收到 polling GET");
    });
    (url, server)
}

fn assert_packets(packets: Vec<Packet>) {
    assert_eq!(
        packets,
        [
            Packet::new(PacketId::Message, Bytes::from_static(b"hello")),
            Packet::new(PacketId::Message, Bytes::from_static(b"world")),
        ]
    );
}

#[tokio::test]
async fn blocking_polling_checks_status_and_decodes_full_success_body() {
    let (url, server) = polling_server().await;
    spawn_blocking(move || {
        let transport = PollingTransport::new_with_max_response_bytes(url, None, None, BODY_LEN);
        let body = transport.poll(WAIT).unwrap();
        assert_packets(transport.decode(body).unwrap());
        assert!(matches!(
            transport.poll(WAIT),
            Err(Error::IncompleteHttp(503))
        ));
    })
    .await
    .unwrap();
    server.await.unwrap();
}

#[tokio::test]
async fn async_polling_checks_status_and_decodes_full_success_body() {
    let (url, server) = polling_server().await;
    let mut transport =
        async_transports::PollingTransport::new_with_max_response_bytes(url, None, None, BODY_LEN);
    let body = timeout(WAIT, transport.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_packets(transport.decode(body).unwrap());
    assert!(matches!(
        timeout(WAIT, transport.next()).await.unwrap(),
        Some(Err(Error::IncompleteHttp(503)))
    ));
    server.await.unwrap();
}
