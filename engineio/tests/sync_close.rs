use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use futures_util::{SinkExt, StreamExt};
use rust_engineio::{ClientBuilder, Error, PacketId};
use tokio::{net::TcpListener, time::timeout};
use tokio_tungstenite::{accept_async, tungstenite::Message};
use url::Url;

#[tokio::test]
async fn transport_end_is_reported_once_without_closing_on_a_local_read_deadline() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = Url::parse(&format!("ws://{}", listener.local_addr().unwrap())).unwrap();
    let (allow_close, mut ready) = tokio::sync::mpsc::unbounded_channel();
    let client = tokio::task::spawn_blocking(move || {
        let closed = Arc::new(AtomicUsize::new(0));
        let observed = closed.clone();
        let client = ClientBuilder::new(url)
            .on_close(move |_| {
                observed.fetch_add(1, Ordering::Relaxed);
            })
            .build_websocket()
            .unwrap();
        client.connect().unwrap();
        assert!(matches!(
            client.poll_until(Instant::now()),
            Err(Error::ReadDeadline())
        ));
        assert!(client.is_connected().unwrap());
        assert_eq!(
            client.iter().next().unwrap().unwrap().packet_id,
            PacketId::Message
        );
        allow_close.send(()).unwrap();
        assert!(client.iter().next().unwrap().is_err());
        assert!(client.iter().next().is_none());
        assert!(!client.is_connected().unwrap());
        client.disconnect().unwrap();
        assert_eq!(closed.load(Ordering::Relaxed), 1);
    });
    timeout(Duration::from_secs(4), async {
        let (stream, _) = listener.accept().await.unwrap();
        let mut peer = accept_async(stream).await.unwrap();
        peer.send(Message::text(
            r#"0{"sid":"fixture","upgrades":[],"pingInterval":1000,"pingTimeout":1000}"#,
        ))
        .await
        .unwrap();
        assert_eq!(peer.next().await.unwrap().unwrap(), Message::text("3"));
        peer.send(Message::text("4fixture")).await.unwrap();
        ready.recv().await.unwrap();
        peer.send(Message::Close(None)).await.unwrap();
        drop(peer);
        client.await.unwrap();
    })
    .await
    .unwrap();
}
