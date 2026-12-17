use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use rust_socketio::{Event, Payload, TransportType};
use serde_json::json;
use tokio::{
    net::{TcpListener, TcpStream},
    sync::mpsc,
    time::timeout,
};
use tokio_tungstenite::{accept_async, tungstenite::Message, WebSocketStream};

const WAIT: Duration = Duration::from_secs(3);
const ENGINE_OPEN: &str =
    r#"0{"sid":"engine","upgrades":[],"pingInterval":60000,"pingTimeout":60000}"#;
type Peer = WebSocketStream<TcpStream>;
type Seen = (Option<Event>, Payload);

async fn listener() -> (TcpListener, String) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("ws://{}", listener.local_addr().unwrap());
    (listener, address)
}

async fn recv(peer: &mut Peer) -> Message {
    timeout(WAIT, peer.next()).await.unwrap().unwrap().unwrap()
}

async fn handshake(listener: TcpListener) -> Peer {
    let (stream, _) = timeout(WAIT, listener.accept()).await.unwrap().unwrap();
    let mut peer = accept_async(stream).await.unwrap();
    // Deliberately long heartbeat: a local stop must not wait for a ping.
    peer.send(Message::text(ENGINE_OPEN)).await.unwrap();
    assert_eq!(recv(&mut peer).await, Message::text("3"));
    assert_eq!(recv(&mut peer).await, Message::text("40"));
    peer.send(Message::text(r#"40{"sid":"socket"}"#))
        .await
        .unwrap();
    peer
}

async fn send_events(listener: TcpListener) {
    let mut peer = handshake(listener).await;
    for packet in [
        r#"42["authFailed"]"#,
        r#"42["unregistered"]"#,
        r#"42["message",{"text":"hi"}]"#,
    ] {
        peer.send(Message::text(packet)).await.unwrap();
    }
    assert_eq!(recv(&mut peer).await, Message::text("41"));
    assert_eq!(recv(&mut peer).await, Message::text("1"));
}

async fn assert_events(rx: &mut mpsc::UnboundedReceiver<Seen>) {
    for expected in [
        (None, Payload::Text(vec![])),
        (Some(Event::from("authFailed")), Payload::Text(vec![])),
        (Some(Event::from("unregistered")), Payload::Text(vec![])),
        (
            Some(Event::Message),
            Payload::Text(vec![json!({"text":"hi"})]),
        ),
    ] {
        assert_eq!(timeout(WAIT, rx.recv()).await.unwrap().unwrap(), expected);
    }
}

#[tokio::test]
async fn sync_dispatches_zero_argument_events() {
    let (listener, address) = listener().await;
    let peer = tokio::spawn(send_events(listener));
    let (tx, mut rx) = mpsc::unbounded_channel();
    let any = tx.clone();
    let client = tokio::task::spawn_blocking(move || {
        rust_socketio::ClientBuilder::new(address)
            .transport_type(TransportType::Websocket)
            .reconnect(false)
            .on("authFailed", move |payload, _| {
                tx.send((None, payload)).unwrap()
            })
            .on_any(move |event, payload, _| any.send((Some(event), payload)).unwrap())
            .connect()
            .unwrap()
    })
    .await
    .unwrap();
    assert_events(&mut rx).await;
    tokio::task::spawn_blocking(move || client.disconnect().unwrap())
        .await
        .unwrap();
    peer.await.unwrap();
}

#[cfg(feature = "async")]
mod asynchronous {
    use super::*;
    use futures_util::FutureExt;
    use rust_socketio::asynchronous::{ClientBuilder, ReconnectSettings};
    use tokio::{
        io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
        sync::oneshot,
    };

    #[tokio::test]
    async fn async_dispatches_zero_argument_events() {
        let (listener, address) = listener().await;
        let peer = tokio::spawn(send_events(listener));
        let (tx, mut rx) = mpsc::unbounded_channel();
        let (stopped_tx, stopped_rx) = oneshot::channel();
        let mut stopped_tx = Some(stopped_tx);
        let any = tx.clone();
        let client = ClientBuilder::new(address)
            .transport_type(TransportType::Websocket)
            .reconnect(false)
            .on("authFailed", move |payload, _| {
                tx.send((None, payload)).unwrap();
                async {}.boxed()
            })
            .on_any(move |event, payload, client| {
                let stop = if event == Event::Message {
                    stopped_tx.take()
                } else {
                    None
                };
                any.send((Some(event), payload)).unwrap();
                async move {
                    if let Some(stop) = stop {
                        // Closing from this client’s own callback must not join itself.
                        client.disconnect().await.unwrap();
                        stop.send(()).unwrap();
                    }
                }
                .boxed()
            })
            .connect()
            .await
            .unwrap();
        assert_events(&mut rx).await;
        timeout(WAIT, stopped_rx).await.unwrap().unwrap();
        timeout(WAIT, client.disconnect()).await.unwrap().unwrap();
        peer.await.unwrap();
    }

    // Polling makes a slow write deterministic on every OS: the POST arrives,
    // but the peer never returns its response. Keep the long poll pending too.
    async fn stalled_polling(listener: TcpListener, waiting: mpsc::UnboundedSender<bool>) {
        let mut opened = false;
        let mut pending = Vec::new();
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            let mut request = BufReader::new(stream);
            let mut start = String::new();
            request.read_line(&mut start).await.unwrap();
            if start.is_empty() {
                continue;
            }
            let mut length = 0;
            loop {
                let mut line = String::new();
                request.read_line(&mut line).await.unwrap();
                if line == "\r\n" || line.is_empty() {
                    break;
                }
                if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                    length = value.trim().parse().unwrap();
                }
            }
            let mut body = vec![0; length];
            request.read_exact(&mut body).await.unwrap();
            let stream = request.get_mut();
            let response = if start.starts_with("GET ") {
                if opened {
                    waiting.send(false).unwrap();
                    pending.push(request.into_inner());
                    continue;
                }
                opened = true;
                ENGINE_OPEN
            } else if matches!(body.as_slice(), b"3" | b"40")
                || body
                    .windows(b"ackRequested".len())
                    .any(|s| s == b"ackRequested")
            {
                "ok"
            } else {
                waiting.send(true).unwrap();
                pending.push(request.into_inner());
                continue;
            };
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response}",
                response.len()
            );
            stream.write_all(response.as_bytes()).await.unwrap();
        }
    }

    #[tokio::test]
    async fn shutdown_releases_idle_reader_and_blocked_writer() {
        let (listener, address) = listener().await;
        let (waiting, mut waits) = mpsc::unbounded_channel();
        let peer = tokio::spawn(stalled_polling(listener, waiting));
        let client = ClientBuilder::new(address.replacen("ws://", "http://", 1))
            .transport_type(TransportType::Polling)
            .connect()
            .await
            .unwrap();
        let (capture, released) = oneshot::channel::<()>();
        client
            .emit_with_ack(
                "ackRequested",
                json!(null),
                Duration::from_secs(60),
                move |_, _| {
                    let _keep_captured = &capture;
                    panic!("the peer never sent an ACK");
                },
            )
            .await
            .unwrap();

        let writer = client.clone();
        let write = tokio::spawn(async move { writer.emit("blocked", json!(null)).await });
        let first = timeout(WAIT, waits.recv()).await.unwrap().unwrap();
        let second = timeout(WAIT, waits.recv()).await.unwrap().unwrap();
        assert_ne!(first, second, "both the GET and POST must reach the peer");
        assert!(
            !write.is_finished(),
            "the outgoing POST must still be pending"
        );
        let first_waiter = client.clone();
        let stop = tokio::spawn(async move { first_waiter.disconnect().await });
        assert_eq!(timeout(WAIT, waits.recv()).await.unwrap(), Some(true));
        stop.abort();
        assert!(stop.await.unwrap_err().is_cancelled());
        // Cancelling one waiter must not detach the driver or strand other callers.
        timeout(WAIT, client.disconnect()).await.unwrap().unwrap();
        assert!(timeout(WAIT, write).await.unwrap().unwrap().is_err());
        assert!(
            timeout(WAIT, released).await.unwrap().is_err(),
            "shutdown must drop captured ACK state"
        );
        assert!(client.emit("afterStop", json!(null)).await.is_err());
        peer.abort();
        assert!(peer.await.unwrap_err().is_cancelled());
    }

    #[tokio::test]
    async fn shutdown_cancels_in_flight_reconnect() {
        let (initial, address) = listener().await;
        let (candidate, candidate_address) = listener().await;
        let peer = tokio::spawn(handshake(initial));
        let client = ClientBuilder::new(address)
            .transport_type(TransportType::Websocket)
            .on_reconnect(move || {
                let address = candidate_address.clone();
                async move {
                    let mut settings = ReconnectSettings::new();
                    settings.address(address);
                    settings
                }
                .boxed()
            })
            .connect()
            .await
            .unwrap();
        drop(peer.await.unwrap());
        let (mut tcp, _) = timeout(WAIT, candidate.accept()).await.unwrap().unwrap();
        // Read the upgrade request, but never answer it.
        let mut request = [0; 1];
        tcp.read_exact(&mut request).await.unwrap();
        timeout(WAIT, client.disconnect()).await.unwrap().unwrap();
        let mut remainder = Vec::new();
        timeout(WAIT, tcp.read_to_end(&mut remainder))
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn shutdown_wakes_reconnect_backoff() {
        let (initial, address) = listener().await;
        let peer = tokio::spawn(handshake(initial));
        let (attempt, mut attempts) = mpsc::unbounded_channel();
        let client = ClientBuilder::new(address)
            .transport_type(TransportType::Websocket)
            .reconnect_delay(60_000, 60_000)
            .on_reconnect(move || {
                attempt.send(()).unwrap();
                let mut settings = ReconnectSettings::new();
                settings.address("not a URL");
                std::future::ready(settings).boxed()
            })
            .connect()
            .await
            .unwrap();
        drop(peer.await.unwrap());
        // On this single-thread runtime, the failed URL parse and entry into backoff
        // happen before the driver yields to this receiver.
        timeout(WAIT, attempts.recv()).await.unwrap().unwrap();
        timeout(WAIT, client.disconnect()).await.unwrap().unwrap();
        assert!(
            attempts.recv().await.is_none(),
            "reconnect callback was not released"
        );
    }
}
