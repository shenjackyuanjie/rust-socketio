use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use rust_socketio::{Event, Payload, TransportType};
use serde_json::json;
use tokio::{
    net::{TcpListener, TcpStream},
    sync::mpsc,
    time::timeout,
};
use tokio_tungstenite::{WebSocketStream, accept_async, tungstenite::Message};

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
    let mut peer = engine_handshake(stream).await;
    assert_eq!(recv(&mut peer).await, Message::text("40"));
    send(&mut peer, r#"40{"sid":"socket"}"#).await;
    peer
}

async fn engine_handshake(stream: TcpStream) -> Peer {
    let mut peer = timeout(WAIT, accept_async(stream)).await.unwrap().unwrap();
    // 心跳期限远大于测试预算：本地停止不能等下一次心跳。
    send(&mut peer, ENGINE_OPEN).await;
    assert_eq!(recv(&mut peer).await, Message::text("3"));
    peer
}

async fn send(peer: &mut Peer, text: &str) {
    timeout(WAIT, peer.send(Message::text(text)))
        .await
        .unwrap()
        .unwrap();
}

async fn send_events(listener: TcpListener) {
    let mut peer = handshake(listener).await;
    for packet in [
        r#"42["authFailed"]"#,
        r#"42["unregistered"]"#,
        r#"42["message",{"text":"hi"}]"#,
    ] {
        send(&mut peer, packet).await;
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

async fn namespace_peer(listener: TcpListener) -> Peer {
    let (stream, _) = timeout(WAIT, listener.accept()).await.unwrap().unwrap();
    let mut peer = engine_handshake(stream).await;
    assert_eq!(recv(&mut peer).await, Message::text("40/admin,"));
    peer
}

#[tokio::test]
async fn sync_confirmation_waits_for_the_selected_namespace() {
    let (listener, address) = listener().await;
    let (open, mut opened) = mpsc::unbounded_channel();
    let client = tokio::task::spawn_blocking(move || {
        rust_socketio::ClientBuilder::new(address)
            .namespace("/admin")
            .transport_type(TransportType::Websocket)
            .on(Event::Connect, move |_, _| open.send(()).unwrap())
            .connect_confirmed(WAIT)
            .unwrap()
    });
    let mut peer = namespace_peer(listener).await;
    send(&mut peer, r#"40/other,{"sid":"foreign"}"#).await;
    send(&mut peer, r#"44/other,{"message":"foreign rejection"}"#).await;
    send(&mut peer, "2").await;
    assert_eq!(recv(&mut peer).await, Message::text("3"));
    assert!(!client.is_finished());
    send(&mut peer, r#"40/admin,{"sid":"accepted"}"#).await;
    let client = timeout(WAIT, client).await.unwrap().unwrap();
    timeout(WAIT, opened.recv()).await.unwrap().unwrap();
    let done = tokio::task::spawn_blocking(move || client.disconnect().unwrap());
    assert_eq!(recv(&mut peer).await, Message::text("41/admin,"));
    assert_eq!(recv(&mut peer).await, Message::text("1"));
    done.await.unwrap();
}

#[tokio::test]
async fn sync_confirmation_has_a_deadline_even_with_engineio_heartbeats() {
    let (listener, address) = listener().await;
    let client = tokio::task::spawn_blocking(move || {
        rust_socketio::ClientBuilder::new(address)
            .namespace("/admin")
            .transport_type(TransportType::Websocket)
            .connect_raw_confirmed(Duration::from_millis(350))
    });
    let mut peer = namespace_peer(listener).await;
    send(&mut peer, "2").await;
    assert_eq!(recv(&mut peer).await, Message::text("3"));
    assert!(matches!(
        timeout(WAIT, client).await.unwrap().unwrap(),
        Err(rust_socketio::Error::NamespaceTimeout)
    ));
}

async fn send_binary(peer: &mut Peer, data: &[u8]) {
    timeout(WAIT, peer.send(Message::binary(data.to_vec())))
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn malformed_binary_ack_does_not_disable_sync_dispatch() {
    let (listener, address) = listener().await;
    let (report, mut events) = mpsc::unbounded_channel();
    let errors = report.clone();
    let dial = tokio::task::spawn_blocking(move || {
        let client = rust_socketio::ClientBuilder::new(address)
            .transport_type(TransportType::Websocket)
            .reconnect(false)
            .on(Event::Error, move |_, _| errors.send("error").unwrap())
            .on("done", move |_, _| report.send("done").unwrap())
            .connect_confirmed(WAIT)
            .unwrap();
        client
            .emit_with_ack("request", json!(null), WAIT, |_, _| panic!("invalid ACK"))
            .unwrap();
        client
    });
    let mut peer = handshake(listener).await;
    let client = timeout(WAIT, dial).await.unwrap().unwrap();
    assert_eq!(
        recv(&mut peer).await,
        Message::text(r#"420["request",null]"#)
    );
    send(
        &mut peer,
        r#"461-0[{"_placeholder":true,"num":0},[{"_placeholder":true,"num":0}]]"#,
    )
    .await;
    send_binary(&mut peer, &[1]).await;
    send(&mut peer, r#"42["done"]"#).await;
    for expected in ["error", "done"] {
        assert_eq!(timeout(WAIT, events.recv()).await.unwrap(), Some(expected));
    }
    tokio::task::spawn_blocking(move || client.disconnect().unwrap())
        .await
        .unwrap();
}

#[tokio::test]
async fn sync_retires_acks_before_reconnect_and_reports_rejection() {
    let (first, address) = listener().await;
    let (next, target) = listener().await;
    let (report, mut errors) = mpsc::unbounded_channel();
    let (held, released) = tokio::sync::oneshot::channel::<()>();
    let dial = tokio::task::spawn_blocking(move || {
        let client = rust_socketio::ClientBuilder::new(address)
            .transport_type(TransportType::Websocket)
            .reconnect_on_disconnect(true)
            .reconnect_delay(10, 20)
            .on(Event::Error, move |error, _| report.send(error).unwrap())
            .connect_confirmed(WAIT)
            .unwrap();
        client.set_reconnect_url(target).unwrap();
        client
            .emit_with_ack(
                "request",
                json!(null),
                Duration::from_secs(60),
                move |_, _| {
                    let _held = &held;
                    panic!("unexpected ACK");
                },
            )
            .unwrap();
        client
    });
    let mut peer = handshake(first).await;
    let client = timeout(WAIT, dial).await.unwrap().unwrap();
    assert_eq!(
        recv(&mut peer).await,
        Message::text(r#"420["request",null]"#)
    );
    send(&mut peer, "41").await;
    assert_eq!(recv(&mut peer).await, Message::text("1"));
    let (stream, _) = timeout(WAIT, next.accept()).await.unwrap().unwrap();
    let mut candidate = engine_handshake(stream).await;
    assert_eq!(recv(&mut candidate).await, Message::text("40"));
    assert!(timeout(WAIT, released).await.unwrap().is_err());
    send(&mut candidate, r#"44{"message":"denied"}"#).await;
    let error = timeout(WAIT, errors.recv()).await.unwrap().unwrap();
    assert!(
        matches!(error, Payload::Text(values) if values[0].as_str().unwrap().contains("denied"))
    );
    tokio::task::spawn_blocking(move || client.disconnect().unwrap())
        .await
        .unwrap();
}

#[tokio::test]
async fn dropping_last_raw_client_releases_idle_ack() {
    let (listener, address) = listener().await;
    let (held, released) = tokio::sync::oneshot::channel::<()>();
    let dial = tokio::task::spawn_blocking(move || {
        let client = rust_socketio::ClientBuilder::new(address)
            .transport_type(TransportType::Websocket)
            .connect_raw_confirmed(WAIT)
            .unwrap();
        client
            .emit_with_ack(
                "request",
                json!(null),
                Duration::from_secs(60),
                move |_, _| {
                    let _held = &held;
                    panic!("unexpected ACK");
                },
            )
            .unwrap();
    });
    let mut peer = handshake(listener).await;
    assert_eq!(
        recv(&mut peer).await,
        Message::text(r#"420["request",null]"#)
    );
    timeout(WAIT, dial).await.unwrap().unwrap();
    assert!(timeout(WAIT, released).await.unwrap().is_err());
}

#[tokio::test]
async fn sync_does_not_consume_a_text_event_as_a_missing_attachment() {
    let (listener, address) = listener().await;
    let (report, mut reports) = mpsc::unbounded_channel();
    let err = report.clone();
    let dial = tokio::task::spawn_blocking(move || {
        rust_socketio::ClientBuilder::new(address)
            .transport_type(TransportType::Websocket)
            .reconnect(false)
            .on_any(move |event, _payload, _| report.send(event).unwrap())
            .on(Event::Error, move |_, _| err.send(Event::Error).unwrap())
            .connect()
            .unwrap()
    });
    let mut peer = handshake(listener).await;
    let client = timeout(WAIT, dial).await.unwrap().unwrap();
    send(
        &mut peer,
        r#"452-["partial",{"_placeholder":true,"num":0},{"_placeholder":true,"num":1}]"#,
    )
    .await;
    send_binary(&mut peer, &[0, 0x1e, 0xff]).await;
    send(&mut peer, r#"42["notAnAttachment",true]"#).await;
    assert_eq!(recv(&mut peer).await, Message::text("1"));
    assert_eq!(
        timeout(WAIT, reports.recv()).await.unwrap(),
        Some(Event::Error)
    );
    tokio::task::spawn_blocking(move || assert!(client.emit("afterClose", json!(null)).is_err()))
        .await
        .unwrap();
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
    use tokio_tungstenite::tungstenite::protocol::frame::{
        FrameHeader,
        coding::{Data, OpCode},
    };

    #[tokio::test]
    async fn async_websocket_receive_limit_accepts_boundary_ack_and_rejects_larger_frame() {
        const LIMIT: usize = 4096;
        let (listener, address) = listener().await;
        let (error_tx, mut errors) = mpsc::unbounded_channel();
        let dial = tokio::spawn(
            ClientBuilder::new(address)
                .transport_type(TransportType::Websocket)
                .max_websocket_receive_bytes(LIMIT)
                .reconnect(false)
                .on(Event::Error, move |payload, _| {
                    let _ = error_tx.send(payload);
                    async {}.boxed()
                })
                .connect_confirmed(WAIT),
        );
        let mut peer = handshake(listener).await;
        let client = timeout(WAIT, dial).await.unwrap().unwrap().unwrap();
        let (ack_tx, mut acks) = mpsc::unbounded_channel();
        client
            .emit_with_ack("request", json!(null), WAIT, move |payload, _| {
                ack_tx.send(payload).unwrap();
                async {}.boxed()
            })
            .await
            .unwrap();
        assert_eq!(
            recv(&mut peer).await,
            Message::text(r#"420["request",null]"#)
        );

        let data = "x".repeat(LIMIT - r#"430[""]"#.len());
        let at_limit = format!(r#"430["{data}"]"#);
        assert_eq!(at_limit.len(), LIMIT);
        // Tungstenite 将一条 Message::Text 写入一个完整的文本帧。
        send(&mut peer, &at_limit).await;
        let ack = timeout(WAIT, acks.recv()).await.unwrap().unwrap();
        assert!(
            matches!(ack, Payload::Text(values) if values == [json!([data])]),
            "应收到完整的边界 ACK"
        );

        // 只发超限帧的头部，确认单帧上限在读取负载之前生效，
        // 避免只有完整消息上限也能通过这条回归。
        let oversized = LIMIT + 1;
        let mut header = Vec::new();
        FrameHeader {
            is_final: true,
            opcode: OpCode::Data(Data::Text),
            ..FrameHeader::default()
        }
        .format(oversized as u64, &mut header)
        .unwrap();
        timeout(WAIT, peer.get_mut().write_all(&header))
            .await
            .unwrap()
            .unwrap();
        let error = timeout(WAIT, errors.recv()).await.unwrap().unwrap();
        assert_eq!(error, Payload::from("EngineIO Error"));
    }

    #[tokio::test]
    async fn async_confirmation_reports_rejection_instead_of_returning_a_client() {
        let (listener, address) = listener().await;
        let client = tokio::spawn(
            ClientBuilder::new(address)
                .namespace("/admin")
                .transport_type(TransportType::Websocket)
                .connect_confirmed(WAIT),
        );
        let mut peer = namespace_peer(listener).await;
        send(&mut peer, r#"44/admin,{"message":"denied"}"#).await;
        assert!(matches!(
            timeout(WAIT, client).await.unwrap().unwrap(),
            Err(rust_socketio::Error::NamespaceRejected(reason)) if reason.contains("denied")
        ));
    }

    #[tokio::test]
    async fn legacy_rejection_stops_dispatch_and_does_not_reconnect() {
        let (listener, address) = listener().await;
        let (report, mut reports) = mpsc::unbounded_channel();
        let unexpected_event = report.clone();
        let unexpected_reconnect = report.clone();
        let dial = tokio::spawn(
            ClientBuilder::new(address)
                .namespace("/admin")
                .transport_type(TransportType::Websocket)
                .on(Event::Error, move |payload, _| {
                    report.send(payload).unwrap();
                    async {}.boxed()
                })
                .on("afterRejection", move |payload, _| {
                    unexpected_event.send(payload).unwrap();
                    async {}.boxed()
                })
                .on_reconnect(move || {
                    unexpected_reconnect
                        .send("unexpected reconnect".into())
                        .unwrap();
                    async { ReconnectSettings::new() }.boxed()
                })
                .connect(),
        );
        let mut peer = namespace_peer(listener).await;
        let client = timeout(WAIT, dial).await.unwrap().unwrap().unwrap();
        peer.feed(Message::text(r#"44/admin,{"message":"denied"}"#))
            .await
            .unwrap();
        send(&mut peer, r#"42/admin,["afterRejection",true]"#).await;
        let payload = timeout(WAIT, reports.recv()).await.unwrap().unwrap();
        assert!(
            matches!(payload, Payload::Text(values) if values[0].as_str().unwrap().contains("denied"))
        );
        assert_eq!(recv(&mut peer).await, Message::text("1"));
        assert_eq!(timeout(WAIT, reports.recv()).await.unwrap(), None);
        assert!(client.emit("afterRejection", json!(null)).await.is_err());
    }

    #[tokio::test]
    async fn upload_arguments_keep_one_binary_frame_and_deliver_ack_once() {
        let (listener, address) = listener().await;
        // 用一块正常文件数据验证元数据前后顺序和原生二进制帧，不测试内容哈希。
        let bytes = bytes::Bytes::from(vec![0x2a; 512 * 1024]);
        let expected = bytes.clone();
        let peer = tokio::spawn(async move {
            let mut peer = handshake(listener).await;
            let header = recv(&mut peer).await.into_text().unwrap();
            let (id, args) = header
                .strip_prefix("451-")
                .unwrap()
                .split_once('[')
                .unwrap();
            assert!(id.parse::<u32>().is_ok());
            let args: serde_json::Value = serde_json::from_str(&format!("[{args}")).unwrap();
            assert_eq!(
                args,
                json!([
                    "uploadFile", "file-metadata", 524_288, {"_placeholder": true, "num": 0}, "chunk-metadata",
                ])
            );
            assert_eq!(recv(&mut peer).await, Message::binary(expected));
            let ack = format!("43{id}[true]");
            send(&mut peer, &ack).await;
            send(&mut peer, &ack).await;
            send(&mut peer, r#"42["finished"]"#).await;
            assert_eq!(recv(&mut peer).await, Message::text("41"));
        });

        let (tx, mut rx) = mpsc::unbounded_channel();
        let done = tx.clone();
        let client = ClientBuilder::new(address)
            .transport_type(TransportType::Websocket)
            .reconnect(false)
            .on("finished", move |_, _| {
                done.send(None).unwrap();
                async {}.boxed()
            })
            .connect_confirmed(WAIT)
            .await
            .unwrap();
        client
            .emit_with_binary_attachment_and_ack(
                "uploadFile",
                vec![json!("file-metadata"), json!(524_288)],
                bytes,
                vec![json!("chunk-metadata")],
                WAIT,
                move |payload, _| {
                    tx.send(Some(payload)).unwrap();
                    async {}.boxed()
                },
            )
            .await
            .unwrap();
        assert_eq!(
            timeout(WAIT, rx.recv()).await.unwrap(),
            Some(Some(Payload::Text(vec![json!([true])]))),
        );
        assert_eq!(timeout(WAIT, rx.recv()).await.unwrap(), Some(None));
        client.disconnect().await.unwrap();
        peer.await.unwrap();
    }

    #[tokio::test]
    async fn mixed_binary_events_and_acks_keep_argument_order_and_deliver_once() {
        let (listener, address) = listener().await;
        let (received, mut reports) = mpsc::unbounded_channel();
        let event = received.clone();
        let done = received.clone();
        let peer = tokio::spawn(async move {
            let mut peer = handshake(listener).await;
            assert_eq!(
                recv(&mut peer).await,
                Message::text(r#"420["request",null]"#)
            );
            send(&mut peer, r#"452-["file\"ready",{"nested":{"_placeholder":true,"num":1}}, {"_placeholder":true,"num":0}, "label"]"#).await;
            send_binary(&mut peer, &[0, 0x1e, 0xff]).await;
            send_binary(&mut peer, &[]).await;
            send(&mut peer, r#"462-0["accepted", {"_placeholder":true,"num":1}, [{"_placeholder":true,"num":0}]]"#).await;
            send_binary(&mut peer, &[7]).await;
            send_binary(&mut peer, &[8]).await;
            send(&mut peer, r#"430["duplicate ACK"]"#).await;
            send(&mut peer, r#"42["done"]"#).await;
            assert_eq!(recv(&mut peer).await, Message::text("41"));
            assert_eq!(recv(&mut peer).await, Message::text("1"));
        });
        let client = ClientBuilder::new(address)
            .transport_type(TransportType::Websocket)
            .on("file\"ready", move |payload, _| {
                event.send(payload).unwrap();
                async {}.boxed()
            })
            .on("done", move |payload, _| {
                done.send(payload).unwrap();
                async {}.boxed()
            })
            .connect()
            .await
            .unwrap();
        client
            .emit_with_ack("request", json!(null), WAIT, move |payload, _| {
                received.send(payload).unwrap();
                async {}.boxed()
            })
            .await
            .unwrap();
        for expected in [
            Payload::Text(vec![
                json!({"nested":{"type":"Buffer","base64":""}}),
                json!({"type":"Buffer","base64":"AB7/"}),
                json!("label"),
            ]),
            Payload::Text(vec![
                json!("accepted"),
                json!({"type":"Buffer","base64":"CA=="}),
                json!([{"type":"Buffer","base64":"Bw=="}]),
            ]),
            Payload::Text(vec![]),
        ] {
            assert_eq!(
                timeout(WAIT, reports.recv()).await.unwrap().unwrap(),
                expected
            );
        }
        timeout(WAIT, client.disconnect()).await.unwrap().unwrap();
        peer.await.unwrap();
    }

    #[tokio::test]
    async fn attachment_deadline_is_not_reset_by_partial_progress_or_heartbeats() {
        let (listener, address) = listener().await;
        let (failed, mut failures) = mpsc::unbounded_channel();
        let dial = tokio::spawn(
            ClientBuilder::new(address)
                .transport_type(TransportType::Websocket)
                .reconnect(false)
                .on(Event::Error, move |payload, _| {
                    failed.send(payload).unwrap();
                    async {}.boxed()
                })
                .connect(),
        );
        let mut peer = handshake(listener).await;
        let client = timeout(WAIT, dial).await.unwrap().unwrap().unwrap();
        send(
            &mut peer,
            r#"452-["partial",{"_placeholder":true,"num":0},{"_placeholder":true,"num":1}]"#,
        )
        .await;
        send(&mut peer, "2").await;
        assert_eq!(recv(&mut peer).await, Message::text("3"));
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(10)).await;
        tokio::time::resume();
        send_binary(&mut peer, &[1]).await;
        send(&mut peer, "2").await;
        assert_eq!(recv(&mut peer).await, Message::text("3"));
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(6)).await;
        tokio::time::resume();
        assert_eq!(recv(&mut peer).await, Message::text("1"));
        let payload = timeout(WAIT, failures.recv()).await.unwrap().unwrap();
        assert!(
            matches!(payload, Payload::Text(values) if values[0].as_str().unwrap().contains("binary attachments"))
        );
        assert!(client.emit("afterClose", json!(null)).await.is_err());
        timeout(WAIT, client.disconnect()).await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn ack_responder_cannot_write_after_reconnection() {
        let (initial, address) = listener().await;
        let (replacement, next_address) = listener().await;
        let (held, mut requests) = mpsc::unbounded_channel();
        let dial = tokio::spawn(
            ClientBuilder::new(address)
                .transport_type(TransportType::Websocket)
                .on_with_ack("request", move |_, _, reply| {
                    held.send(reply.unwrap()).unwrap();
                    async {}.boxed()
                })
                .on_reconnect(move || {
                    let mut settings = ReconnectSettings::new();
                    settings.address(next_address.clone());
                    async move { settings }.boxed()
                })
                .connect_confirmed(WAIT),
        );
        let mut first = handshake(initial).await;
        let client = timeout(WAIT, dial).await.unwrap().unwrap().unwrap();
        send(&mut first, r#"427["request"]"#).await;
        let responder = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
        drop(first);
        let mut second = handshake(replacement).await;
        // The second request proves that the replacement generation has been published.
        send(&mut second, r#"427["request"]"#).await;
        let fresh = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
        assert!(matches!(
            responder.send(json!("stale")).await,
            Err(rust_socketio::Error::IllegalActionBeforeOpen())
        ));
        fresh.send(json!("fresh")).await.unwrap();
        assert_eq!(recv(&mut second).await, Message::text(r#"437["fresh"]"#));
        timeout(WAIT, client.disconnect()).await.unwrap().unwrap();
        assert_eq!(recv(&mut second).await, Message::text("41"));
        assert_eq!(recv(&mut second).await, Message::text("1"));
    }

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

    // 无需依赖系统 TCP 缓冲区：读到目标 POST 后保留套接字，不返回 HTTP 响应。
    async fn stalled_polling(
        listener: TcpListener,
        observed: mpsc::UnboundedSender<Vec<u8>>,
        mut release_close: Option<oneshot::Receiver<()>>,
    ) {
        let mut opened = false;
        let mut pending = Vec::new();
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            let Some((mut stream, get, body)) = timeout(WAIT, read_request(stream)).await.unwrap()
            else {
                continue;
            };
            let response = match (get, body.as_slice()) {
                (true, _) if !opened => {
                    opened = true;
                    ENGINE_OPEN
                }
                (false, b"3" | b"40") => "ok",
                (false, b"41" | b"1") => {
                    if body == b"41" {
                        observed.send(body).unwrap();
                        if let Some(release) = release_close.take() {
                            timeout(WAIT, release).await.unwrap().unwrap();
                        }
                    } else {
                        observed.send(body).unwrap();
                    }
                    "ok"
                }
                (false, body)
                    if body
                        .windows(b"ackRequested".len())
                        .any(|s| s == b"ackRequested") =>
                {
                    "ok"
                }
                _ => {
                    observed.send(body).unwrap();
                    pending.push(stream);
                    continue;
                }
            };
            respond(&mut stream, response).await;
        }
    }

    async fn respond(stream: &mut TcpStream, response: &str) {
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response}",
            response.len()
        );
        timeout(WAIT, stream.write_all(response.as_bytes()))
            .await
            .unwrap()
            .unwrap();
    }

    async fn read_request(stream: TcpStream) -> Option<(TcpStream, bool, Vec<u8>)> {
        let mut request = BufReader::new(stream);
        let mut start = String::new();
        request.read_line(&mut start).await.unwrap();
        if start.is_empty() {
            return None;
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
        Some((request.into_inner(), start.starts_with("GET "), body))
    }

    async fn polling_client(address: String) -> rust_socketio::asynchronous::Client {
        timeout(
            WAIT,
            ClientBuilder::new(address.replacen("ws://", "http://", 1))
                .transport_type(TransportType::Polling)
                .connect(),
        )
        .await
        .unwrap()
        .unwrap()
    }

    async fn next_post(observed: &mut mpsc::UnboundedReceiver<Vec<u8>>) -> Vec<u8> {
        timeout(WAIT, async {
            loop {
                let body = observed.recv().await.expect("测试服务提前退出");
                if !body.is_empty() {
                    return body;
                }
            }
        })
        .await
        .expect("等待 POST 超时")
    }

    type GatedPost = (Vec<u8>, oneshot::Sender<()>);

    async fn gated_polling(
        listener: TcpListener,
        mut ping_once: bool,
        observed: mpsc::UnboundedSender<GatedPost>,
    ) {
        let mut opened = false;
        let mut connected = false;
        let mut pending = Vec::new();
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            let Some((mut stream, get, body)) = timeout(WAIT, read_request(stream)).await.unwrap()
            else {
                continue;
            };
            let response = match (get, opened, connected) {
                (true, false, _) => {
                    opened = true;
                    ENGINE_OPEN
                }
                (false, _, false) => {
                    assert!(matches!(body.as_slice(), b"3" | b"40"));
                    connected = body == b"40";
                    "ok"
                }
                (true, _, _) if ping_once => {
                    ping_once = false;
                    "2"
                }
                (true, _, _) => {
                    pending.push(stream);
                    continue;
                }
                (false, _, true) => {
                    let (release, wait) = oneshot::channel();
                    observed.send((body, release)).unwrap();
                    if timeout(WAIT, wait).await.unwrap().is_err() {
                        continue;
                    }
                    "ok"
                }
            };
            respond(&mut stream, response).await;
        }
    }

    async fn gate_post(
        requests: &mut mpsc::UnboundedReceiver<GatedPost>,
        expected: &[u8],
    ) -> oneshot::Sender<()> {
        let (body, gate) = timeout(WAIT, requests.recv())
            .await
            .unwrap()
            .expect("测试服务提前退出");
        assert_eq!(
            String::from_utf8_lossy(&body),
            String::from_utf8_lossy(expected)
        );
        gate
    }

    async fn finish_gated(
        client: &rust_socketio::asynchronous::Client,
        requests: &mut mpsc::UnboundedReceiver<GatedPost>,
        peer: tokio::task::JoinHandle<()>,
    ) {
        let (closed, ()) = tokio::join!(timeout(WAIT, client.disconnect()), async {
            gate_post(requests, b"41").await.send(()).unwrap();
            gate_post(requests, b"1").await.send(()).unwrap();
        });
        closed.unwrap().unwrap();
        peer.abort();
        assert!(
            timeout(WAIT, peer)
                .await
                .unwrap()
                .unwrap_err()
                .is_cancelled()
        );
    }

    #[tokio::test]
    async fn cancelled_post_waiting_for_pong_is_not_sent() {
        let (listener, address) = listener().await;
        let (observed, mut requests) = mpsc::unbounded_channel();
        let peer = tokio::spawn(gated_polling(listener, true, observed));
        let client = polling_client(address).await;
        let pong = gate_post(&mut requests, b"3").await;
        let (capture, released) = oneshot::channel::<()>();

        // 当前线程运行时只有在可运行任务都已让出后才推进虚拟时间。
        // Pong 已占用写锁，此次超时前，业务发送任务会先轮询到写锁排队。
        tokio::time::pause();
        assert!(
            timeout(
                Duration::from_millis(1),
                client.emit_with_ack(
                    "cancelled",
                    json!(null),
                    Duration::from_secs(60),
                    move |_, _| {
                        let _keep_captured = &capture;
                        async { panic!("已取消请求不应收到 ACK") }.boxed()
                    },
                )
            )
            .await
            .is_err()
        );
        tokio::time::resume();

        pong.send(()).unwrap();
        let (sent, ()) = tokio::join!(
            timeout(WAIT, client.emit("afterPong", json!(null))),
            async {
                gate_post(&mut requests, br#"42["afterPong",null]"#)
                    .await
                    .send(())
                    .unwrap();
            }
        );
        sent.unwrap().unwrap();
        assert!(
            timeout(WAIT, released).await.unwrap().is_err(),
            "主动关闭前应已释放取消请求的 ACK"
        );
        finish_gated(&client, &mut requests, peer).await;
    }

    #[tokio::test]
    async fn dropping_unconsumed_send_result_revokes_ack() {
        let (listener, address) = listener().await;
        let dial = tokio::spawn(
            ClientBuilder::new(address)
                .transport_type(TransportType::Websocket)
                .connect_confirmed(WAIT),
        );
        let mut peer = handshake(listener).await;
        let client = timeout(WAIT, dial).await.unwrap().unwrap().unwrap();
        let (capture, released) = oneshot::channel::<()>();
        let mut write = client
            .emit_with_ack(
                "request",
                json!(null),
                Duration::from_secs(60),
                move |_, _| {
                    let _capture = &capture;
                    async { panic!("已取消的请求不应执行 ACK") }.boxed()
                },
            )
            .boxed();
        assert!(write.as_mut().now_or_never().is_none());
        assert_eq!(
            recv(&mut peer).await,
            Message::text(r#"420["request",null]"#)
        );
        // 后续发送已经完成，证明首个发送任务已交还结果，但调用方没有再轮询它。
        timeout(WAIT, client.emit("barrier", json!(null)))
            .await
            .unwrap()
            .unwrap();
        drop(write);
        assert!(timeout(WAIT, released).await.unwrap().is_err());
        client.disconnect().await.unwrap();
    }

    #[tokio::test]
    async fn sync_failed_attachment_retires_transport_before_next_header() {
        let (listener, address) = listener().await;
        let (observed, mut requests) = mpsc::unbounded_channel();
        let peer = tokio::spawn(gated_polling(listener, false, observed));
        let upload = tokio::task::spawn_blocking(move || {
            let client = rust_socketio::ClientBuilder::new(address.replacen("ws://", "http://", 1))
                .transport_type(TransportType::Polling)
                .connect_raw()
                .unwrap();
            assert!(client.emit("upload", vec![1u8]).is_err());
            assert!(client.emit("after", json!(null)).is_err());
            client.disconnect().unwrap();
        });
        gate_post(
            &mut requests,
            br#"451-["upload",{"_placeholder":true,"num":0}]"#,
        )
        .await
        .send(())
        .unwrap();
        // 服务端已接受头，但附件 POST 没有响应就断开。
        drop(gate_post(&mut requests, b"bAQ==").await);
        gate_post(&mut requests, b"1").await.send(()).unwrap();
        timeout(WAIT, upload).await.unwrap().unwrap();
        peer.abort();
    }

    #[tokio::test]
    async fn dropping_started_binary_send_preserves_attachments_and_order() {
        use std::{
            future::{Future, poll_fn},
            task::Poll,
        };

        let (listener, address) = listener().await;
        let (observed, mut requests) = mpsc::unbounded_channel();
        let peer = tokio::spawn(gated_polling(listener, false, observed));
        let client = polling_client(address).await;

        let mut upload = Box::pin(client.emit("upload", vec![0u8, 0x1e, 0xff]));
        let header = tokio::select! {
            gate = gate_post(&mut requests, br#"451-["upload",{"_placeholder":true,"num":0}]"#) => gate,
            result = &mut upload => panic!("首帧尚未确认：{result:?}"),
        };
        drop(upload);
        let mut later = Box::pin(client.emit("afterUpload", json!(null)));
        assert!(
            poll_fn(|cx| Poll::Ready(later.as_mut().poll(cx)))
                .await
                .is_pending()
        );
        header.send(()).unwrap();

        gate_post(&mut requests, b"bAB7/").await.send(()).unwrap();
        gate_post(&mut requests, br#"42["afterUpload",null]"#)
            .await
            .send(())
            .unwrap();
        timeout(WAIT, later).await.unwrap().unwrap();
        finish_gated(&client, &mut requests, peer).await;
    }

    #[tokio::test]
    async fn shutdown_does_not_send_a_namespace_frame_after_an_interrupted_binary_header() {
        let (listener, address) = listener().await;
        let (observed, mut requests) = mpsc::unbounded_channel();
        let peer = tokio::spawn(stalled_polling(listener, observed, None));
        let client = polling_client(address).await;
        let mut upload = Box::pin(client.emit("upload", vec![0u8, 0x1e, 0xff]));
        tokio::select! {
            body = next_post(&mut requests) => {
                assert_eq!(body, br#"451-["upload",{"_placeholder":true,"num":0}]"#);
            }
            result = &mut upload => panic!("首帧尚未确认：{result:?}"),
        }

        timeout(WAIT, client.disconnect()).await.unwrap().unwrap();
        assert!(timeout(WAIT, upload).await.unwrap().is_err());
        // Engine.IO Close is not passed to the Socket.IO attachment decoder.
        assert_eq!(next_post(&mut requests).await, b"1");
        peer.abort();
        assert!(peer.await.unwrap_err().is_cancelled());
    }

    #[tokio::test]
    async fn shutdown_releases_unpolled_sends() {
        for with_ack in [false, true] {
            let (listener, address) = listener().await;
            let (observed, mut requests) = mpsc::unbounded_channel();
            let (_hold_close, release_close) = oneshot::channel();
            let peer = tokio::spawn(stalled_polling(listener, observed, Some(release_close)));
            let client = polling_client(address).await;
            let (capture, released) = oneshot::channel::<()>();
            let callback = move |_, _| {
                let _keep_captured = &capture;
                panic!("测试服务没有发送 ACK");
            };
            let mut write = if with_ack {
                client
                    .emit_with_ack("blocked", json!(null), Duration::from_secs(60), callback)
                    .boxed()
            } else {
                timeout(
                    WAIT,
                    client.emit_with_ack(
                        "ackRequested",
                        json!(null),
                        Duration::from_secs(60),
                        callback,
                    ),
                )
                .await
                .unwrap()
                .unwrap();
                client.emit("blocked", json!(null)).boxed()
            };
            tokio::select! {
                body = next_post(&mut requests) => {
                    assert!(std::str::from_utf8(&body).unwrap().contains(r#"["blocked",null]"#));
                }
                result = &mut write => panic!("慢 POST 不应已完成：{result:?}"),
            }

            // 保留 future，但不再轮询；关闭不应等待调用方恢复轮询。
            timeout(WAIT, client.disconnect()).await.unwrap().unwrap();
            assert!(
                timeout(WAIT, released).await.unwrap().is_err(),
                "关闭后仍持有 ACK"
            );
            assert!(matches!(
                timeout(WAIT, write).await.unwrap(),
                Err(rust_socketio::Error::IllegalActionBeforeOpen())
            ));
            assert!(
                timeout(WAIT, client.emit("afterStop", json!(null)))
                    .await
                    .unwrap()
                    .is_err()
            );
            // 服务端没有完成 41 请求，关闭仍应在自己的期限内退出。
            assert_eq!(next_post(&mut requests).await, b"41");
            peer.abort();
            assert!(
                timeout(WAIT, peer)
                    .await
                    .unwrap()
                    .unwrap_err()
                    .is_cancelled()
            );
        }
    }

    #[tokio::test]
    async fn shutdown_does_not_depend_on_first_waiter_being_polled() {
        let (listener, address) = listener().await;
        let (observed, mut requests) = mpsc::unbounded_channel();
        let (release, released) = oneshot::channel();
        let peer = tokio::spawn(stalled_polling(listener, observed, Some(released)));
        let client = polling_client(address).await;
        let mut first = Box::pin(client.disconnect());
        tokio::select! {
            body = next_post(&mut requests) => assert_eq!(body, b"41"),
            result = &mut first => panic!("关闭 POST 未返回，不应收尾：{result:?}"),
        }

        let mut second = Box::pin(client.disconnect());
        use std::{
            future::{Future, poll_fn},
            task::Poll,
        };
        assert!(
            poll_fn(|cx| Poll::Ready(second.as_mut().poll(cx)))
                .await
                .is_pending()
        );
        release.send(()).unwrap();
        timeout(WAIT, second).await.unwrap().unwrap();
        timeout(WAIT, first).await.unwrap().unwrap();
        timeout(WAIT, client.disconnect()).await.unwrap().unwrap();
        assert_eq!(next_post(&mut requests).await, b"1");
        assert!(matches!(
            requests.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
        peer.abort();
        assert!(
            timeout(WAIT, peer)
                .await
                .unwrap()
                .unwrap_err()
                .is_cancelled()
        );
    }

    #[tokio::test]
    async fn driver_panic_still_closes_and_releases_callbacks() {
        let (listener, address) = listener().await;
        let peer = tokio::spawn(async move {
            let mut peer = handshake(listener).await;
            send(&mut peer, r#"42["panicNow"]"#).await;
            assert_eq!(recv(&mut peer).await, Message::text("41"));
            assert_eq!(recv(&mut peer).await, Message::text("1"));
        });
        let (capture, released) = oneshot::channel::<()>();
        let client = timeout(
            WAIT,
            ClientBuilder::new(address)
                .transport_type(TransportType::Websocket)
                .on("panicNow", move |_, _| {
                    let _keep_captured = &capture;
                    async { panic!("模拟驱动回调异常") }.boxed()
                })
                .connect(),
        )
        .await
        .unwrap()
        .unwrap();
        // 不调用 disconnect：监督任务必须主动回收出现 JoinError 的驱动。
        timeout(WAIT, peer).await.unwrap().unwrap();
        assert!(timeout(WAIT, released).await.unwrap().is_err());
        timeout(WAIT, client.disconnect()).await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn websocket_rejects_invalid_utf8_without_closing_engineio() {
        use rust_engineio::{
            Error, Packet, PacketId, asynchronous::ClientBuilder as EngineBuilder,
        };

        let (listener, address) = listener().await;
        let peer = tokio::spawn(async move {
            let (stream, _) = timeout(WAIT, listener.accept()).await.unwrap().unwrap();
            let mut peer = engine_handshake(stream).await;
            assert_eq!(recv(&mut peer).await, Message::text("4valid"));
            assert_eq!(recv(&mut peer).await, Message::text("1"));
        });
        let (errors, mut reported) = mpsc::unbounded_channel();
        let client = timeout(
            WAIT,
            EngineBuilder::new(address.parse().unwrap())
                .on_error(move |err| {
                    errors.send(err).unwrap();
                    async {}.boxed()
                })
                .build_websocket(),
        )
        .await
        .unwrap()
        .unwrap();
        timeout(WAIT, client.connect()).await.unwrap().unwrap();
        let invalid = Packet::new(PacketId::Message, vec![0xff]);
        assert!(matches!(
            timeout(WAIT, client.emit(invalid)).await.unwrap(),
            Err(Error::InvalidUtf8(_))
        ));
        assert!(timeout(WAIT, reported.recv()).await.unwrap().is_some());
        assert!(client.is_connected());
        timeout(WAIT, client.emit(Packet::new(PacketId::Message, "valid")))
            .await
            .unwrap()
            .unwrap();
        timeout(WAIT, client.disconnect()).await.unwrap().unwrap();
        timeout(WAIT, peer).await.unwrap().unwrap();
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
        timeout(WAIT, tcp.read_exact(&mut request))
            .await
            .unwrap()
            .unwrap();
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
            timeout(WAIT, attempts.recv()).await.unwrap().is_none(),
            "reconnect callback was not released"
        );
    }
}
