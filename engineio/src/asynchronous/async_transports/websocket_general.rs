use std::{sync::Arc, task::Poll};

use crate::{error::Result, Error, Packet, PacketId};
use bytes::{BufMut, Bytes, BytesMut};
use futures_util::{
    ready,
    stream::{SplitSink, SplitStream},
    FutureExt, SinkExt, Stream, StreamExt,
};
use tokio::{net::TcpStream, sync::Mutex};
use tokio_tungstenite::tungstenite::{Message, Utf8Bytes};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

type AsyncWebsocketSender = SplitSink<WebSocketStream<MaybeTlsStream<TcpStream>>, Message>;
type AsyncWebsocketReceiver = SplitStream<WebSocketStream<MaybeTlsStream<TcpStream>>>;

/// A general purpose asynchronous websocket transport type. Holds
/// the sender and receiver stream of a websocket connection
/// and implements the common methods `update` and `emit`. This also
/// implements `Stream`.
#[derive(Clone)]
pub(crate) struct AsyncWebsocketGeneralTransport {
    sender: Arc<Mutex<AsyncWebsocketSender>>,
    receiver: Arc<Mutex<AsyncWebsocketReceiver>>,
}

impl AsyncWebsocketGeneralTransport {
    pub(crate) async fn new(
        sender: SplitSink<WebSocketStream<MaybeTlsStream<TcpStream>>, Message>,
        receiver: SplitStream<WebSocketStream<MaybeTlsStream<TcpStream>>>,
    ) -> Self {
        AsyncWebsocketGeneralTransport {
            sender: Arc::new(Mutex::new(sender)),
            receiver: Arc::new(Mutex::new(receiver)),
        }
    }

    /// Sends probe packet to ensure connection is valid, then sends upgrade
    /// request
    pub(crate) async fn upgrade(&self) -> Result<()> {
        // 整段升级（等锁、两次写、读 probe 回执）共用一个期限，任一步卡住都要能退出。
        tokio::time::timeout(crate::DEFAULT_CONNECT_TIMEOUT, self.upgrade_probe())
            .await
            .map_err(|_| Error::OpenTimeout())?
    }

    async fn upgrade_probe(&self) -> Result<()> {
        let mut receiver = self.receiver.lock().await;
        let mut sender = self.sender.lock().await;

        sender
            .send(Message::text(Utf8Bytes::try_from(Bytes::from(
                Packet::new(PacketId::Ping, Bytes::from("probe")),
            ))?))
            .await?;

        let msg = receiver
            .next()
            .await
            .ok_or(Error::IllegalWebsocketUpgrade())??;

        if msg.into_data() != Bytes::from(Packet::new(PacketId::Pong, Bytes::from("probe"))) {
            return Err(Error::InvalidPacket());
        }

        sender
            .send(Message::text(Utf8Bytes::try_from(Bytes::from(
                Packet::new(PacketId::Upgrade, Bytes::from("")),
            ))?))
            .await?;

        Ok(())
    }

    pub(crate) async fn emit(&self, data: Bytes, is_binary_att: bool) -> Result<()> {
        let message = if is_binary_att {
            Message::binary(data)
        } else {
            // 这是本地校验；失败时没有接触 WebSocket 发送端。
            Message::text(Utf8Bytes::try_from(data)?)
        };

        self.sender.lock().await.send(message).await?;

        Ok(())
    }

    /// 把一帧 WebSocket 消息转成 Engine.IO 的字节流；控制帧直接忽略。
    fn frame_bytes(message: Message) -> Result<Option<Bytes>> {
        match message {
            Message::Text(str) => Ok(Some(Bytes::from(str))),
            Message::Binary(data) => {
                let mut msg = BytesMut::with_capacity(data.len() + 1);
                // 补上 Engine.IO 的 message 前缀，让整帧能被 `Packet::try_from` 直接解析。
                msg.put_u8(u8::from(PacketId::Message) + b'0');
                msg.put(data.as_ref());
                Ok(Some(msg.freeze()))
            }
            _ => Ok(None),
        }
    }

    pub(crate) async fn poll_next(&self) -> Result<Option<Bytes>> {
        loop {
            let mut receiver = self.receiver.lock().await;
            let next = receiver.next().await;
            match next {
                Some(Ok(message)) => {
                    if let Some(bytes) = Self::frame_bytes(message)? {
                        return Ok(Some(bytes));
                    }
                }
                Some(Err(err)) => return Err(err.into()),
                None => return Ok(None),
            }
        }
    }
}

impl Stream for AsyncWebsocketGeneralTransport {
    type Item = Result<Bytes>;

    fn poll_next(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        loop {
            let mut lock = ready!(Box::pin(self.receiver.lock()).poll_unpin(cx));
            let next = ready!(lock.poll_next_unpin(cx));

            match next {
                Some(Ok(message)) => {
                    if let Some(bytes) = Self::frame_bytes(message).transpose() {
                        return Poll::Ready(Some(bytes));
                    }
                }
                Some(Err(err)) => return Poll::Ready(Some(Err(err.into()))),
                None => return Poll::Ready(None),
            }
        }
    }
}
