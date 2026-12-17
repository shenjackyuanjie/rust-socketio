use super::generator::StreamGenerator;
use crate::attachment::{incomplete_attachment, AttachmentCollector, ATTACHMENT_TIMEOUT};
use crate::{
    error::Result,
    packet::{Packet, PacketId},
    Error,
};
use async_stream::try_stream;
use bytes::Bytes;
use futures_util::{Stream, StreamExt};
use rust_engineio::{
    asynchronous::Client as EngineClient, Packet as EnginePacket, PacketId as EnginePacketId,
};
use std::{
    fmt::Debug,
    pin::Pin,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex, Weak,
    },
};

#[derive(Clone)]
pub(crate) struct Socket {
    engine_client: Arc<EngineClient>,
    connected: Arc<AtomicBool>,
    /// 一次 Socket.IO 包由"头 + 若干附件"多帧组成，必须成组发出。
    // Once interrupted, only Engine.IO can close the transport.
    send_lock: Arc<tokio::sync::Mutex<bool>>,
    generator: StreamGenerator<Packet>,
    namespace: Arc<str>,
    generation: Arc<()>,
    confirmed: Arc<Mutex<Option<Packet>>>,
}

// A stopped connection can abandon a write, but cannot send another Socket.IO
// header after leaving the peer waiting for attachments.
struct BinarySend<'a> {
    interrupted: &'a mut bool,
    started: bool,
}

impl Drop for BinarySend<'_> {
    fn drop(&mut self) {
        if self.started {
            *self.interrupted = true;
        }
    }
}

impl Socket {
    /// Creates an instance of `Socket`.
    pub(super) fn new(engine_client: EngineClient, namespace: Arc<str>) -> Result<Self> {
        let connected = Arc::new(AtomicBool::default());
        Ok(Socket {
            engine_client: Arc::new(engine_client.clone()),
            connected: connected.clone(),
            send_lock: Arc::new(tokio::sync::Mutex::new(false)),
            generator: StreamGenerator::new(Self::stream(
                engine_client,
                connected,
                namespace.clone(),
            )),
            namespace,
            generation: Arc::new(()),
            confirmed: Arc::new(Mutex::new(None)),
        })
    }

    /// Connects to the server. This includes a connection of the underlying
    /// engine.io client and afterwards an opening socket.io request.
    pub async fn connect(&self) -> Result<()> {
        self.engine_client.connect().await?;

        // store the connected value as true, if the connection process fails
        // later, the value will be updated
        self.connected.store(true, Ordering::Release);

        Ok(())
    }

    pub(super) fn generation(&self) -> Weak<()> {
        Arc::downgrade(&self.generation)
    }

    pub(crate) async fn confirm(&self, timeout: std::time::Duration) -> Result<()> {
        let mut stream = self.clone();
        let confirmation = tokio::time::timeout(timeout, async {
            while let Some(packet) = stream.next().await {
                let packet = packet?;
                if packet.namespace_confirmation(&self.namespace)? {
                    return Ok(packet);
                }
            }
            Err(Error::StoppedEngineIoSocket)
        })
        .await
        .map_err(|_| Error::NamespaceTimeout)??;
        // The ordinary driver delivers the callback after the socket is published.
        *self.confirmed.lock()? = Some(confirmation);
        Ok(())
    }

    /// Disconnects from the server by sending a socket.io `Disconnect` packet. This results
    /// in the underlying engine.io transport to get closed as well.
    pub async fn disconnect(&self) -> Result<()> {
        self.connected.store(false, Ordering::Release);
        if self.is_engineio_connected() {
            self.engine_client.disconnect().await?;
        }
        Ok(())
    }

    /// Sends a `socket.io` packet to the server using the `engine.io` client.
    pub async fn send(&self, packet: Packet) -> Result<()> {
        self.send_if(packet, || true).await
    }

    pub(super) async fn send_if(
        &self,
        packet: Packet,
        should_send: impl Fn() -> bool,
    ) -> Result<()> {
        if !self.is_engineio_connected() || !self.connected.load(Ordering::Acquire) {
            return Err(Error::IllegalActionBeforeOpen());
        }

        // 头与附件必须连续发出：两个并发请求交错会让对端按错误的顺序重组附件。
        let mut interrupted = self.send_lock.lock().await;

        // 第一轮复查避免已取消的请求继续排队；真正提交首帧前还会再查。
        if *interrupted
            || !self.is_engineio_connected()
            || !self.connected.load(Ordering::Acquire)
            || !should_send()
        {
            return Err(Error::IllegalActionBeforeOpen());
        }

        // the packet, encoded as an engine.io message packet
        let engine_packet = EnginePacket::new(EnginePacketId::Message, Bytes::from(&packet));
        let has_attachments = packet
            .attachments
            .as_ref()
            .is_some_and(|items| !items.is_empty());
        let mut binary = BinarySend {
            interrupted: &mut interrupted,
            started: false,
        };
        let sent = self
            .engine_client
            .emit_if(engine_packet, || {
                let send = self.is_engineio_connected()
                    && self.connected.load(Ordering::Acquire)
                    && should_send();
                binary.started = send && has_attachments;
                send
            })
            .await?;
        if !sent {
            return Err(Error::IllegalActionBeforeOpen());
        }

        // 首帧已提交，取消调用方也不能截断后续附件。
        if let Some(attachments) = packet.attachments {
            for attachment in attachments {
                let engine_packet = EnginePacket::new(EnginePacketId::MessageBinary, attachment);
                self.engine_client.emit(engine_packet).await?;
            }
        }
        binary.started = false;

        Ok(())
    }

    fn stream(
        client: EngineClient,
        is_connected: Arc<AtomicBool>,
        namespace: Arc<str>,
    ) -> Pin<Box<impl Stream<Item = Result<Packet>> + Send>> {
        Box::pin(try_stream! {
                for await received_data in client.clone() {
                    let packet = received_data?;

                    if packet.packet_id == EnginePacketId::Message
                        || packet.packet_id == EnginePacketId::MessageBinary
                    {
                        let packet = Self::handle_engineio_packet(packet, client.clone()).await;
                        if packet.is_err() {
                            is_connected.store(false, Ordering::Release);
                            let _ = client.disconnect().await;
                        }
                        let packet = packet?;
                        let ended = packet.nsp == *namespace
                            && matches!(packet.packet_type, PacketId::Disconnect | PacketId::ConnectError);
                        if ended {
                            is_connected.store(false, Ordering::Release);
                        }
                        yield packet;
                        if ended {
                            break;
                        }
                    }
                }
        })
    }

    /// Handles new incoming engineio packets
    async fn handle_engineio_packet(
        packet: EnginePacket,
        mut client: EngineClient,
    ) -> Result<Packet> {
        if packet.packet_id == EnginePacketId::MessageBinary {
            return Err(Error::InvalidPacket());
        }
        let mut socket_packet = Packet::try_from(&packet.data)?;

        // Only handle attachments if there are any
        if socket_packet.attachment_count > 0 {
            let deadline = tokio::time::Instant::now() + ATTACHMENT_TIMEOUT;
            let mut collector = AttachmentCollector::new(socket_packet.attachment_count)?;
            while collector.wants_more() {
                if tokio::time::Instant::now() >= deadline {
                    return Err(Error::AttachmentTimeout);
                }
                let next = tokio::time::timeout_at(deadline, client.next())
                    .await
                    .map_err(|_| Error::AttachmentTimeout)?
                    .ok_or_else(incomplete_attachment)??;
                collector.push(next)?;
            }
            collector.finish(&mut socket_packet);
        }

        Ok(socket_packet)
    }

    fn is_engineio_connected(&self) -> bool {
        self.engine_client.is_connected()
    }
}

impl Stream for Socket {
    type Item = Result<Packet>;

    fn poll_next(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        let confirmed = self
            .confirmed
            .lock()
            .map(|mut slot| slot.take())
            .map_err(Error::from);
        match confirmed {
            Ok(Some(packet)) => std::task::Poll::Ready(Some(Ok(packet))),
            Err(error) => std::task::Poll::Ready(Some(Err(error))),
            Ok(None) => self.generator.poll_next_unpin(cx),
        }
    }
}

impl Debug for Socket {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Socket")
            .field("engine_client", &self.engine_client)
            .field("connected", &self.connected)
            .finish()
    }
}
