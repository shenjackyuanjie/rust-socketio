use std::{
    ops::DerefMut,
    pin::Pin,
    sync::{
        Arc, OnceLock, Weak,
        atomic::{AtomicBool, AtomicI32, Ordering},
    },
};

use backoff::{ExponentialBackoffBuilder, backoff::Backoff};
use bytes::Bytes;
use futures_util::{Stream, StreamExt, future::BoxFuture, stream};
use log::{error, trace};
use rust_engineio::header::{HeaderMap, HeaderValue};
use serde_json::Value;
use tokio::{
    runtime::Handle,
    sync::{Notify, OwnedRwLockReadGuard, RwLock, oneshot, watch},
    time::{Duration, Instant, sleep, timeout},
};

use super::{
    ack::Ack,
    builder::ClientBuilder,
    callback::{Callback, DynAsyncCallback},
};
use crate::{
    CloseReason, Event, Payload,
    asynchronous::socket::Socket as InnerSocket,
    error::{Error, Result},
    packet::{Packet, PacketId},
};

const CLOSE_TIMEOUT: Duration = Duration::from_secs(1);

tokio::task_local! {
    static DRIVER_STOP: Arc<watch::Sender<bool>>;
}

#[derive(Clone, Copy, Default)]
enum DisconnectReason {
    /// There is no known reason for the disconnect; likely a network error
    #[default]
    Unknown,
    /// The server disconnected
    Server,
    /// Namespace rejection or a fatal Socket.IO framing error.
    Terminal,
}

/// Settings that can be updated before reconnecting to a server
#[derive(Default)]
pub struct ReconnectSettings {
    address: Option<String>,
    auth: Option<serde_json::Value>,
    headers: Option<HeaderMap>,
}

impl ReconnectSettings {
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the URL that will be used when reconnecting to the server
    pub fn address<T>(&mut self, address: T) -> &mut Self
    where
        T: Into<String>,
    {
        self.address = Some(address.into());
        self
    }

    /// Sets the authentication data that will be send in the opening request
    pub fn auth(&mut self, auth: serde_json::Value) {
        self.auth = Some(auth);
    }

    /// Adds an http header to a container that is going to completely replace opening headers on reconnect.
    /// If there are no headers set in `ReconnectSettings`, client will use headers initially set via the builder.
    pub fn opening_header<T: Into<HeaderValue>, K: Into<String>>(
        &mut self,
        key: K,
        val: T,
    ) -> &mut Self {
        self.headers
            .get_or_insert_default()
            .insert(key.into(), val.into());
        self
    }
}

/// A socket which handles communication with the server. It's initialized with
/// a specific address as well as an optional namespace to connect to. If `None`
/// is given the client will connect to the default namespace `"/"`.
#[derive(Clone)]
pub struct Client {
    /// The inner socket client to delegate the methods to.
    socket: Arc<SocketSlot>,
    outstanding_acks: AckTable,
    next_ack_id: Arc<AtomicI32>,
    // namespace, for multiplexing messages
    nsp: String,
    // Data send in the opening packet (commonly used as for auth)
    auth: Option<serde_json::Value>,
    builder: Arc<RwLock<ClientBuilder>>,
    disconnect_reason: Arc<RwLock<DisconnectReason>>,
    stop: Arc<watch::Sender<bool>>,
    runtime: Handle,
    completion: Arc<OnceLock<watch::Receiver<bool>>>,
}

type SocketSlot = RwLock<Option<InnerSocket>>;
type SocketLease = OwnedRwLockReadGuard<Option<InnerSocket>, InnerSocket>;
type AckTable = Arc<PendingAcks>;

#[derive(Default)]
struct PendingAcks {
    entries: RwLock<Vec<Ack>>,
    changed: Notify,
}

// The caller may drop its future even after the writer deposited a successful
// result in the oneshot. Keep revocation with the caller, not the writer.
struct CancelAckOnDrop<'a> {
    cancelled: Arc<AtomicBool>,
    changed: &'a Notify,
    armed: bool,
}

impl Drop for CancelAckOnDrop<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.cancelled.store(true, Ordering::Release);
            self.changed.notify_one();
        }
    }
}

/// A one-shot acknowledgement for an event sent by the server.
/// It may be moved to another task, but only works on its original connection.
pub struct AckResponder {
    socket: Weak<SocketSlot>,
    generation: Weak<()>,
    stop: Arc<watch::Sender<bool>>,
    runtime: Handle,
    namespace: String,
    id: i32,
}

impl AckResponder {
    /// Sends the response and consumes the handle. Dropping it declines the request.
    /// JSON arguments and a single binary argument follow the usual [`Payload`] conventions.
    pub async fn send<D: Into<Payload>>(self, data: D) -> Result<()> {
        let slot = self
            .socket
            .upgrade()
            .ok_or(Error::IllegalActionBeforeOpen())?;
        let lease = Client::lease(slot)?;
        if !self.generation.ptr_eq(&lease.generation()) {
            return Err(Error::IllegalActionBeforeOpen());
        }
        let packet = Packet::ack_response(data.into(), self.namespace, self.id);
        Client::send_owned(&self.runtime, lease, self.stop, packet, None).await
    }
}

impl Client {
    /// Creates a socket with a certain address to connect to as well as a
    /// namespace. If `None` is passed in as namespace, the default namespace
    /// `"/"` is taken.
    /// ```
    pub(crate) fn new(socket: InnerSocket, builder: ClientBuilder) -> Result<Self> {
        Ok(Client {
            socket: Arc::new(RwLock::new(Some(socket))),
            nsp: builder.namespace.to_owned(),
            outstanding_acks: Arc::new(PendingAcks::default()),
            next_ack_id: Arc::new(AtomicI32::new(0)),
            auth: builder.auth.clone(),
            builder: Arc::new(RwLock::new(builder)),
            disconnect_reason: Arc::new(RwLock::new(DisconnectReason::default())),
            stop: Arc::new(watch::channel(false).0),
            runtime: Handle::current(),
            completion: Arc::new(OnceLock::new()),
        })
    }

    /// Connects the client to a server. Afterwards the `emit_*` methods can be
    /// called to interact with the server.
    pub(crate) async fn connect(&self, confirmation_timeout: Option<Duration>) -> Result<()> {
        let socket = self.socket.read().await;
        self.open(
            socket.as_ref().ok_or(Error::IllegalActionBeforeOpen())?,
            confirmation_timeout,
        )
        .await
    }

    async fn open(
        &self,
        socket: &InnerSocket,
        confirmation_timeout: Option<Duration>,
    ) -> Result<()> {
        socket.connect().await?;
        let auth = self.auth.as_ref().map(|data| data.to_string());
        let packet = Packet::new(PacketId::Connect, self.nsp.clone(), auth, None, 0, None);
        timeout(rust_engineio::DEFAULT_CONNECT_TIMEOUT, socket.send(packet))
            .await
            .map_err(|_| rust_engineio::Error::OpenTimeout())??;
        if let Some(timeout) = confirmation_timeout {
            socket.confirm(timeout).await?;
        }
        Ok(())
    }

    pub(crate) async fn reconnect(&mut self) -> Result<()> {
        let mut builder = self.builder.write().await;

        if let Some(config) = builder.on_reconnect.as_mut() {
            let reconnect_settings = config().await;

            if let Some(address) = reconnect_settings.address {
                builder.address = address;
            }

            if let Some(auth) = reconnect_settings.auth {
                self.auth = Some(auth);
            }

            if reconnect_settings.headers.is_some() {
                builder.opening_headers = reconnect_settings.headers;
            }
        }

        let socket = builder.inner_create().await?;

        // Do not publish a candidate until it completes the configured handshake.
        self.open(&socket, builder.confirmation_timeout).await?;
        let mut client_socket = self.socket.write().await;
        if self.is_stopping() {
            return Err(Error::ReconnectFailed());
        }

        *self.disconnect_reason.write().await = DisconnectReason::default();
        *client_socket = Some(socket);
        Ok(())
    }

    /// 启动接收与重连任务；收尾只由监督任务执行。
    pub(crate) fn poll_stream(&self) {
        self.start_supervisor(true);
    }

    fn start_supervisor(&self, start_driver: bool) -> &watch::Receiver<bool> {
        self.completion.get_or_init(|| {
            let (complete, completion) = watch::channel(false);
            let client = self.clone();
            let driver = start_driver.then(|| {
                let mut driver = client.clone();
                let stop = driver.stop.clone();
                self.runtime
                    .spawn(DRIVER_STOP.scope(stop.clone(), async move {
                        tokio::select! {
                            biased;
                            _ = Self::wait_for_stop(&stop) => {},
                            _ = driver.run_driver() => {},
                        }
                    }))
            });
            self.runtime.spawn(async move {
                if let Some(driver) = driver {
                    tokio::select! {
                        result = driver => {
                            if let Err(err) = result {
                                error!("Socket.IO driver exited unexpectedly: {err}");
                            }
                        }
                        _ = client.expire_acks() => unreachable!("ACK expiry runs until the driver exits"),
                    }
                }
                client.stop.send_replace(true);
                client.finish().await;
                complete.send_replace(true);
            });
            completion
        })
    }

    async fn expire_acks(&self) {
        let table = &self.outstanding_acks;
        loop {
            let (expired, wait) = {
                let mut entries = table.entries.write().await;
                (
                    crate::ack::extract_expired(&mut entries),
                    crate::ack::next_expiry(&entries),
                )
            };
            drop(expired);
            match wait {
                Some(wait) => tokio::select! {
                    _ = sleep(wait) => {},
                    _ = table.changed.notified() => {},
                },
                None => table.changed.notified().await,
            }
        }
    }

    async fn run_driver(&mut self) {
        let builder = self.builder.read().await;
        let reconnect_delay_min = builder.reconnect_delay_min;
        let reconnect_delay_max = builder.reconnect_delay_max;
        let max_reconnect_attempts = builder.max_reconnect_attempts;
        let reconnect = builder.reconnect;
        let reconnect_on_disconnect = builder.reconnect_on_disconnect;
        drop(builder);

        self.drive(
            reconnect,
            reconnect_on_disconnect,
            max_reconnect_attempts,
            reconnect_delay_min,
            reconnect_delay_max,
        )
        .await;
    }

    async fn drive(
        &mut self,
        reconnect: bool,
        reconnect_on_disconnect: bool,
        max_reconnect_attempts: Option<u8>,
        reconnect_delay_min: u64,
        reconnect_delay_max: u64,
    ) {
        while !self.is_stopping() {
            let mut stream = self.as_stream().await;
            while !self.is_stopping() {
                match stream.next().await {
                    Some(Err(e)) => trace!("Network error occurred: {e}"),
                    Some(Ok(_)) => {}
                    None => break,
                }
            }
            drop(stream);
            if self.is_stopping() {
                return;
            }

            // Retire the old transport and its ACKs before callbacks or reconnect.
            self.take_socket().await;
            let reason = *self.disconnect_reason.read().await;
            let should_reconnect = match reason {
                DisconnectReason::Unknown => {
                    if let Err(err) = self
                        .callback(&Event::Close, CloseReason::TransportClose.as_str())
                        .await
                    {
                        error!("Error while notifying client of transport close: {err}");
                    }
                    reconnect
                }
                DisconnectReason::Server => reconnect_on_disconnect,
                DisconnectReason::Terminal => false,
            };
            if !should_reconnect {
                return;
            }

            let mut backoff = ExponentialBackoffBuilder::new()
                .with_initial_interval(Duration::from_millis(reconnect_delay_min))
                .with_max_interval(Duration::from_millis(reconnect_delay_max))
                .build();
            let mut attempts = 0u32;
            loop {
                if self.is_stopping()
                    || max_reconnect_attempts.is_some_and(|max| attempts >= u32::from(max))
                {
                    return;
                }
                attempts = attempts.saturating_add(1);
                match self.reconnect().await {
                    Ok(()) => {
                        trace!("Reconnected after {attempts} attempts");
                        break;
                    }
                    Err(err @ Error::NamespaceRejected(_)) => {
                        let _ = self.callback(&Event::Error, err.to_string()).await;
                        return;
                    }
                    Err(err) => trace!("Failed to reconnect: {err:?}"),
                }
                let Some(delay) = backoff.next_backoff() else {
                    return;
                };
                trace!("Waiting for {}ms before reconnecting", delay.as_millis());
                sleep(delay).await;
            }
        }
    }

    fn is_stopping(&self) -> bool {
        *self.stop.borrow()
    }

    async fn wait_for_stop(stop: &watch::Sender<bool>) {
        let mut stop = stop.subscribe();
        let _ = stop.wait_for(|stop| *stop).await;
    }

    async fn take_socket(&self) -> Option<InnerSocket> {
        // Lock order: socket -> ACKs. No concurrent emit can register an ACK on a retired socket.
        let mut socket = self.socket.write().await;
        let entries = std::mem::take(&mut *self.outstanding_acks.entries.write().await);
        let retired = socket.take();
        drop(socket);
        drop(entries);
        retired
    }

    async fn finish(&self) {
        let socket = self.take_socket().await;
        {
            let mut builder = self.builder.write().await;
            builder.on.clear();
            builder.on_any = None;
            builder.on_reconnect = None;
        }
        // The local driver, callbacks and ACKs have stopped. Bound both close writes together.
        if let Some(socket) = socket {
            let _ = timeout(CLOSE_TIMEOUT, async {
                let packet =
                    Packet::new(PacketId::Disconnect, self.nsp.clone(), None, None, 0, None);
                let _ = socket.send(packet).await;
                let _ = socket.disconnect().await;
            })
            .await;
        }
    }

    /// Sends a message to the server using the underlying `engine.io` protocol.
    /// This message takes an event, which could either be one of the common
    /// events like "message" or "error" or a custom event like "foo". But be
    /// careful, the data string needs to be valid JSON. It's recommended to use
    /// a library like `serde_json` to serialize the data properly.
    ///
    /// # Example
    /// ```
    /// use rust_socketio::{asynchronous::{ClientBuilder, Client}, Payload};
    /// use serde_json::json;
    /// use futures_util::FutureExt;
    ///
    /// #[tokio::main]
    /// async fn main() {
    ///     let mut socket = ClientBuilder::new("http://localhost:4200/")
    ///         .on("test", |payload: Payload, socket: Client| {
    ///             async move {
    ///                 println!("Received: {:#?}", payload);
    ///                 socket.emit("test", json!({"hello": true})).await.expect("Server unreachable");
    ///             }.boxed()
    ///         })
    ///         .connect()
    ///         .await
    ///         .expect("connection failed");
    ///
    ///     let json_payload = json!({"token": 123});
    ///
    ///     let result = socket.emit("foo", json_payload).await;
    ///
    ///     assert!(result.is_ok());
    /// }
    /// ```
    #[inline]
    pub async fn emit<E, D>(&self, event: E, data: D) -> Result<()>
    where
        E: Into<Event>,
        D: Into<Payload>,
    {
        let packet = Packet::new_from_payload(data.into(), event.into(), &self.nsp, None)?;
        self.send_request(packet, None).await
    }

    /// 停止客户端，并在有限时间内尽力通知服务端。
    ///
    /// 从客户端回调外调用时，等待接收与重连任务退出并清除待确认的 ACK。
    /// 从同一客户端的回调内调用时只请求停止，不等待当前任务。
    /// 停止时，尚未完成的回调 future 可能被取消。
    /// # Example
    /// ```rust
    /// use rust_socketio::{asynchronous::{ClientBuilder, Client}, Payload};
    /// use serde_json::json;
    /// use futures_util::{FutureExt, future::BoxFuture};
    ///
    /// #[tokio::main]
    /// async fn main() {
    ///     // apparently the syntax for functions is a bit verbose as rust currently doesn't
    ///     // support an `AsyncFnMut` type that conform with async functions
    ///     fn handle_test(payload: Payload, socket: Client) -> BoxFuture<'static, ()> {
    ///         async move {
    ///             println!("Received: {:#?}", payload);
    ///             socket.emit("test", json!({"hello": true})).await.expect("Server unreachable");
    ///         }.boxed()
    ///     }
    ///
    ///     let mut socket = ClientBuilder::new("http://localhost:4200/")
    ///         .on("test", handle_test)
    ///         .connect()
    ///         .await
    ///         .expect("connection failed");
    ///
    ///     let json_payload = json!({"token": 123});
    ///
    ///     socket.emit("foo", json_payload).await;
    ///
    ///     // disconnect from the server
    ///     socket.disconnect().await;
    /// }
    /// ```
    pub async fn disconnect(&self) -> Result<()> {
        self.stop.send_replace(true);
        if DRIVER_STOP
            .try_with(|stop| Arc::ptr_eq(stop, &self.stop))
            .unwrap_or(false)
        {
            return Ok(());
        }

        // connect_manual 没有驱动；它仍与普通连接共用一个收尾任务。
        let mut completion = self.start_supervisor(false).clone();
        completion
            .wait_for(|complete| *complete)
            .await
            .map_err(|_| Error::StoppedEngineIoSocket)?;
        Ok(())
    }

    /// Sends a message to the server but `alloc`s an `ack` to check whether the
    /// server responded in a given time span. This message takes an event, which
    /// could either be one of the common events like "message" or "error" or a
    /// custom event like "foo", as well as a data parameter. But be careful,
    /// in case you send a plain `String`, it is sent as JSON when it parses as JSON.
    /// It's even recommended to use a library like serde_json to serialize the data properly.
    /// The callback receives the server’s [`Payload`] if the acknowledgement is handled before
    /// the timeout. The callback is dropped without being run on timeout or disconnect.
    /// Dropping the send future before it returns its result also cancels any pending callback.
    /// A binary packet whose first frame was already committed can still finish sending.
    ///
    /// Please note that the requirements on the provided callbacks are similar to the ones
    /// for [`crate::asynchronous::ClientBuilder::on`].
    /// # Example
    /// ```
    /// use rust_socketio::{asynchronous::{ClientBuilder, Client}, Payload};
    /// use serde_json::json;
    /// use std::time::Duration;
    /// use std::thread::sleep;
    /// use futures_util::FutureExt;
    ///
    /// #[tokio::main]
    /// async fn main() {
    ///     let mut socket = ClientBuilder::new("http://localhost:4200/")
    ///         .on("foo", |payload: Payload, _| async move { println!("Received: {:#?}", payload) }.boxed())
    ///         .connect()
    ///         .await
    ///         .expect("connection failed");
    ///
    ///     let ack_callback = |message: Payload, socket: Client| {
    ///         async move {
    ///             match message {
    ///                 Payload::Text(values) => println!("{:#?}", values),
    ///                 Payload::Binary(bytes) => println!("Received bytes: {:#?}", bytes),
    ///             }
    ///         }.boxed()
    ///     };
    ///
    ///
    ///     let payload = json!({"token": 123});
    ///     socket.emit_with_ack("foo", payload, Duration::from_secs(2), ack_callback).await.unwrap();
    ///
    ///     sleep(Duration::from_secs(2));
    /// }
    /// ```
    #[inline]
    pub async fn emit_with_ack<F, E, D>(
        &self,
        event: E,
        data: D,
        timeout: Duration,
        callback: F,
    ) -> Result<()>
    where
        F: for<'a> std::ops::FnMut(Payload, Client) -> BoxFuture<'static, ()>
            + 'static
            + Send
            + Sync,
        E: Into<Event>,
        D: Into<Payload>,
    {
        let id = crate::ack::next_ack_id(&self.next_ack_id);
        let socket_packet =
            Packet::new_from_payload(data.into(), event.into(), &self.nsp, Some(id))?;
        self.send_with_ack(socket_packet, id, timeout, callback)
            .await
    }

    /// Sends an event with exactly one top-level binary attachment and requests an ACK.
    ///
    /// The server receives `before`, the attachment, then `after` as successive arguments.
    /// For example, `uploadFile(file_hash, offset, bytes, chunk_hash, callback)` has two
    /// JSON arguments in `before` and one in `after`. JSON arguments must not contain
    /// reserved Socket.IO attachment placeholders. The caller chooses the chunk size
    /// according to the application protocol; this method does not split or retry it.
    ///
    /// The frame write, callback, timeout and cancellation semantics are the same as
    /// [`Self::emit_with_ack`]. An absent ACK does not establish whether the event ran.
    pub async fn emit_with_binary_attachment_and_ack<F, E>(
        &self,
        event: E,
        before: Vec<Value>,
        attachment: impl Into<Bytes>,
        after: Vec<Value>,
        timeout: Duration,
        callback: F,
    ) -> Result<()>
    where
        F: FnMut(Payload, Client) -> BoxFuture<'static, ()> + 'static + Send + Sync,
        E: Into<Event>,
    {
        let id = crate::ack::next_ack_id(&self.next_ack_id);
        let socket_packet = Packet::binary_event_with_args(
            event.into(),
            &self.nsp,
            Some(id),
            before,
            attachment.into(),
            after,
        )?;
        self.send_with_ack(socket_packet, id, timeout, callback)
            .await
    }

    async fn send_with_ack<F>(
        &self,
        socket_packet: Packet,
        id: i32,
        timeout: Duration,
        callback: F,
    ) -> Result<()>
    where
        F: FnMut(Payload, Client) -> BoxFuture<'static, ()> + 'static + Send + Sync,
    {
        let mut guard = CancelAckOnDrop {
            cancelled: Arc::default(),
            changed: &self.outstanding_acks.changed,
            armed: true,
        };
        let ack = Ack {
            cancelled: guard.cancelled.clone(),
            id,
            time_started: Instant::now(),
            timeout,
            callback: Callback::<DynAsyncCallback>::new(callback),
        };

        self.send_request(socket_packet, Some(ack)).await?;
        guard.armed = false;
        Ok(())
    }

    async fn send_request(&self, packet: Packet, ack: Option<Ack>) -> Result<()> {
        let lease = Self::lease(self.socket.clone())?;
        let pending = ack.map(|ack| (self.outstanding_acks.clone(), ack));
        Self::send_owned(&self.runtime, lease, self.stop.clone(), packet, pending).await
    }

    fn lease(socket: Arc<SocketSlot>) -> Result<SocketLease> {
        let lease = socket
            .try_read_owned()
            .map_err(|_| Error::IllegalActionBeforeOpen())?;
        OwnedRwLockReadGuard::try_map(lease, Option::as_ref)
            .map_err(|_| Error::IllegalActionBeforeOpen())
    }

    async fn send_owned(
        runtime: &Handle,
        lease: SocketLease,
        stop: Arc<watch::Sender<bool>>,
        packet: Packet,
        pending: Option<(AckTable, Ack)>,
    ) -> Result<()> {
        if *stop.borrow() {
            return Err(Error::IllegalActionBeforeOpen());
        }
        let (reply, result) = oneshot::channel();
        // 生命周期租约归连接运行时，不依赖调用方继续轮询。
        runtime.spawn(async move {
            let (registry, mut entry) = match pending {
                Some((registry, entry)) => (Some(registry), Some(entry)),
                None => (None, None),
            };
            let id = entry.as_ref().map(|ack| ack.id);
            let sent = tokio::select! {
                biased;
                _ = Self::wait_for_stop(&stop) => Err(Error::IllegalActionBeforeOpen()),
                sent = async {
                    if reply.is_closed() {
                        return Err(Error::IllegalActionBeforeOpen());
                    }
                    if let (Some(acks), Some(ack)) = (&registry, entry.take()) {
                        acks.entries.write().await.push(ack);
                        acks.changed.notify_one();
                    }
                    // 首帧提交前检查取消，已经提交的发送仍需完整写完附件。
                    lease.send_if(packet, || !reply.is_closed() && !*stop.borrow()).await
                } => sent,
            };
            if sent.is_err() {
                if let (Some(acks), Some(id)) = (registry, id) {
                    let removed = crate::ack::take(&mut *acks.entries.write().await, id);
                    acks.changed.notify_one();
                    drop(removed);
                }
            }
            let _ = reply.send(sent);
            drop(lease);
        });
        result.await.unwrap_or(Err(Error::StoppedEngineIoSocket))
    }

    async fn callback<P: Into<Payload>>(&self, event: &Event, payload: P) -> Result<()> {
        self.event_callback(event, payload.into(), None).await
    }

    async fn event_callback(
        &self,
        event: &Event,
        payload: Payload,
        ack: Option<AckResponder>,
    ) -> Result<()> {
        let mut builder = self.builder.write().await;
        if self.is_stopping() {
            return Ok(());
        }
        if let Some(callback) = builder.on.get_mut(event) {
            callback(payload.clone(), self.clone(), ack).await;
        }

        // A named callback may have stopped the driver.
        if self.is_stopping() {
            return Ok(());
        }
        match event {
            Event::Message | Event::Custom(_) => {
                if let Some(callback) = builder.on_any.as_mut() {
                    callback(event.clone(), payload, self.clone()).await;
                }
            }
            _ => (),
        }

        Ok(())
    }

    /// Handles the incoming acks and classifies what callbacks to call and how.
    #[inline]
    async fn handle_ack(&self, socket_packet: &Packet) -> Result<()> {
        let Some(id) = socket_packet.id else {
            return Ok(());
        };
        let ack = crate::ack::take(&mut *self.outstanding_acks.entries.write().await, id);
        self.outstanding_acks.changed.notify_one();
        let Some(mut ack) = ack.filter(|ack| !crate::ack::AckEntry::is_expired(ack)) else {
            return Ok(());
        };

        let payload = match socket_packet.packet_type {
            PacketId::BinaryAck => Some(socket_packet.binary_payload()?),
            _ => socket_packet.data.clone().map(Payload::from),
        };
        // Binary reconstruction can be expensive: recheck cancellation before delivery.
        if let Some(payload) = payload {
            if !self.is_stopping() && !ack.cancelled.load(Ordering::Acquire) {
                ack.callback.deref_mut()(payload, self.clone()).await;
            }
        }
        Ok(())
    }

    /// Handles a binary event.
    #[inline]
    async fn handle_binary_event(&self, packet: &Packet, socket: &InnerSocket) -> Result<()> {
        let (event, payload) = packet.binary_event()?;
        self.event_callback(&event, payload, self.responder(socket, packet.id))
            .await
    }

    fn responder(&self, socket: &InnerSocket, id: Option<i32>) -> Option<AckResponder> {
        Some(AckResponder {
            id: id?,
            socket: Arc::downgrade(&self.socket),
            generation: socket.generation(),
            stop: self.stop.clone(),
            runtime: self.runtime.clone(),
            namespace: self.nsp.clone(),
        })
    }

    /// A method that parses a packet and eventually calls the corresponding
    /// callback with the supplied data.
    async fn handle_event(&self, packet: &Packet, socket: &InnerSocket) -> Result<()> {
        if let Some((event, payload)) = crate::event::parse_event(packet.data.as_deref())? {
            self.event_callback(&event, payload, self.responder(socket, packet.id))
                .await?;
        }

        Ok(())
    }

    /// Handles the incoming messages and classifies what callbacks to call and how.
    /// This method is later registered as the callback for the `on_data` event of the
    /// engineio client.
    #[inline]
    async fn handle_socketio_packet(&self, packet: &Packet, socket: &InnerSocket) -> Result<()> {
        if packet.nsp == self.nsp {
            match packet.packet_type {
                PacketId::Ack | PacketId::BinaryAck => {
                    if let Err(err) = self.handle_ack(packet).await {
                        self.callback(&Event::Error, err.to_string()).await?;
                    }
                }
                PacketId::BinaryEvent => {
                    if let Err(err) = self.handle_binary_event(packet, socket).await {
                        self.callback(&Event::Error, err.to_string()).await?;
                    }
                }
                PacketId::Connect => {
                    *(self.disconnect_reason.write().await) = DisconnectReason::default();
                    self.callback(&Event::Connect, "").await?;
                }
                PacketId::Disconnect => {
                    *(self.disconnect_reason.write().await) = DisconnectReason::Server;
                    self.callback(&Event::Close, CloseReason::IOServerDisconnect.as_str())
                        .await?;
                    // 命名空间已经被服务端断开：结束当前消费轮次，
                    // 否则底层还在心跳时 `reconnect_on_disconnect` 永远没机会执行。
                    if !self.is_stopping() {
                        if let Some(socket) = self.socket.read().await.as_ref() {
                            let _ = socket.disconnect().await;
                        }
                    }
                }
                PacketId::ConnectError => {
                    *self.disconnect_reason.write().await = DisconnectReason::Terminal;
                    let entries = std::mem::take(&mut *self.outstanding_acks.entries.write().await);
                    drop(entries);
                    self.callback(&Event::Error, packet.namespace_rejection().to_string())
                        .await?;
                    if let Some(socket) = self.socket.read().await.as_ref() {
                        let _ = socket.disconnect().await;
                    }
                }
                PacketId::Event => {
                    if let Err(err) = self.handle_event(packet, socket).await {
                        self.callback(&Event::Error, err.to_string()).await?;
                    }
                }
            }
        }
        Ok(())
    }

    /// Returns the packet stream for the client.
    pub(crate) async fn as_stream<'a>(
        &'a self,
    ) -> Pin<Box<dyn Stream<Item = Result<Packet>> + Send + 'a>> {
        let Some(socket_clone) = self.socket.read().await.clone() else {
            return stream::empty().boxed();
        };

        stream::unfold(socket_clone, |mut socket| async {
            // wait for the next payload
            let packet: Option<std::result::Result<Packet, Error>> = socket.next().await;
            match packet {
                // end the stream if the underlying one is closed
                None => None,
                Some(Err(err)) => {
                    if !err.is_transport_failure() {
                        *self.disconnect_reason.write().await = DisconnectReason::Terminal;
                    }
                    match self.callback(&Event::Error, err.to_string()).await {
                        Err(callback_err) => Some((Err(callback_err), socket)),
                        Ok(_) => Some((Err(err), socket)),
                    }
                }
                Some(Ok(packet)) => match self.handle_socketio_packet(&packet, &socket).await {
                    Err(callback_err) => Some((Err(callback_err), socket)),
                    Ok(_) => Some((Ok(packet), socket)),
                },
            }
        })
        .boxed()
    }
}

#[cfg(test)]
mod test {

    use std::{
        sync::{
            Arc,
            atomic::{AtomicI32, AtomicUsize, Ordering},
        },
        time::Duration,
    };

    use bytes::Bytes;
    use futures_util::{FutureExt, StreamExt};
    use serde_json::json;
    use serial_test::serial;
    use tokio::{
        sync::{Mutex, mpsc},
        time::{sleep, timeout},
    };

    use crate::{
        CloseReason, Event, Payload, TransportType,
        asynchronous::{
            ReconnectSettings,
            client::{
                ack::Ack,
                builder::ClientBuilder,
                callback::{Callback, DynAsyncCallback},
                client::Client,
            },
        },
        error::Result,
        packet::{Packet, PacketId},
    };

    use rust_engineio::test::tls_connector;

    use crate::ack::AckEntry;

    fn test_ack(id: i32, timeout: Duration, elapsed: Duration) -> Ack {
        Ack {
            cancelled: Arc::default(),
            id,
            timeout,
            time_started: tokio::time::Instant::now() - elapsed,
            callback: Callback::<DynAsyncCallback>::new(|_, _| async {}.boxed()),
        }
    }

    #[tokio::test]
    async fn modern_js_websocket_upgrade_auth_ack_and_attachment_limit() -> Result<()> {
        let wait = Duration::from_secs(4);
        let url = crate::test::socket_io_server();
        let rejected = ClientBuilder::new(url.clone())
            .namespace("/compat")
            .transport_type(TransportType::Websocket)
            .connect_confirmed(wait)
            .await;
        assert!(
            matches!(rejected, Err(crate::Error::NamespaceRejected(reason)) if reason.contains("compat denied"))
        );

        let (report, mut reports) = mpsc::unbounded_channel();
        let server_ack = report.clone();
        let attachments = report.clone();
        let error = report.clone();
        let client = ClientBuilder::new(url)
            .namespace("/compat")
            .auth(json!({"mode":"compat"}))
            .transport_type(TransportType::WebsocketUpgrade)
            .on_with_ack("serverRequest", |args, _, responder| {
                async move {
                    assert!(matches!(args, Payload::Text(args) if args.len() == 3));
                    responder
                        .unwrap()
                        .send(vec![json!("yes"), json!({"value":3})])
                        .await
                        .unwrap();
                }
                .boxed()
            })
            .on("serverAckResult", move |result, _| {
                server_ack.send(result).unwrap();
                async {}.boxed()
            })
            .on("attachments", move |args, _| {
                attachments.send(args).unwrap();
                async {}.boxed()
            })
            .on(Event::Error, move |message, _| {
                error.send(message).unwrap();
                async {}.boxed()
            })
            .connect_confirmed(wait)
            .await?;
        client.emit_with_ack("exercise", json!("immediate"), wait, move |args, _| {
            assert!(matches!(args, Payload::Text(args) if args.len() == 3 && args[0] == json!("immediate")));
            report.send(Payload::from("mixedAck")).unwrap();
            async {}.boxed()
        }).await?;
        for expected in ["mixedAck", "json"] {
            assert_eq!(
                timeout(wait, reports.recv()).await.unwrap().unwrap(),
                Payload::from(expected)
            );
        }
        let (capture, released) = tokio::sync::oneshot::channel::<()>();
        client
            .emit_with_ack(
                "noAck",
                json!(null),
                Duration::from_millis(100),
                move |_, _| {
                    let _keep_capture = &capture;
                    async { panic!("fixture does not acknowledge this event") }.boxed()
                },
            )
            .await?;
        assert!(timeout(wait, released).await.unwrap().is_err());

        client.emit("requestAttachments", json!(10)).await?;
        let ten = timeout(wait, reports.recv()).await.unwrap().unwrap();
        assert!(matches!(ten, Payload::Text(values) if values.len() == 10));
        client.emit("requestAttachments", json!(11)).await?;
        let too_many = timeout(wait, reports.recv()).await.unwrap().unwrap();
        assert!(
            matches!(too_many, Payload::Text(values) if values[0].as_str().unwrap().contains("11 binary attachments"))
        );
        // A protocol limit is not a transient transport failure. Even with default
        // retries, all handlers must be released rather than opening another socket.
        assert_eq!(timeout(wait, reports.recv()).await.unwrap(), None);
        client.disconnect().await?;
        Ok(())
    }

    #[tokio::test]
    async fn ack_ids_are_unique_across_concurrent_allocations() {
        const ACK_COUNT: usize = 2_048;
        let next_ack_id = Arc::new(AtomicI32::new(0));
        let mut tasks = Vec::with_capacity(ACK_COUNT);
        for _ in 0..ACK_COUNT {
            let next_ack_id = next_ack_id.clone();
            tasks.push(tokio::spawn(async move {
                crate::ack::next_ack_id(&next_ack_id)
            }));
        }

        let mut ids = std::collections::HashSet::with_capacity(ACK_COUNT);
        for task in tasks {
            assert!(ids.insert(task.await.unwrap()));
        }
        assert_eq!(ids.len(), ACK_COUNT);
    }

    #[test]
    fn taking_ack_removes_only_the_first_matching_entry() {
        let mut outstanding_acks = vec![
            test_ack(1, Duration::from_secs(1), Duration::ZERO),
            test_ack(2, Duration::from_secs(1), Duration::ZERO),
            test_ack(2, Duration::from_secs(1), Duration::ZERO),
            test_ack(3, Duration::from_secs(1), Duration::ZERO),
        ];

        assert_eq!(crate::ack::take(&mut outstanding_acks, 2).unwrap().id, 2);
        assert_eq!(
            outstanding_acks
                .iter()
                .map(|ack| ack.id)
                .collect::<Vec<_>>(),
            vec![1, 2, 3]
        );
    }

    #[test]
    fn timed_out_ack_is_not_dispatched() {
        let ack = test_ack(1, Duration::from_millis(10), Duration::from_millis(20));
        assert!(ack.is_expired());
    }

    #[tokio::test]
    async fn socket_io_integration() -> Result<()> {
        let url = crate::test::socket_io_server();

        let socket = ClientBuilder::new(url)
            .on("test", |msg, _| {
                async {
                    match msg {
                        Payload::Text(values) => println!("Received json: {:#?}", values),
                        Payload::Binary(bin) => println!("Received binary data: {:#?}", bin),
                    }
                }
                .boxed()
            })
            .connect()
            .await?;

        let payload = json!({"token": 123_i32});
        let result = socket.emit("test", Payload::from(payload.clone())).await;

        assert!(result.is_ok());

        let ack = socket
            .emit_with_ack(
                "test",
                Payload::from(payload),
                Duration::from_secs(1),
                |message: Payload, socket: Client| {
                    async move {
                        let result = socket
                            .emit("test", Payload::from(json!({"got ack": true})))
                            .await;
                        assert!(result.is_ok());

                        println!("Yehaa! My ack got acked?");
                        if let Payload::Text(json) = message {
                            println!("Received json Ack");
                            println!("Ack data: {:#?}", json);
                        }
                    }
                    .boxed()
                },
            )
            .await;
        assert!(ack.is_ok());

        sleep(Duration::from_secs(2)).await;

        assert!(socket.disconnect().await.is_ok());

        Ok(())
    }

    #[tokio::test]
    async fn socket_io_async_callback() -> Result<()> {
        // Test whether asynchronous callbacks are fully executed.
        let url = crate::test::socket_io_server();

        // This synchronization mechanism is used to let the test know that the end of the
        // async callback was reached.
        let notify = Arc::new(tokio::sync::Notify::new());
        let notify_clone = notify.clone();

        let socket = ClientBuilder::new(url)
            .on("test", move |_, _| {
                let cl = notify_clone.clone();
                async move {
                    sleep(Duration::from_secs(1)).await;
                    // The async callback should be awaited and not aborted.
                    // Thus, the notification should be called.
                    cl.notify_one();
                }
                .boxed()
            })
            .connect()
            .await?;

        let payload = json!({"token": 123_i32});
        let result = socket.emit("test", Payload::from(payload)).await;

        assert!(result.is_ok());
        // If the timeout did not trigger, the async callback was fully executed.
        let timeout = timeout(Duration::from_secs(5), notify.notified()).await;
        assert!(timeout.is_ok());

        Ok(())
    }

    #[tokio::test]
    async fn socket_io_builder_integration() -> Result<()> {
        let url = crate::test::socket_io_server();

        // test socket build logic
        let socket_builder = ClientBuilder::new(url);

        let socket = socket_builder
            .namespace("/admin")
            .tls_config(tls_connector()?)
            .opening_header("accept-encoding", "application/json")
            .on("test", |str, _| {
                async move { println!("Received: {:#?}", str) }.boxed()
            })
            .on("message", |payload, _| {
                async move { println!("{:#?}", payload) }.boxed()
            })
            .connect()
            .await?;

        assert!(socket.emit("message", json!("Hello World")).await.is_ok());

        assert!(
            socket
                .emit("binary", Bytes::from_static(&[46, 88]))
                .await
                .is_ok()
        );

        assert!(
            socket
                .emit_with_ack(
                    "binary",
                    json!("pls ack"),
                    Duration::from_secs(1),
                    |payload, _| async move {
                        println!("Yehaa the ack got acked");
                        println!("With data: {:#?}", payload);
                    }
                    .boxed()
                )
                .await
                .is_ok()
        );

        sleep(Duration::from_secs(2)).await;

        Ok(())
    }

    #[tokio::test]
    #[serial(reconnect)]
    async fn socket_io_reconnect_integration() -> Result<()> {
        static CONNECT_NUM: AtomicUsize = AtomicUsize::new(0);
        static MESSAGE_NUM: AtomicUsize = AtomicUsize::new(0);
        static ON_RECONNECT_CALLED: AtomicUsize = AtomicUsize::new(0);
        let latest_message = Arc::new(Mutex::new(String::new()));
        let handler_latest_message = latest_message.clone();

        let url = crate::test::socket_io_restart_server();

        let socket = ClientBuilder::new(url.clone())
            .reconnect(true)
            .max_reconnect_attempts(100)
            .reconnect_delay(100, 100)
            .on_reconnect(move || {
                let url = url.clone();
                async move {
                    let attempt = ON_RECONNECT_CALLED.fetch_add(1, Ordering::AcqRel);
                    let mut settings = ReconnectSettings::new();
                    // 让首次失败可复现，不依赖服务端重启和网络错误的时序。
                    if attempt == 0 {
                        settings.address("not a URL");
                        return settings;
                    }
                    settings.address(url.to_string());
                    settings.opening_header("MESSAGE_BACK", "updated");
                    settings
                }
                .boxed()
            })
            .on("open", |_, socket| {
                async move {
                    CONNECT_NUM.fetch_add(1, Ordering::Release);
                    let r = socket.emit_with_ack(
                        "message",
                        json!(""),
                        Duration::from_millis(100),
                        |_, _| async move {}.boxed(),
                    );
                    assert!(r.await.is_ok(), "should emit message success");
                }
                .boxed()
            })
            .on("message", move |payload, _socket| {
                let latest_message = handler_latest_message.clone();
                async move {
                    // test the iterator implementation and make sure there is a constant
                    // stream of packets, even when reconnecting
                    MESSAGE_NUM.fetch_add(1, Ordering::Release);

                    let msg = match payload {
                        Payload::Text(msg) => msg
                            .into_iter()
                            .next()
                            .expect("there should be one text payload"),
                        _ => panic!(),
                    };

                    let msg = serde_json::from_value(msg).expect("payload should be json string");

                    *latest_message.lock().await = msg;
                }
                .boxed()
            })
            .connect()
            .await;

        assert!(socket.is_ok(), "should connect success");
        let socket = socket.unwrap();

        // waiting for server to emit message
        sleep(Duration::from_millis(500)).await;

        assert_eq!(load(&CONNECT_NUM), 1, "should connect once");
        assert_eq!(load(&MESSAGE_NUM), 1, "should receive one");
        assert_eq!(
            *latest_message.lock().await,
            "test",
            "should receive test message"
        );

        let r = socket.emit("restart_server", json!("")).await;
        assert!(r.is_ok(), "should emit restart success");

        // waiting for server to restart
        for _ in 0..10 {
            sleep(Duration::from_millis(400)).await;
            if load(&CONNECT_NUM) == 2 && load(&MESSAGE_NUM) == 2 {
                break;
            }
        }

        assert_eq!(load(&CONNECT_NUM), 2, "should connect twice");
        assert_eq!(load(&MESSAGE_NUM), 2, "should receive two messages");
        assert!(
            load(&ON_RECONNECT_CALLED) > 1,
            "should retry after the first reconnect attempt fails"
        );
        assert_eq!(
            *latest_message.lock().await,
            "updated",
            "should receive updated message"
        );

        socket.disconnect().await?;
        Ok(())
    }

    #[tokio::test]
    async fn socket_io_builder_integration_iterator() -> Result<()> {
        let url = crate::test::socket_io_server();

        // test socket build logic
        let socket_builder = ClientBuilder::new(url);

        let socket = socket_builder
            .namespace("/admin")
            .tls_config(tls_connector()?)
            .opening_header("accept-encoding", "application/json")
            .on("test", |str, _| {
                async move { println!("Received: {:#?}", str) }.boxed()
            })
            .on("message", |payload, _| {
                async move { println!("{:#?}", payload) }.boxed()
            })
            .connect_manual()
            .await?;

        test_socketio_socket(socket, "/admin".to_owned()).await
    }

    #[tokio::test]
    async fn socket_io_on_any_integration() -> Result<()> {
        let url = crate::test::socket_io_server();

        let (tx, mut rx) = mpsc::channel(2);

        let mut _socket = ClientBuilder::new(url)
            .namespace("/")
            .auth(json!({ "password": "123" }))
            .on_any(move |event, payload, _| {
                let clone_tx = tx.clone();
                async move {
                    if let Payload::Text(values) = payload {
                        println!("{event}: {values:#?}");
                    }
                    clone_tx.send(String::from(event)).await.unwrap();
                }
                .boxed()
            })
            .connect()
            .await?;

        let event = rx.recv().await.unwrap();
        assert_eq!(event, "message");

        let event = rx.recv().await.unwrap();
        assert_eq!(event, "test");

        Ok(())
    }

    #[tokio::test]
    async fn socket_io_auth_builder_integration() -> Result<()> {
        let url = crate::test::socket_io_auth_server();
        let nsp = String::from("/admin");
        let socket = ClientBuilder::new(url)
            .namespace(nsp.clone())
            .auth(json!({ "password": "123" }))
            .connect_manual()
            .await?;

        // open packet
        let mut socket_stream = socket.as_stream().await;
        let _ = socket_stream.next().await.unwrap()?;

        let packet = socket_stream.next().await.unwrap()?;
        assert_eq!(
            packet,
            Packet::new(
                PacketId::Event,
                nsp,
                Some("[\"auth\",\"success\"]".to_owned()),
                None,
                0,
                None
            )
        );

        Ok(())
    }

    #[tokio::test]
    async fn socket_io_transport_close() -> Result<()> {
        let url = crate::test::socket_io_server();

        let (tx, mut rx) = mpsc::channel(1);

        let notify = Arc::new(tokio::sync::Notify::new());
        let notify_clone = notify.clone();

        let socket = ClientBuilder::new(url)
            .on(Event::Connect, move |_, _| {
                let cl = notify_clone.clone();
                async move {
                    cl.notify_one();
                }
                .boxed()
            })
            .on(Event::Close, move |payload, _| {
                let clone_tx = tx.clone();
                async move { clone_tx.send(payload).await.unwrap() }.boxed()
            })
            .connect()
            .await?;

        // Wait until socket is connected
        let connect_timeout = timeout(Duration::from_secs(1), notify.notified()).await;
        assert!(connect_timeout.is_ok());

        // Instruct server to close transport
        let result = socket.emit("close_transport", Payload::from("")).await;
        assert!(result.is_ok());

        // Wait for Event::Close
        let rx_timeout = timeout(Duration::from_secs(1), rx.recv()).await;
        assert!(rx_timeout.is_ok());

        assert_eq!(
            rx_timeout.unwrap(),
            Some(Payload::from(CloseReason::TransportClose.as_str()))
        );

        Ok(())
    }

    #[tokio::test]
    async fn socketio_polling_integration() -> Result<()> {
        let url = crate::test::socket_io_server();
        let socket = ClientBuilder::new(url.clone())
            .transport_type(TransportType::Polling)
            .connect_manual()
            .await?;
        test_socketio_socket(socket, "/".to_owned()).await
    }

    #[tokio::test]
    async fn socket_io_websocket_integration() -> Result<()> {
        let url = crate::test::socket_io_server();
        let socket = ClientBuilder::new(url.clone())
            .transport_type(TransportType::Websocket)
            .connect_manual()
            .await?;
        test_socketio_socket(socket, "/".to_owned()).await
    }

    #[tokio::test]
    async fn socket_io_websocket_upgrade_integration() -> Result<()> {
        let url = crate::test::socket_io_server();
        let socket = ClientBuilder::new(url)
            .transport_type(TransportType::WebsocketUpgrade)
            .connect_manual()
            .await?;
        test_socketio_socket(socket, "/".to_owned()).await
    }

    #[tokio::test]
    async fn socket_io_any_integration() -> Result<()> {
        let url = crate::test::socket_io_server();
        let socket = ClientBuilder::new(url)
            .transport_type(TransportType::Any)
            .connect_manual()
            .await?;
        test_socketio_socket(socket, "/".to_owned()).await
    }

    async fn test_socketio_socket(socket: Client, nsp: String) -> Result<()> {
        // open packet
        let mut socket_stream = socket.as_stream().await;
        let _: Option<Packet> = Some(socket_stream.next().await.unwrap()?);

        let packet: Option<Packet> = Some(socket_stream.next().await.unwrap()?);

        assert!(packet.is_some());

        let packet = packet.unwrap();

        assert_eq!(
            packet,
            Packet::new(
                PacketId::Event,
                nsp.clone(),
                Some("[\"message\",\"Hello from the message event!\"]".to_owned()),
                None,
                0,
                None,
            )
        );

        let packet: Option<Packet> = Some(socket_stream.next().await.unwrap()?);

        assert!(packet.is_some());

        let packet = packet.unwrap();

        assert_eq!(
            packet,
            Packet::new(
                PacketId::Event,
                nsp.clone(),
                Some("[\"test\",\"Hello from the test event!\"]".to_owned()),
                None,
                0,
                None
            )
        );
        let packet: Option<Packet> = Some(socket_stream.next().await.unwrap()?);

        assert!(packet.is_some());

        let packet = packet.unwrap();
        assert_eq!(
            packet,
            Packet::new(
                PacketId::BinaryEvent,
                nsp.clone(),
                Some(r#"[{"_placeholder":true,"num":0}]"#.to_owned()),
                None,
                1,
                Some(vec![Bytes::from_static(&[4, 5, 6])]),
            )
        );

        let packet: Option<Packet> = Some(socket_stream.next().await.unwrap()?);

        assert!(packet.is_some());

        let packet = packet.unwrap();
        assert_eq!(
            packet,
            Packet::new(
                PacketId::BinaryEvent,
                nsp.clone(),
                Some(r#"["test",{"_placeholder":true,"num":0}]"#.to_owned()),
                None,
                1,
                Some(vec![Bytes::from_static(&[1, 2, 3])]),
            )
        );

        let packet: Option<Packet> = Some(socket_stream.next().await.unwrap()?);

        assert!(packet.is_some());

        let packet = packet.unwrap();
        assert_eq!(
            packet,
            Packet::new(
                PacketId::Event,
                nsp.clone(),
                Some(
                    serde_json::Value::Array(vec![
                        serde_json::Value::from("This is the first argument"),
                        serde_json::Value::from("This is the second argument"),
                        serde_json::json!({"argCount":3})
                    ])
                    .to_string()
                ),
                None,
                0,
                None,
            )
        );

        let packet: Option<Packet> = Some(socket_stream.next().await.unwrap()?);

        assert!(packet.is_some());

        let packet = packet.unwrap();
        assert_eq!(
            packet,
            Packet::new(
                PacketId::Event,
                nsp.clone(),
                Some(
                    serde_json::json!([
                        "on_abc_event",
                        "",
                        {
                        "abc": 0,
                        "some_other": "value",
                        }
                    ])
                    .to_string()
                ),
                None,
                0,
                None,
            )
        );

        let cb = |message: Payload, _| {
            async {
                println!("Yehaa! My ack got acked?");
                if let Payload::Text(values) = message {
                    println!("Received json ack");
                    println!("Ack data: {:#?}", values);
                }
            }
            .boxed()
        };

        assert!(
            socket
                .emit_with_ack(
                    "test",
                    Payload::from("123".to_owned()),
                    Duration::from_secs(10),
                    cb
                )
                .await
                .is_ok()
        );

        let packet: Option<Packet> = Some(socket_stream.next().await.unwrap()?);

        assert!(packet.is_some());
        let packet = packet.unwrap();
        assert_eq!(
            packet,
            Packet::new(
                PacketId::Event,
                nsp.clone(),
                Some("[\"test-received\",123]".to_owned()),
                None,
                0,
                None,
            )
        );

        let packet: Option<Packet> = Some(socket_stream.next().await.unwrap()?);

        assert!(packet.is_some());
        let packet = packet.unwrap();
        assert!(matches!(
            packet,
            Packet {
                packet_type: PacketId::Ack,
                nsp: _,
                data: Some(_),
                id: Some(_),
                attachment_count: 0,
                attachments: None,
            }
        ));

        Ok(())
    }

    fn load(num: &AtomicUsize) -> usize {
        num.load(Ordering::Acquire)
    }
}
