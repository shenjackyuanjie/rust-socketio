use super::callback::Callback;
use crate::Error;
use crate::packet::{Packet, PacketId};
pub(crate) use crate::{event::CloseReason, event::Event, payload::Payload};
use serde_json::Value;

use crate::client::callback::{SocketAnyCallback, SocketCallback, SocketEventCallback};
use crate::error::Result;
use std::collections::HashMap;
use std::ops::DerefMut;
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};
use std::sync::{Arc, Condvar, Mutex, Weak};
use std::time::Duration;
use std::time::Instant;

use crate::socket::Socket as InnerSocket;

/// Represents an `Ack` as given back to the caller. Holds the internal `id` as
/// well as the current ack'ed state. Holds data which will be accessible as
/// soon as the ack'ed state is set to true. An `Ack` that didn't get ack'ed
/// won't contain data.
#[derive(Debug)]
pub struct Ack {
    pub id: i32,
    timeout: Duration,
    time_started: Instant,
    callback: Callback<SocketCallback>,
}

impl crate::ack::AckEntry for Ack {
    fn id(&self) -> i32 {
        self.id
    }

    fn remaining(&self) -> Duration {
        self.timeout.saturating_sub(self.time_started.elapsed())
    }
}

#[derive(Default)]
struct PendingAcks {
    queue: Arc<AckQueue>,
}

// The timer owns only the queue. Dropping the last raw client must wake it
// and release pending callbacks even when their deadlines are far away.
impl Drop for PendingAcks {
    fn drop(&mut self) {
        self.clear();
    }
}

#[derive(Default)]
struct AckQueue {
    state: Mutex<AckState>,
    changed: Condvar,
}

#[derive(Default)]
struct AckState {
    entries: Vec<Ack>,
    reaping: bool,
}

impl PendingAcks {
    fn insert(&self, ack: Ack) -> Result<()> {
        let mut state = self.queue.state.lock()?;
        if !state.reaping {
            let table = self.queue.clone();
            std::thread::Builder::new()
                .name("socketio-ack-expiry".into())
                .spawn(move || table.expire())?;
            state.reaping = true;
        }
        state.entries.push(ack);
        self.queue.changed.notify_one();
        Ok(())
    }

    fn take(&self, id: i32) -> Result<Option<Ack>> {
        let mut state = self.queue.state.lock()?;
        let ack = crate::ack::take(&mut state.entries, id);
        self.queue.changed.notify_one();
        drop(state);
        Ok(ack.filter(|ack| !crate::ack::AckEntry::is_expired(ack)))
    }

    fn clear(&self) {
        if let Ok(mut state) = self.queue.state.lock() {
            let entries = std::mem::take(&mut state.entries);
            drop(state);
            self.queue.changed.notify_one();
            drop(entries);
        }
    }
}

impl AckQueue {
    fn expire(&self) {
        let Ok(mut state) = self.state.lock() else {
            return;
        };
        loop {
            let expired = crate::ack::extract_expired(&mut state.entries);
            if !expired.is_empty() {
                // Captures are user-owned; releasing them must not hold the table lock.
                drop(state);
                drop(expired);
                let Ok(next) = self.state.lock() else { return };
                state = next;
                continue;
            }
            let Some(wait) = crate::ack::next_expiry(&state.entries) else {
                state.reaping = false;
                return;
            };
            let Ok((next, _)) = self.changed.wait_timeout(state, wait) else {
                return;
            };
            state = next;
        }
    }
}

/// A socket which handles communication with the server. It's initialized with
/// a specific address as well as an optional namespace to connect to. If `None`
/// is given the server will connect to the default namespace `"/"`.
#[derive(Clone)]
pub struct RawClient {
    /// The inner socket client to delegate the methods to.
    socket: Arc<InnerSocket>,
    on: Arc<Mutex<HashMap<Event, Callback<SocketEventCallback>>>>,
    on_any: Arc<Mutex<Option<Callback<SocketAnyCallback>>>>,
    outstanding_acks: Arc<PendingAcks>,
    next_ack_id: Arc<AtomicI32>,
    /// 传输层关闭只通知一次，避免重复调用关闭回调。
    close_notified: Arc<std::sync::atomic::AtomicBool>,
    /// 连接结束的原因，先发生的那一个生效，用于决定是否需要重连。
    close_reason: Arc<Mutex<Option<CloseReason>>>,
    /// 正在执行这张回调表的线程集合（与回调表一起由 builder 共享）。
    in_callback: Arc<Mutex<std::collections::HashSet<std::thread::ThreadId>>>,
    /// 用户主动断开后置位；跨重连共享，用来撤销在途重连。
    stop_requested: Arc<std::sync::atomic::AtomicBool>,
    // namespace, for multiplexing messages
    nsp: String,
    // Data send in the opening packet (commonly used as for auth)
    auth: Option<Value>,
}

/// A one-shot acknowledgement for an event sent by the server.
/// Dropping it declines the request. It can only respond on the original connection.
pub struct AckResponder {
    socket: Weak<InnerSocket>,
    stopped: Arc<AtomicBool>,
    namespace: String,
    id: i32,
}

impl AckResponder {
    /// Sends the response and consumes the handle. JSON arguments and a single
    /// binary argument use the same [`Payload`] conventions as `emit`.
    pub fn send<D: Into<Payload>>(self, data: D) -> Result<()> {
        let socket = self
            .socket
            .upgrade()
            .ok_or(Error::IllegalActionBeforeOpen())?;
        let packet = Packet::ack_response(data.into(), self.namespace, self.id);
        socket.send_if(packet, || !self.stopped.load(Ordering::Acquire))
    }
}

impl RawClient {
    /// 创建连接；`stop_requested` 与调用方共用，使重连后仍能看到用户的断开意图。
    pub(crate) fn with_stop_flag<T: Into<String>>(
        socket: InnerSocket,
        namespace: T,
        on: Arc<Mutex<HashMap<Event, Callback<SocketEventCallback>>>>,
        on_any: Arc<Mutex<Option<Callback<SocketAnyCallback>>>>,
        auth: Option<Value>,
        stop_requested: Arc<std::sync::atomic::AtomicBool>,
        in_callback: Arc<Mutex<std::collections::HashSet<std::thread::ThreadId>>>,
    ) -> Result<Self> {
        Ok(RawClient {
            socket: Arc::new(socket),
            nsp: namespace.into(),
            on,
            on_any,
            outstanding_acks: Arc::new(PendingAcks::default()),
            next_ack_id: Arc::new(AtomicI32::new(0)),
            close_notified: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            close_reason: Arc::new(Mutex::new(None)),
            in_callback,
            stop_requested,
            auth,
        })
    }

    /// Connects the client to a server. Afterwards the `emit_*` methods can be
    /// called to interact with the server. Attention: it's not allowed to add a
    /// callback after a call to this method.
    pub(crate) fn connect(&self) -> Result<()> {
        // Connect the underlying socket
        self.socket.connect()?;

        let auth = self.auth.as_ref().map(|data| data.to_string());

        // construct the opening packet
        let open_packet = Packet::new(PacketId::Connect, self.nsp.clone(), auth, None, 0, None);

        self.socket.send(open_packet)?;

        Ok(())
    }

    pub(crate) fn confirm(&self, timeout: Duration) -> Result<()> {
        self.socket.confirm(timeout)
    }

    /// Sends a message to the server using the underlying `engine.io` protocol.
    /// This message takes an event, which could either be one of the common
    /// events like "message" or "error" or a custom event like "foo". But be
    /// careful, the data string needs to be valid JSON. It's recommended to use
    /// a library like `serde_json` to serialize the data properly.
    ///
    /// # Example
    /// ```
    /// use rust_socketio::{ClientBuilder, RawClient, Payload};
    /// use serde_json::json;
    ///
    /// let mut socket = ClientBuilder::new("http://localhost:4200/")
    ///     .on("test", |payload: Payload, socket: RawClient| {
    ///         println!("Received: {:#?}", payload);
    ///         socket.emit("test", json!({"hello": true})).expect("Server unreachable");
    ///      })
    ///     .connect()
    ///     .expect("connection failed");
    ///
    /// let json_payload = json!({"token": 123});
    ///
    /// let result = socket.emit("foo", json_payload);
    ///
    /// assert!(result.is_ok());
    /// ```
    #[inline]
    pub fn emit<E, D>(&self, event: E, data: D) -> Result<()>
    where
        E: Into<Event>,
        D: Into<Payload>,
    {
        let packet = Packet::new_from_payload(data.into(), event.into(), &self.nsp, None)?;
        self.socket.send_if(packet, || !self.stop_requested())
    }

    /// Disconnects this client from the server by sending a `socket.io` closing
    /// packet.
    /// # Example
    /// ```rust
    /// use rust_socketio::{ClientBuilder, Payload, RawClient};
    /// use serde_json::json;
    ///
    /// fn handle_test(payload: Payload, socket: RawClient) {
    ///     println!("Received: {:#?}", payload);
    ///     socket.emit("test", json!({"hello": true})).expect("Server unreachable");
    /// }
    ///
    /// let mut socket = ClientBuilder::new("http://localhost:4200/")
    ///     .on("test", handle_test)
    ///     .connect()
    ///     .expect("connection failed");
    ///
    /// let json_payload = json!({"token": 123});
    ///
    /// socket.emit("foo", json_payload);
    ///
    /// // disconnect from the server
    /// socket.disconnect();
    ///
    /// ```
    pub fn disconnect(&self) -> Result<()> {
        // 用户明确要断开：置位跨代共享的停止标志，重连循环据此收手。
        self.stop_requested
            .store(true, std::sync::atomic::Ordering::Release);

        // 再把"用户主动断开"记下来：之后的底层关闭会报传输断开，
        // 若让它先记上，自动重连就会把主动断开又接回去。这里只记账不发通知，
        // 因为本方法可能正是从某个回调里调用的，发通知会重入回调表。
        self.record_close_reason(CloseReason::IOClientDisconnect);

        let disconnect_packet =
            Packet::new(PacketId::Disconnect, self.nsp.clone(), None, None, 0, None);

        // TODO: logging
        let _ = self.socket.send(disconnect_packet);
        let result = self.socket.disconnect();

        // 不在回调里时立刻发通知；在回调里时 `notify_close` 只记账，
        // 通知留给轮询线程补发，避免重入回调表。
        self.notify_close(CloseReason::IOClientDisconnect);

        // 已经断开：待确认的 ACK 不会再有响应，摘掉免得回调闭包与 client 互相持有。
        self.clear_acks();
        result
    }

    /// Sends a message to the server but `alloc`s an `ack` to check whether the
    /// server responded in a given time span. This message takes an event, which
    /// could either be one of the common events like "message" or "error" or a
    /// custom event like "foo", as well as a data parameter. But be careful,
    /// in case you send a plain `String`, it is sent as JSON when it parses as JSON.
    /// It's even recommended to use a library like serde_json to serialize the data properly.
    /// The callback receives the server’s [`Payload`] if the acknowledgement is handled before
    /// the timeout. The callback is dropped without being run on timeout or disconnect.
    ///
    /// # Example
    /// ```
    /// use rust_socketio::{ClientBuilder, Payload, RawClient};
    /// use serde_json::json;
    /// use std::time::Duration;
    /// use std::thread::sleep;
    ///
    /// let mut socket = ClientBuilder::new("http://localhost:4200/")
    ///     .on("foo", |payload: Payload, _| println!("Received: {:#?}", payload))
    ///     .connect()
    ///     .expect("connection failed");
    ///
    /// let ack_callback = |message: Payload, socket: RawClient| {
    ///     match message {
    ///         Payload::Text(values) => println!("{:#?}", values),
    ///         Payload::Binary(bytes) => println!("Received bytes: {:#?}", bytes),
    ///    }
    /// };
    ///
    /// let payload = json!({"token": 123});
    /// socket.emit_with_ack("foo", payload, Duration::from_secs(2), ack_callback).unwrap();
    ///
    /// sleep(Duration::from_secs(2));
    /// ```
    #[inline]
    pub fn emit_with_ack<F, E, D>(
        &self,
        event: E,
        data: D,
        timeout: Duration,
        callback: F,
    ) -> Result<()>
    where
        F: FnMut(Payload, RawClient) + 'static + Send,
        E: Into<Event>,
        D: Into<Payload>,
    {
        let id = crate::ack::next_ack_id(&self.next_ack_id);
        let socket_packet =
            Packet::new_from_payload(data.into(), event.into(), &self.nsp, Some(id))?;

        let ack = Ack {
            id,
            time_started: Instant::now(),
            timeout,
            callback: Callback::<SocketCallback>::new(callback),
        };

        self.outstanding_acks.insert(ack)?;

        // 发送是阻塞调用，别握着 ACK 表：否则同一时刻到达的其它响应会被
        // 堵在这里，等到取锁时已经过期。
        if let Err(err) = self
            .socket
            .send_if(socket_packet, || !self.stop_requested())
        {
            // 请求没发出去就不会有响应，立刻把这条摘掉。
            let _ = self.outstanding_acks.take(id);
            return Err(err);
        }
        Ok(())
    }

    pub(crate) fn poll(&self) -> Result<Option<Packet>> {
        loop {
            match self.socket.poll() {
                Err(err) => {
                    // 这条连接不能再用：后续 `emit` 直接报错，不再登记永远等不到的 ACK。
                    self.socket.mark_closed();
                    self.clear_acks();
                    // 缺失附件和引擎层失败都可能是传输中断；其它协议错误不重连。
                    if err.is_transport_failure() {
                        self.notify_close(CloseReason::TransportClose);
                    }
                    self.callback(&Event::Error, err.to_string())?;
                    return Err(err);
                }
                Ok(Some(packet)) => {
                    if packet.nsp == self.nsp {
                        self.handle_socketio_packet(&packet)?;
                        return Ok(Some(packet));
                    } else {
                        // Not our namespace continue polling
                    }
                }
                Ok(None) => {
                    self.clear_acks();
                    // 传输层关闭：与异步客户端一致，补一次 `Event::Close`，
                    // 让调用方知道是断链而不是正常收尾。
                    self.notify_close(CloseReason::TransportClose);
                    return Ok(None);
                }
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn iter(&self) -> Iter<'_> {
        Iter { socket: self }
    }

    /// 记下本次连接的结束原因，先发生的那一个生效。
    fn record_close_reason(&self, reason: CloseReason) {
        if let Ok(mut slot) = self.close_reason.lock() {
            slot.get_or_insert(reason);
        }
    }

    /// 每个连接只通知一次关闭，原因取最先发生的那一个。
    fn notify_close(&self, reason: CloseReason) {
        self.record_close_reason(reason.clone());

        // 同一个线程已经在这张表的回调里时，再进 `callback` 会自锁：只留原因，
        // 通知由轮询线程在连接收尾时补发。别的线程在用表不算重入。
        if self.in_callback_thread() {
            return;
        }

        let recorded = self.close_reason().unwrap_or(reason);
        if !self
            .close_notified
            .swap(true, std::sync::atomic::Ordering::AcqRel)
        {
            let _ = self.callback(&Event::Close, recorded.as_str());
        }
    }

    /// 关闭一条还没对外发布的候选连接：不发关闭通知，也不改本连接的原因。
    pub(crate) fn close_quietly(&self) {
        let _ = self.socket.send(Packet::new(
            PacketId::Disconnect,
            self.nsp.clone(),
            None,
            None,
            0,
            None,
        ));
        let _ = self.socket.disconnect();
    }

    /// 本线程是否正在执行这张回调表的回调。
    fn in_callback_thread(&self) -> bool {
        self.in_callback
            .lock()
            .map(|threads| threads.contains(&std::thread::current().id()))
            .unwrap_or(false)
    }

    /// 用户是否已经要求断开（跨重连有效）。
    pub(crate) fn stop_requested(&self) -> bool {
        self.stop_requested
            .load(std::sync::atomic::Ordering::Acquire)
    }

    /// 补发一次关闭通知：原因已记录但通知被推迟（例如在回调里）时用。
    pub(crate) fn flush_close_notification(&self) {
        let Some(reason) = self.close_reason() else {
            return;
        };
        if !self
            .close_notified
            .swap(true, std::sync::atomic::Ordering::AcqRel)
        {
            let _ = self.callback(&Event::Close, reason.as_str());
        }
    }
    /// 连接彻底结束时摘掉待确认的 ACK：这些回调再也不会被调用，
    /// 留着还会让回调闭包与 client 互相持有而无法释放。
    pub(crate) fn clear_acks(&self) {
        self.outstanding_acks.clear();
    }

    /// 返回本次连接的结束原因；连接还在跑时返回 `None`。
    pub(crate) fn close_reason(&self) -> Option<CloseReason> {
        self.close_reason.lock().ok().and_then(|slot| slot.clone())
    }

    pub(super) fn callback<P: Into<Payload>>(&self, event: &Event, payload: P) -> Result<()> {
        self.event_callback(event, payload.into(), None)
    }

    fn event_callback(
        &self,
        event: &Event,
        payload: Payload,
        ack: Option<AckResponder>,
    ) -> Result<()> {
        // 记录"本线程正在执行这张表的回调"，让 `notify_close` 知道不能重入。
        struct InCallback<'a> {
            threads: &'a Mutex<std::collections::HashSet<std::thread::ThreadId>>,
            thread: std::thread::ThreadId,
        }
        impl Drop for InCallback<'_> {
            fn drop(&mut self) {
                if let Ok(mut threads) = self.threads.lock() {
                    threads.remove(&self.thread);
                }
            }
        }

        let mut on = self.on.lock()?;
        let mut on_any = self.on_any.lock()?;

        // 表锁到手之后再记录：同源连接都必须先拿这把锁，登记在该临界区内可靠；
        // 移除由 `InCallback` 在表锁释放之前完成（声明顺序保证 drop 顺序）。
        let thread = std::thread::current().id();
        if let Ok(mut threads) = self.in_callback.lock() {
            threads.insert(thread);
        }
        let _guard = InCallback {
            threads: &self.in_callback,
            thread,
        };

        let lock = on.deref_mut();
        let on_any_lock = on_any.deref_mut();

        if let Some(callback) = lock.get_mut(event) {
            callback(payload.clone(), self.clone(), ack);
        }
        match event {
            Event::Message | Event::Custom(_) => {
                if let Some(callback) = on_any_lock {
                    callback(event.clone(), payload, self.clone())
                }
            }
            _ => {}
        }
        // 这里不显式 drop 表锁：`_guard` 最后声明，先于锁析构，
        // 保证"移除本线程标记"发生在释放表锁之前。
        Ok(())
    }

    /// Handles the incoming acks and classifies what callbacks to call and how.
    #[inline]
    fn handle_ack(&self, socket_packet: &Packet) -> Result<()> {
        let Some(id) = socket_packet.id else {
            return Ok(());
        };

        // `take` 不交付已超时的条目。
        // 官方实现同样在超时后直接丢弃 ack id：
        // https://github.com/socketio/socket.io-client/blob/main/lib/socket.ts#L467-L495
        let Some(mut ack) = self.outstanding_acks.take(id)? else {
            return Ok(());
        };

        let payload = match socket_packet.packet_type {
            PacketId::BinaryAck => Some(socket_packet.binary_payload()?),
            _ => socket_packet.data.clone().map(Payload::from),
        };
        if let Some(payload) = payload {
            if !self.stop_requested() {
                ack.callback.deref_mut()(payload, self.clone());
            }
        }
        Ok(())
    }

    /// Handles a binary event.
    #[inline]
    fn handle_binary_event(&self, packet: &Packet) -> Result<()> {
        let (event, payload) = packet.binary_event()?;
        self.event_callback(&event, payload, self.responder(packet.id))
    }

    fn responder(&self, id: Option<i32>) -> Option<AckResponder> {
        Some(AckResponder {
            socket: Arc::downgrade(&self.socket),
            stopped: self.stop_requested.clone(),
            namespace: self.nsp.clone(),
            id: id?,
        })
    }

    /// A method that parses a packet and eventually calls the corresponding
    /// callback with the supplied data.
    fn handle_event(&self, packet: &Packet) -> Result<()> {
        if let Some((event, payload)) = crate::event::parse_event(packet.data.as_deref())? {
            self.event_callback(&event, payload, self.responder(packet.id))?;
        }

        Ok(())
    }

    /// Handles the incoming messages and classifies what callbacks to call and how.
    /// This method is later registered as the callback for the `on_data` event of the
    /// engineio client.
    #[inline]
    fn handle_socketio_packet(&self, packet: &Packet) -> Result<()> {
        if packet.nsp == self.nsp {
            match packet.packet_type {
                PacketId::Ack | PacketId::BinaryAck => {
                    if let Err(err) = self.handle_ack(packet) {
                        // All attachments were consumed. A malformed ACK must not stop the poll thread.
                        self.callback(&Event::Error, err.to_string())?;
                    }
                }
                PacketId::BinaryEvent => {
                    if let Err(err) = self.handle_binary_event(packet) {
                        self.callback(&Event::Error, err.to_string())?;
                    }
                }
                PacketId::Connect => {
                    self.callback(&Event::Connect, "")?;
                }
                PacketId::Disconnect => {
                    self.clear_acks();
                    self.notify_close(CloseReason::IOServerDisconnect);
                    self.socket.retire();
                }
                PacketId::ConnectError => {
                    let error = packet.namespace_rejection();
                    self.clear_acks();
                    let reported = self.callback(&Event::Error, error.to_string());
                    // 不再消费后续 Socket.IO 包；只关闭底层 Engine.IO。
                    self.socket.retire();
                    reported?;
                    return Err(error);
                }
                PacketId::Event => {
                    if let Err(err) = self.handle_event(packet) {
                        self.callback(&Event::Error, err.to_string())?;
                    }
                }
            }
        }
        Ok(())
    }
}

#[allow(dead_code)]
pub struct Iter<'a> {
    socket: &'a RawClient,
}

impl<'a> Iterator for Iter<'a> {
    type Item = Result<Packet>;
    fn next(&mut self) -> std::option::Option<<Self as std::iter::Iterator>::Item> {
        match self.socket.poll() {
            Err(err) => Some(Err(err)),
            Ok(Some(packet)) => Some(Ok(packet)),
            Ok(None) => None,
        }
    }
}

#[cfg(test)]
mod test {
    use std::sync::mpsc;
    use std::thread::sleep;

    use super::*;
    use crate::{ClientBuilder, client::TransportType, payload::Payload};
    use bytes::Bytes;
    use serde_json::json;
    use std::time::Duration;

    #[cfg(all(feature = "_native-tls", not(feature = "_rustls-tls")))]
    fn tls_config() -> native_tls::TlsConnector {
        native_tls::TlsConnector::builder()
            .use_sni(true)
            .build()
            .expect("Found illegal configuration")
    }

    #[cfg(feature = "_rustls-tls")]
    fn tls_config() -> rustls::ClientConfig {
        // 走进程默认 CryptoProvider，避免替使用者强绑某个 provider 特性。
        #[allow(deprecated)]
        rustls::ClientConfig::builder()
            .with_root_certificates(rustls::RootCertStore::empty())
            .with_no_client_auth()
    }

    #[test]
    fn socket_io_integration() -> Result<()> {
        let url = crate::test::socket_io_server();

        let socket = ClientBuilder::new(url)
            .on("test", |msg, _| match msg {
                Payload::Text(text) => println!("Received json: {:#?}", text),
                Payload::Binary(bin) => println!("Received binary data: {:#?}", bin),
            })
            .connect()?;

        let payload = json!({"token": 123});
        let result = socket.emit("test", payload.to_string());

        assert!(result.is_ok());

        let ack_callback = move |message: Payload, socket: RawClient| {
            let result = socket.emit("test", Payload::Text(vec![json!({"got ack": true})]));
            assert!(result.is_ok());

            println!("Yehaa! My ack got acked?");
            if let Payload::Text(values) = message {
                println!("Received json Ack");
                println!("Ack data: {:#?}", values);
            }
        };

        let ack = socket.emit_with_ack(
            "test",
            Payload::Text(vec![payload]),
            Duration::from_secs(1),
            ack_callback,
        );
        assert!(ack.is_ok());

        sleep(Duration::from_secs(2));

        assert!(socket.disconnect().is_ok());

        Ok(())
    }

    #[test]
    fn socket_io_builder_integration() -> Result<()> {
        let url = crate::test::socket_io_server();

        // test socket build logic
        let socket_builder = ClientBuilder::new(url);

        let socket = socket_builder
            .namespace("/admin")
            .tls_config(tls_config())
            .opening_header("accept-encoding", "application/json")
            .on("test", |str, _| println!("Received: {:#?}", str))
            .on("message", |payload, _| println!("{:#?}", payload))
            .connect()?;

        assert!(socket.emit("message", json!("Hello World")).is_ok());

        assert!(socket.emit("binary", Bytes::from_static(&[46, 88])).is_ok());

        assert!(
            socket
                .emit_with_ack(
                    "binary",
                    json!("pls ack"),
                    Duration::from_secs(1),
                    |payload, _| {
                        println!("Yehaa the ack got acked");
                        println!("With data: {:#?}", payload);
                    }
                )
                .is_ok()
        );

        sleep(Duration::from_secs(2));

        Ok(())
    }

    #[test]
    fn socket_io_builder_integration_iterator() -> Result<()> {
        let url = crate::test::socket_io_server();

        // test socket build logic
        let socket_builder = ClientBuilder::new(url);

        let socket = socket_builder
            .namespace("/admin")
            .tls_config(tls_config())
            .opening_header("accept-encoding", "application/json")
            .on("test", |str, _| println!("Received: {:#?}", str))
            .on("message", |payload, _| println!("{:#?}", payload))
            .connect_raw_confirmed(Duration::from_secs(3))?;

        assert!(socket.emit("message", json!("Hello World")).is_ok());

        assert!(socket.emit("binary", Bytes::from_static(&[46, 88])).is_ok());

        assert!(
            socket
                .emit_with_ack(
                    "binary",
                    json!("pls ack"),
                    Duration::from_secs(1),
                    |payload, _| {
                        println!("Yehaa the ack got acked");
                        println!("With data: {:#?}", payload);
                    }
                )
                .is_ok()
        );

        test_socketio_socket(socket, "/admin".to_owned())
    }

    #[test]
    fn socket_io_on_any_integration() -> Result<()> {
        let url = crate::test::socket_io_server();

        let (tx, rx) = mpsc::sync_channel(1);

        let _socket = ClientBuilder::new(url)
            .namespace("/")
            .auth(json!({ "password": "123" }))
            .on("auth", |payload, _client| {
                if let Payload::Text(payload) = payload {
                    println!("{:#?}", payload);
                }
            })
            .on_any(move |event, payload, _client| {
                if let Payload::Text(payload) = payload {
                    println!("{event} {payload:#?}");
                }
                tx.send(String::from(event)).unwrap();
            })
            .connect()?;

        // Sleep to give server enough time to send 2 events
        sleep(Duration::from_secs(2));

        let event = rx.recv().unwrap();
        assert_eq!(event, "message");
        let event = rx.recv().unwrap();
        assert_eq!(event, "test");

        Ok(())
    }

    #[test]
    fn socket_io_auth_builder_integration() -> Result<()> {
        let url = crate::test::socket_io_auth_server();
        let nsp = String::from("/admin");
        let socket = ClientBuilder::new(url)
            .namespace(nsp.clone())
            .auth(json!({ "password": "123" }))
            .connect_raw()?;

        let mut iter = socket
            .iter()
            .map(|packet| packet.unwrap())
            .filter(|packet| packet.packet_type != PacketId::Connect);

        let packet: Option<Packet> = iter.next();
        assert!(packet.is_some());

        let packet = packet.unwrap();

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

    #[test]
    fn socketio_polling_integration() -> Result<()> {
        let url = crate::test::socket_io_server();
        let socket = ClientBuilder::new(url)
            .transport_type(TransportType::Polling)
            .connect_raw()?;
        test_socketio_socket(socket, "/".to_owned())
    }

    #[test]
    fn socket_io_websocket_integration() -> Result<()> {
        let url = crate::test::socket_io_server();
        let socket = ClientBuilder::new(url)
            .transport_type(TransportType::Websocket)
            .connect_raw()?;
        test_socketio_socket(socket, "/".to_owned())
    }

    #[test]
    fn socket_io_websocket_upgrade_integration() -> Result<()> {
        let url = crate::test::socket_io_server();
        let socket = ClientBuilder::new(url)
            .transport_type(TransportType::WebsocketUpgrade)
            .connect_raw()?;
        test_socketio_socket(socket, "/".to_owned())
    }

    #[test]
    fn socket_io_any_integration() -> Result<()> {
        let url = crate::test::socket_io_server();
        let socket = ClientBuilder::new(url)
            .transport_type(TransportType::Any)
            .connect_raw()?;
        test_socketio_socket(socket, "/".to_owned())
    }

    fn test_socketio_socket(socket: RawClient, nsp: String) -> Result<()> {
        let mut iter = socket
            .iter()
            .map(|packet| packet.unwrap())
            .filter(|packet| packet.packet_type != PacketId::Connect);

        let packet: Option<Packet> = iter.next();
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

        let packet: Option<Packet> = iter.next();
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

        let packet: Option<Packet> = iter.next();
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

        let packet: Option<Packet> = iter.next();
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

        let packet: Option<Packet> = iter.next();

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

        let packet: Option<Packet> = iter.next();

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

        assert!(
            socket
                .emit_with_ack(
                    "test",
                    Payload::from("123"),
                    Duration::from_secs(10),
                    |message: Payload, _| {
                        println!("Yehaa! My ack got acked?");
                        if let Payload::Text(values) = message {
                            println!("Received ack");
                            println!("Ack data: {values:#?}");
                        }
                    }
                )
                .is_ok()
        );

        Ok(())
    }

    #[test]
    fn modern_js_polling_ack_and_server_disconnect_reconnect() -> Result<()> {
        let wait = Duration::from_secs(4);
        let (connected, connections) = mpsc::channel();
        let (server_ack, server_acks) = mpsc::channel();
        let (echo, echoes) = mpsc::channel();
        let client = ClientBuilder::new(crate::test::socket_io_server())
            .namespace("/compat")
            .auth(json!({"mode":"compat"}))
            .transport_type(TransportType::Polling)
            .reconnect(false)
            .reconnect_on_disconnect(true)
            .max_reconnect_attempts(1)
            .reconnect_delay(10, 20)
            .on(Event::Connect, move |_, _| connected.send(()).unwrap())
            .on_with_ack("serverRequest", |args, _, responder| {
                assert_eq!(
                    args,
                    Payload::Text(vec![
                        json!("metadata"),
                        json!({"type":"Buffer","base64":"AB7/"}),
                        json!({"nested":[{"type":"Buffer","base64":""}]}),
                    ])
                );
                responder.unwrap().send(vec![7u8]).unwrap();
            })
            .on("serverAckResult", move |result, _| {
                server_ack.send(result).unwrap()
            })
            .connect_confirmed(wait)?;
        client.emit_with_ack("exercise", json!("immediate"), wait, move |args, _| {
            echo.send(args).unwrap()
        })?;
        connections.recv_timeout(wait).unwrap();
        assert_eq!(
            echoes.recv_timeout(wait).unwrap(),
            Payload::Text(vec![
                json!("immediate"),
                json!({"type":"Buffer","base64":"CQ=="}),
                json!({"nested":[{"type":"Buffer","base64":"CA=="}]}),
            ])
        );
        assert_eq!(
            server_acks.recv_timeout(wait).unwrap(),
            Payload::from("binary")
        );
        let (capture, released) = mpsc::channel::<()>();
        client.emit_with_ack(
            "noAck",
            json!(null),
            Duration::from_millis(100),
            move |_, _| {
                let _keep_capture = &capture;
                panic!("fixture does not acknowledge this event");
            },
        )?;
        assert_eq!(
            released.recv_timeout(wait),
            Err(mpsc::RecvTimeoutError::Disconnected)
        );

        client.emit("serverDisconnect", json!(null))?;
        // A namespace disconnect uses its own switch even if transport retries are disabled.
        connections.recv_timeout(wait).unwrap();
        client.disconnect()?;
        Ok(())
    }

    // TODO: add secure socketio server
}
