use std::{
    sync::{Arc, Mutex, RwLock},
    time::Duration,
};

use super::{ClientBuilder, RawClient};
use crate::{
    Error,
    error::Result,
    packet::{Packet, PacketId},
};
pub(crate) use crate::{event::CloseReason, event::Event, payload::Payload};
use backoff::{ExponentialBackoffBuilder, backoff::Backoff};

#[derive(Clone)]
pub struct Client {
    builder: Arc<Mutex<ClientBuilder>>,
    client: Arc<RwLock<RawClient>>,
    /// 用户主动断开后置位，用来撤销在途的重连。
    stop_requested: Arc<std::sync::atomic::AtomicBool>,
}

impl Client {
    pub(crate) fn new(builder: ClientBuilder) -> Result<Self> {
        // 首代连接就与外层共用停止标志：用户在首代回调里调 `disconnect()` 也要能撤销重连。
        let stop_requested = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let client = builder
            .clone()
            .connect_raw_with_stop_flag(stop_requested.clone())?;

        let s = Self {
            builder: Arc::new(Mutex::new(builder)),
            client: Arc::new(RwLock::new(client)),
            stop_requested,
        };
        s.poll_callback();

        Ok(s)
    }

    /// Updates the URL the client will connect to when reconnecting.
    /// This is especially useful for updating query parameters.
    pub fn set_reconnect_url<T: Into<String>>(&self, address: T) -> Result<()> {
        self.builder.lock()?.address = address.into();
        Ok(())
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
    pub fn emit<E, D>(&self, event: E, data: D) -> Result<()>
    where
        E: Into<Event>,
        D: Into<Payload>,
    {
        let client = self.client.read()?;
        // TODO(#230): like js client, buffer emit, resend after reconnect
        client.emit(event, data)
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
        let client = self.client.read()?;
        // TODO(#230): like js client, buffer emit, resend after reconnect
        client.emit_with_ack(event, data, timeout, callback)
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
        // 先置停止意图：退避中或正在建连的重连循环据此收手。
        self.stop_requested
            .store(true, std::sync::atomic::Ordering::Release);
        let client = self.client.read()?;
        client.disconnect()
    }

    /// 重连直到换上新连接；未开启重连、次数用完或退避耗尽都返回错误，
    /// 让调用方结束而不是拿旧 client 继续空转。
    fn reconnect(&mut self) -> Result<()> {
        let mut reconnect_attempts: u32 = 0;
        // The caller already selected the switch for this close reason.
        let (max_reconnect_attempts, delay_min, delay_max) = {
            let builder = self.builder.lock()?;
            (
                builder.max_reconnect_attempts,
                builder.reconnect_delay_min,
                builder.reconnect_delay_max,
            )
        };

        // 每次故障都从此刻重新给退避预算：复用进程级 backoff 的话，跑满其总时长上限后
        // 第一次掉线就会立刻放弃，一次都不重试。
        let mut backoff = ExponentialBackoffBuilder::new()
            .with_initial_interval(Duration::from_millis(delay_min))
            .with_max_interval(Duration::from_millis(delay_max))
            .build();

        loop {
            // 用户在退避期间调用了 `disconnect()`：不要再接回来。
            if self
                .stop_requested
                .load(std::sync::atomic::Ordering::Acquire)
            {
                return Err(Error::ReconnectFailed());
            }

            if let Some(max_reconnect_attempts) = max_reconnect_attempts {
                if reconnect_attempts >= u32::from(max_reconnect_attempts) {
                    return Err(Error::ReconnectFailed());
                }
                reconnect_attempts += 1;
            }

            // 退避预算用完（总时长到上限）时也停下，别再紧密循环重试。
            match backoff.next_backoff() {
                Some(backoff) => std::thread::sleep(backoff),
                None => return Err(Error::ReconnectFailed()),
            }

            // 睡醒先复查：退避期间用户可能已经断开，别白建一条连接。
            if self.user_stopped() {
                return Err(Error::ReconnectFailed());
            }

            match self.do_reconnect() {
                Ok(()) => return Ok(()),
                Err(error @ Error::NamespaceRejected(_)) => return Err(error),
                Err(_) => (),
            }
        }
    }

    fn do_reconnect(&self) -> Result<()> {
        // 短锁复制一份 builder：建连期间不占着它，取消分支也不用担心回调重入。
        let builder = self.builder.lock()?.clone();
        let new_client = builder.connect_raw_with_stop_flag(self.stop_requested.clone())?;

        let mut client = self.client.write()?;

        // 停止检查放在写锁内：用户正是在这段时间关闭旧连接并置了标志，
        // 在这里复查才能保证不会出现"主动断开后又被接上"。
        if self
            .stop_requested
            .load(std::sync::atomic::Ordering::Acquire)
        {
            drop(client);
            // 候选连接还没对外发布，静默关掉即可，别触发共享的 Close 回调。
            new_client.close_quietly();
            return Err(Error::ReconnectFailed());
        }

        *client = new_client;

        Ok(())
    }

    pub(crate) fn iter(&self) -> Iter {
        Iter {
            socket: self.client.clone(),
        }
    }

    /// 本次连接结束的原因；连接还在跑时返回 `None`。
    fn close_reason(&self) -> Option<CloseReason> {
        self.client
            .read()
            .ok()
            .and_then(|client| client.close_reason())
    }

    /// 用户是否已经要求停止（外层或从回调里调用 `disconnect()` 都算）。
    fn user_stopped(&self) -> bool {
        self.stop_requested
            .load(std::sync::atomic::Ordering::Acquire)
            || self
                .client
                .read()
                .map(|client| client.stop_requested())
                .unwrap_or(false)
    }

    /// 补发一次推迟过的关闭通知。
    fn flush_close(&self) {
        if let Ok(client) = self.client.read() {
            client.flush_close_notification();
        }
    }

    fn reconnect_enabled(&self) -> bool {
        self.builder
            .lock()
            .map(|builder| builder.reconnect)
            .unwrap_or(false)
    }

    fn reconnect_on_disconnect(&self) -> bool {
        self.builder
            .lock()
            .map(|builder| builder.reconnect_on_disconnect)
            .unwrap_or(false)
    }

    fn poll_callback(&self) {
        let mut self_clone = self.clone();
        // Use thread to consume items in iterator in order to call callbacks
        std::thread::spawn(move || {
            loop {
                // 驱动一次连接的全部回调，直到连接结束。
                for item in self_clone.iter() {
                    match item {
                        // 服务端断开本命名空间后不必再消费这条连接，原因已经记好。
                        Ok(Packet {
                            packet_type: PacketId::Disconnect,
                            ..
                        }) => break,
                        // 底层已经报错，连接不可再用，交给下面的原因判定处理。
                        Err(_) => break,
                        Ok(_) => {}
                    }
                }

                // 三种退出原因各自决定是否重连，别再把它们混成一个"传输错误"。
                // 用户在 `Close` 回调里调 `disconnect()` 也会置停止标志，这里一并尊重。
                let should_reconnect = if self_clone.user_stopped() {
                    false
                } else {
                    match self_clone.close_reason() {
                        // 手动断开：不重连。
                        Some(CloseReason::IOClientDisconnect) => false,
                        // 服务端踢下：默认不重连，与官方客户端一致。
                        Some(CloseReason::IOServerDisconnect) => {
                            self_clone.reconnect_on_disconnect()
                        }
                        // 传输层断开：只有显式允许重连时才重连。
                        Some(CloseReason::TransportClose) => self_clone.reconnect_enabled(),
                        None => false,
                    }
                };

                // 关闭通知若曾在回调里被推迟，此时已不在回调栈上。
                self_clone.flush_close();
                if !should_reconnect {
                    break;
                }
                if let Err(error) = self_clone.reconnect() {
                    if matches!(error, Error::NamespaceRejected(_)) && !self_clone.user_stopped() {
                        let current = self_clone.client.read().map(|client| client.clone());
                        if let Ok(client) = current {
                            let _ = client.callback(&Event::Error, error.to_string());
                        }
                    }
                    break;
                }
            }
        });
    }
}

pub(crate) struct Iter {
    socket: Arc<RwLock<RawClient>>,
}

impl Iterator for Iter {
    type Item = Result<Packet>;

    fn next(&mut self) -> Option<Self::Item> {
        let socket = self.socket.read();
        match socket {
            Ok(socket) => match socket.poll() {
                Err(err) => Some(Err(err)),
                Ok(Some(packet)) => Some(Ok(packet)),
                // 底层 Engine.IO 连接已关闭：结束迭代，由调用方决定是否重连
                Ok(None) => None,
            },
            Err(_) => {
                // Lock is poisoned, our iterator is useless.
                None
            }
        }
    }
}

#[cfg(test)]
mod test {
    use std::{
        sync::atomic::{AtomicUsize, Ordering},
        time::UNIX_EPOCH,
    };

    use super::*;
    use crate::ClientBuilder;
    use crate::error::Result;
    use serde_json::json;
    use serial_test::serial;
    use std::time::{Duration, SystemTime};
    use url::Url;

    #[test]
    #[serial(reconnect)]
    fn socket_io_reconnect_integration() -> Result<()> {
        static CONNECT_NUM: AtomicUsize = AtomicUsize::new(0);
        static CLOSE_NUM: AtomicUsize = AtomicUsize::new(0);
        static MESSAGE_NUM: AtomicUsize = AtomicUsize::new(0);

        let url = crate::test::socket_io_restart_server();

        let socket = ClientBuilder::new(url)
            .reconnect(true)
            .max_reconnect_attempts(100)
            .reconnect_delay(100, 100)
            .on(Event::Connect, move |_, socket| {
                CONNECT_NUM.fetch_add(1, Ordering::Release);
                let r = socket.emit_with_ack(
                    "message",
                    json!(""),
                    Duration::from_millis(100),
                    |_, _| {},
                );
                assert!(r.is_ok(), "should emit message success");
            })
            .on(Event::Close, move |_, _| {
                CLOSE_NUM.fetch_add(1, Ordering::Release);
            })
            .on("message", move |_, _socket| {
                // test the iterator implementation and make sure there is a constant
                // stream of packets, even when reconnecting
                MESSAGE_NUM.fetch_add(1, Ordering::Release);
            })
            .connect();

        assert!(socket.is_ok(), "should connect success");
        let socket = socket.unwrap();

        // waiting for server to emit message
        std::thread::sleep(std::time::Duration::from_millis(500));

        assert_eq!(load(&CONNECT_NUM), 1, "should connect once");
        assert_eq!(load(&MESSAGE_NUM), 1, "should receive one");
        assert_eq!(load(&CLOSE_NUM), 0, "should not close");

        let r = socket.emit("restart_server", json!(""));
        assert!(r.is_ok(), "should emit restart success");

        // waiting for server to restart
        for _ in 0..10 {
            std::thread::sleep(std::time::Duration::from_millis(400));
            if load(&CONNECT_NUM) == 2 && load(&MESSAGE_NUM) == 2 {
                break;
            }
        }

        assert_eq!(load(&CONNECT_NUM), 2, "should connect twice");
        assert_eq!(load(&MESSAGE_NUM), 2, "should receive two messages");
        assert_eq!(load(&CLOSE_NUM), 1, "should close once");

        socket.disconnect()?;
        Ok(())
    }

    #[test]
    fn socket_io_reconnect_url_auth_integration() -> Result<()> {
        static CONNECT_NUM: AtomicUsize = AtomicUsize::new(0);
        static CLOSE_NUM: AtomicUsize = AtomicUsize::new(0);
        static MESSAGE_NUM: AtomicUsize = AtomicUsize::new(0);

        fn get_url() -> Url {
            let timestamp = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_millis();
            let mut url = crate::test::socket_io_restart_url_auth_server();
            url.set_query(Some(&format!("timestamp={timestamp}")));
            url
        }

        let socket = ClientBuilder::new(get_url())
            .reconnect(true)
            .max_reconnect_attempts(100)
            .reconnect_delay(100, 100)
            .on(Event::Connect, move |_, socket| {
                CONNECT_NUM.fetch_add(1, Ordering::Release);
                let result = socket.emit_with_ack(
                    "message",
                    json!(""),
                    Duration::from_millis(100),
                    |_, _| {},
                );
                assert!(result.is_ok(), "should emit message success");
            })
            .on(Event::Close, move |_, _| {
                CLOSE_NUM.fetch_add(1, Ordering::Release);
            })
            .on("message", move |_, _| {
                // test the iterator implementation and make sure there is a constant
                // stream of packets, even when reconnecting
                MESSAGE_NUM.fetch_add(1, Ordering::Release);
            })
            .connect();

        assert!(socket.is_ok(), "should connect success");
        let socket = socket.unwrap();

        // waiting for server to emit message
        std::thread::sleep(std::time::Duration::from_millis(500));

        assert_eq!(load(&CONNECT_NUM), 1, "should connect once");
        assert_eq!(load(&MESSAGE_NUM), 1, "should receive one");
        assert_eq!(load(&CLOSE_NUM), 0, "should not close");

        // waiting for timestamp in url to expire
        std::thread::sleep(std::time::Duration::from_secs(1));

        socket.set_reconnect_url(get_url())?;

        let result = socket.emit("restart_server", json!(""));
        assert!(result.is_ok(), "should emit restart success");

        // waiting for server to restart
        for _ in 0..10 {
            std::thread::sleep(std::time::Duration::from_millis(400));
            if load(&CONNECT_NUM) == 2 && load(&MESSAGE_NUM) == 2 {
                break;
            }
        }

        assert_eq!(load(&CONNECT_NUM), 2, "should connect twice");
        assert_eq!(load(&MESSAGE_NUM), 2, "should receive two messages");
        assert_eq!(load(&CLOSE_NUM), 1, "should close once");

        socket.disconnect()?;
        Ok(())
    }

    #[test]
    fn socket_io_iterator_ends_when_the_engine_io_connection_closes() -> Result<()> {
        let url = crate::test::socket_io_server();
        let builder = ClientBuilder::new(url);
        let builder_clone = builder.clone();

        let client = Arc::new(RwLock::new(builder_clone.connect_raw()?));
        let socket = Client {
            builder: Arc::new(Mutex::new(builder)),
            client,
            stop_requested: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        };

        // 连接正常时迭代器是活的：断开再取下一个元素，应当直接结束而不是无限吐错。
        let mut iter = socket.iter();
        socket.disconnect()?;
        assert!(iter.next().is_none(), "连接关闭后迭代器应当结束");

        Ok(())
    }

    fn load(num: &AtomicUsize) -> usize {
        num.load(Ordering::Acquire)
    }
}
