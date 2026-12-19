use super::super::{event::Event, payload::Payload};
use super::callback::Callback;
use super::client::Client;
use crate::{AckResponder, RawClient, TlsConfig};
use rust_engineio::client::ClientBuilder as EngineIoClientBuilder;
use rust_engineio::header::{HeaderMap, HeaderValue};
use url::Url;

use crate::client::callback::{SocketAnyCallback, SocketEventCallback};
use crate::error::Result;
use std::collections::HashMap;
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use crate::socket::Socket as InnerSocket;

/// Flavor of Engine.IO transport.
#[derive(Clone, Eq, PartialEq)]
pub enum TransportType {
    /// Handshakes with polling, upgrades if possible
    Any,
    /// Handshakes with websocket. Does not use polling.
    Websocket,
    /// Handshakes with polling, errors if upgrade fails
    WebsocketUpgrade,
    /// Handshakes with polling
    Polling,
}

/// A builder class for a `socket.io` socket. This handles setting up the client and
/// configuring the callback, the namespace and metadata of the socket. If no
/// namespace is specified, the default namespace `/` is taken. The `connect` method
/// acts the `build` method and returns a connected [`Client`].
#[derive(Clone)]
pub struct ClientBuilder {
    pub(crate) address: String,
    on: Arc<Mutex<HashMap<Event, Callback<SocketEventCallback>>>>,
    on_any: Arc<Mutex<Option<Callback<SocketAnyCallback>>>>,
    /// 同一份回调表被所有克隆共享，正在执行回调的线程也必须跟着表走：
    /// 只有"这张表的回调栈里已经有本线程"才算重入，别的线程在用表不算。
    in_callback: Arc<Mutex<std::collections::HashSet<std::thread::ThreadId>>>,
    namespace: String,
    tls_config: Option<TlsConfig>,
    opening_headers: Option<HeaderMap>,
    transport_type: TransportType,
    max_polling_response_bytes: usize,
    auth: Option<serde_json::Value>,
    confirmation_timeout: Option<Duration>,
    pub(crate) reconnect: bool,
    pub(crate) reconnect_on_disconnect: bool,
    // None means no attempt-count limit; the backoff time budget still applies.
    pub(crate) max_reconnect_attempts: Option<u8>,
    pub(crate) reconnect_delay_min: u64,
    pub(crate) reconnect_delay_max: u64,
}

impl ClientBuilder {
    /// Create as client builder from a URL. URLs must be in the form
    /// `[ws or wss or http or https]://[domain]:[port]/[path]`. The
    /// path of the URL is optional and if no port is given, port 80
    /// will be used.
    /// # Example
    /// ```rust
    /// use rust_socketio::{ClientBuilder, Payload, RawClient};
    /// use serde_json::json;
    ///
    ///
    /// let callback = |payload: Payload, socket: RawClient| {
    ///            match payload {
    ///                Payload::Text(values) => println!("Received: {:#?}", values),
    ///                Payload::Binary(bin_data) => println!("Received bytes: {:#?}", bin_data),
    ///            }
    /// };
    ///
    /// let mut socket = ClientBuilder::new("http://localhost:4200")
    ///     .namespace("/admin")
    ///     .on("test", callback)
    ///     .connect()
    ///     .expect("error while connecting");
    ///
    /// // use the socket
    /// let json_payload = json!({"token": 123});
    ///
    /// let result = socket.emit("foo", json_payload);
    ///
    /// assert!(result.is_ok());
    /// ```
    pub fn new<T: Into<String>>(address: T) -> Self {
        Self {
            address: address.into(),
            on: Arc::new(Mutex::new(HashMap::new())),
            on_any: Arc::new(Mutex::new(None)),
            in_callback: Arc::new(Mutex::new(std::collections::HashSet::new())),
            namespace: "/".to_owned(),
            tls_config: None,
            opening_headers: None,
            transport_type: TransportType::Any,
            max_polling_response_bytes: rust_engineio::DEFAULT_MAX_POLLING_RESPONSE_BYTES,
            auth: None,
            confirmation_timeout: None,
            reconnect: true,
            reconnect_on_disconnect: false,
            max_reconnect_attempts: None,
            reconnect_delay_min: 1000,
            reconnect_delay_max: 5000,
        }
    }

    /// Sets the target namespace of the client. The namespace should start
    /// with a leading `/`. Valid examples are e.g. `/admin`, `/foo`.
    pub fn namespace<T: Into<String>>(mut self, namespace: T) -> Self {
        let mut nsp = namespace.into();
        if !nsp.starts_with('/') {
            nsp = "/".to_owned() + &nsp;
        }
        self.namespace = nsp;
        self
    }

    /// Controls automatic reconnect after a transport failure. Defaults to `true`.
    /// This is independent of [`Self::reconnect_on_disconnect`].
    pub fn reconnect(mut self, reconnect: bool) -> Self {
        self.reconnect = reconnect;
        self
    }

    /// Controls automatic reconnect after the server disconnects the namespace.
    /// Defaults to `false` and is independent of [`Self::reconnect`].
    ///
    /// # Example
    /// ```rust
    /// use rust_socketio::ClientBuilder;
    ///
    /// let socket = ClientBuilder::new("http://localhost:4200/")
    ///     .reconnect_on_disconnect(true)
    ///     .connect();
    /// ```
    pub fn reconnect_on_disconnect(mut self, reconnect_on_disconnect: bool) -> Self {
        self.reconnect_on_disconnect = reconnect_on_disconnect;
        self
    }

    /// Sets the initial and maximum base backoff intervals, in milliseconds.
    /// Random jitter may put actual delays outside those values. The blocking
    /// client waits before its first reconnect attempt.
    pub fn reconnect_delay(mut self, min: u64, max: u64) -> Self {
        self.reconnect_delay_min = min;
        self.reconnect_delay_max = max;

        self
    }

    /// Caps attempts per disconnection; by default there is no attempt-count cap.
    /// Even without one, the default backoff stops scheduling after its roughly
    /// 15-minute elapsed window. This does not interrupt an in-progress attempt.
    pub fn max_reconnect_attempts(mut self, reconnect_attempts: u8) -> Self {
        self.max_reconnect_attempts = Some(reconnect_attempts);
        self
    }

    /// Registers a new callback for a certain [`crate::event::Event`]. The event could either be
    /// one of the common events like `message`, `error`, `open`, `close` or a custom
    /// event defined by a string, e.g. `onPayment` or `foo`.
    ///
    /// # Example
    /// ```rust
    /// use rust_socketio::{ClientBuilder, Payload};
    ///
    /// let socket = ClientBuilder::new("http://localhost:4200/")
    ///     .namespace("/admin")
    ///     .on("test", |payload: Payload, _| {
    ///            match payload {
    ///                Payload::Text(values) => println!("Received: {:#?}", values),
    ///                Payload::Binary(bin_data) => println!("Received bytes: {:#?}", bin_data),
    ///            }
    ///     })
    ///     .on("error", |err, _| eprintln!("Error: {:#?}", err))
    ///     .connect();
    ///
    /// ```
    pub fn on<T: Into<Event>, F>(self, event: T, mut callback: F) -> Self
    where
        F: FnMut(Payload, RawClient) + 'static + Send,
    {
        self.on_with_ack(event, move |payload, client, _| callback(payload, client))
    }

    /// Like [`Self::on`], with an optional one-shot response for a server request.
    /// `None` means the incoming event did not request an acknowledgement.
    /// This uses the same registration as `on`; the last handler for the event wins.
    pub fn on_with_ack<T: Into<Event>, F>(self, event: T, callback: F) -> Self
    where
        F: FnMut(Payload, RawClient, Option<AckResponder>) + 'static + Send,
    {
        let callback = Callback::<SocketEventCallback>::boxed(Box::new(callback));
        self.on.lock().unwrap().insert(event.into(), callback);
        self
    }

    /// Registers a Callback for all [`crate::event::Event::Custom`] and [`crate::event::Event::Message`].
    ///
    /// # Example
    /// ```rust
    /// use rust_socketio::{ClientBuilder, Payload};
    ///
    /// let client = ClientBuilder::new("http://localhost:4200/")
    ///     .namespace("/admin")
    ///     .on_any(|event, payload, _client| {
    ///         if let Payload::Text(values) = payload {
    ///           println!("{} {:?}", String::from(event), values);
    ///         }
    ///     })
    ///     .connect();
    ///
    /// ```
    // While present implementation doesn't require mut, it's reasonable to require mutability.
    #[allow(unused_mut)]
    pub fn on_any<F>(mut self, callback: F) -> Self
    where
        F: FnMut(Event, Payload, RawClient) + 'static + Send,
    {
        let callback = Some(Callback::<SocketAnyCallback>::new(callback));
        // SAFETY: Lock is held for such amount of time no code paths lead to a panic while lock is held
        *self.on_any.lock().unwrap() = callback;
        self
    }

    /// Uses a preconfigured TLS connector for secure communication. This configures
    /// both the `polling` as well as the `websocket` transport type.
    #[cfg_attr(
        feature = "_native-tls",
        doc = r#"
# Example for native-tls

```rust
use rust_socketio::{ClientBuilder, Payload};

let tls_connector = native_tls::TlsConnector::builder()
            .use_sni(true)
            .build()
            .expect("Found illegal configuration");

# #[cfg(not(feature = "_rustls-tls"))] {
let socket = ClientBuilder::new("http://localhost:4200/")
    .namespace("/admin")
    .on("error", |err, _| eprintln!("Error: {:#?}", err))
    .tls_config(tls_connector)
    .connect();
# }
```"#
    )]
    #[cfg_attr(
        feature = "_rustls-tls",
        doc = r#"
# Example for rustls

`rustls::ClientConfig::builder()` uses the process-default `CryptoProvider`, so call
`CryptoProvider::install_default()` during startup if more than one provider feature is enabled.

```rust
use rust_socketio::{ClientBuilder, Payload};

let tls_config = rustls::ClientConfig::builder()
    .with_root_certificates(rustls::RootCertStore::empty())
    .with_no_client_auth();

let socket = ClientBuilder::new("http://localhost:4200/")
    .namespace("/admin")
    .on("error", |err, _| eprintln!("Error: {:#?}", err))
    .tls_config(tls_config)
    .connect();
```"#
    )]
    pub fn tls_config(mut self, tls_config: TlsConfig) -> Self {
        self.tls_config = Some(tls_config);
        self
    }

    /// Sets custom http headers for the opening request. The headers will be passed to the underlying
    /// transport type (either websockets or polling) and then get passed with every request thats made.
    /// via the transport layer.
    /// # Example
    /// ```rust
    /// use rust_socketio::{ClientBuilder, Payload};
    ///
    ///
    /// let socket = ClientBuilder::new("http://localhost:4200/")
    ///     .namespace("/admin")
    ///     .on("error", |err, _| eprintln!("Error: {:#?}", err))
    ///     .opening_header("accept-encoding", "application/json")
    ///     .connect();
    ///
    /// ```
    pub fn opening_header<T: Into<HeaderValue>, K: Into<String>>(mut self, key: K, val: T) -> Self {
        self.opening_headers
            .get_or_insert_default()
            .insert(key.into(), val.into());
        self
    }

    /// Sets data sent in the opening request.
    /// # Example
    /// ```rust
    /// use rust_socketio::{ClientBuilder};
    /// use serde_json::json;
    ///
    /// let socket = ClientBuilder::new("http://localhost:4204/")
    ///     .namespace("/admin")
    ///     .auth(json!({ "password": "1337" }))
    ///     .on("error", |err, _| eprintln!("Error: {:#?}", err))
    ///     .connect()
    ///     .expect("Connection error");
    ///
    /// ```
    pub fn auth(mut self, auth: serde_json::Value) -> Self {
        self.auth = Some(auth);

        self
    }

    /// Specifies which EngineIO [`TransportType`] to use.
    /// # Example
    /// ```rust
    /// use rust_socketio::{ClientBuilder, TransportType};
    /// use serde_json::json;
    ///
    /// let socket = ClientBuilder::new("http://localhost:4200/")
    ///     // Use websockets to handshake and connect.
    ///     .transport_type(TransportType::Websocket)
    ///     .connect()
    ///     .expect("connection failed");
    ///
    /// // use the socket
    /// let json_payload = json!({"token": 123});
    ///
    /// let result = socket.emit("foo", json_payload);
    ///
    /// assert!(result.is_ok());
    /// ```
    pub fn transport_type(mut self, transport_type: TransportType) -> Self {
        self.transport_type = transport_type;

        self
    }

    /// 设置单个 Engine.IO polling GET 响应体的字节上限，包括握手、回退和重连。
    ///
    /// 默认 64 MiB，是本地限制而不是 Engine.IO 的协议默认值。可按正常业务报文大小调整；
    /// 等于上限可读，`0` 只接受空响应体。不影响 POST 或 WebSocket。
    pub fn max_polling_response_bytes(mut self, max_bytes: usize) -> Self {
        self.max_polling_response_bytes = max_bytes;
        self
    }

    /// Opens the Engine.IO connection, sends CONNECT, and starts a polling thread.
    /// Use [`Self::connect_confirmed`] to wait for the namespace to accept the connection.
    /// A later CONNECT_ERROR for the target namespace is reported through the `error`
    /// callback and ends the connection without an automatic retry.
    /// # Example
    /// ```rust
    /// use rust_socketio::{ClientBuilder, Payload};
    /// use serde_json::json;
    ///
    ///
    /// let mut socket = ClientBuilder::new("http://localhost:4200/")
    ///     .namespace("/admin")
    ///     .on("error", |err, _| eprintln!("Client error!: {:#?}", err))
    ///     .connect()
    ///     .expect("connection failed");
    ///
    /// // use the socket
    /// let json_payload = json!({"token": 123});
    ///
    /// let result = socket.emit("foo", json_payload);
    ///
    /// assert!(result.is_ok());
    /// ```
    pub fn connect(self) -> Result<Client> {
        Client::new(self)
    }

    /// Waits for the selected namespace to confirm, with `timeout` measured after
    /// CONNECT was sent. Reconnection attempts use the same confirmation deadline.
    /// Rejection returns [`crate::Error::NamespaceRejected`]; an expired confirmation
    /// deadline returns [`crate::Error::NamespaceTimeout`].
    pub fn connect_confirmed(mut self, timeout: Duration) -> Result<Client> {
        self.confirmation_timeout = Some(timeout);
        self.connect()
    }

    /// Like [`Self::connect_confirmed`], without a polling thread or automatic reconnect.
    pub fn connect_raw_confirmed(mut self, timeout: Duration) -> Result<RawClient> {
        self.confirmation_timeout = Some(timeout);
        self.connect_raw()
    }

    /// Like [`Self::connect`], without a polling thread or automatic reconnect.
    pub fn connect_raw(self) -> Result<RawClient> {
        self.connect_raw_with_stop_flag(Default::default())
    }

    /// 与 `connect_raw` 相同，但让新连接沿用调用方的停止标志。
    pub(crate) fn connect_raw_with_stop_flag(
        self,
        stop_requested: Arc<std::sync::atomic::AtomicBool>,
    ) -> Result<RawClient> {
        // Parse url here rather than in new to keep new returning Self.
        let mut url = Url::parse(&self.address)?;

        if url.path() == "/" {
            url.set_path("/socket.io/");
        }

        let mut builder = EngineIoClientBuilder::new(url)
            .max_polling_response_bytes(self.max_polling_response_bytes);

        if let Some(tls_config) = self.tls_config {
            builder = builder.tls_config(tls_config);
        }
        if let Some(headers) = self.opening_headers {
            builder = builder.headers(headers);
        }

        let engine_client = match self.transport_type {
            TransportType::Any => builder.build_with_fallback()?,
            TransportType::Polling => builder.build_polling()?,
            TransportType::Websocket => builder.build_websocket()?,
            TransportType::WebsocketUpgrade => builder.build_websocket_with_upgrade()?,
        };

        let inner_socket = InnerSocket::new(engine_client, self.namespace.clone())?;
        let confirmation_timeout = self.confirmation_timeout;

        let socket = RawClient::with_stop_flag(
            inner_socket,
            &self.namespace,
            self.on,
            self.on_any,
            self.auth,
            stop_requested,
            self.in_callback,
        )?;
        socket.connect()?;
        if let Some(timeout) = confirmation_timeout {
            socket.confirm(timeout)?;
        }

        Ok(socket)
    }
}
