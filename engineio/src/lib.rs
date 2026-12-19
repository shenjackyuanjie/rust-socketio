//! # Rust-engineio-client
//!
//! A Rust client for Engine.IO protocol revision 4.
//!
//! ## Example usage
//!
//! ``` rust
//! use rust_engineio::{ClientBuilder, Client, packet::{Packet, PacketId}};
//! use url::Url;
//! use bytes::Bytes;
//!
//! // get a client with an `on_open` callback
//! let client: Client = ClientBuilder::new(Url::parse("http://localhost:4201").unwrap())
//!      .on_open(|_| println!("Connection opened!"))
//!      .build()
//!      .expect("Creating client failed");
//!
//! // connect to the server
//! client.connect().expect("Connection failed");
//!
//! // create a packet, in this case a message packet and emit it
//! let packet = Packet::new(PacketId::Message, Bytes::from_static(b"Hello World"));
//! client.emit(packet).expect("Server unreachable");
//!
//! // disconnect from the server
//! client.disconnect().expect("Disconnect failed")
//! ```
//!
//! Use [`ClientBuilder`] or `asynchronous::ClientBuilder` (with the `async` feature) to select a transport.
//! The following connection methods are available:
//! * `build`: Start with polling and upgrade to WebSocket if the server advertises it. A failed upgrade returns an error.
//! * `build_with_fallback`: Like `build`, but tries a fresh polling connection if `build` fails.
//! * `build_polling`: Use only HTTP long-polling.
//! * `build_websocket_with_upgrade`: Require a polling-to-WebSocket upgrade.
//! * `build_websocket`: Use only WebSocket; returns an error if it cannot connect.
//!
//!
//! ## Current features
//!
//! The client implements HTTP long-polling and WebSocket transports from the [Engine.IO protocol](https://github.com/socketio/engine.io-protocol).
//! WebSocket `permessage-deflate` and WebTransport are not supported.
//! This includes various transport options, the possibility of sending engine.io packets and registering the
//! common engine.io event callbacks:
//! * on_open
//! * on_close
//! * on_data
//! * on_error
//! * on_packet
//!
//! You can pass custom headers for the opening request and a [`TlsConfig`] for the selected TLS backend.
//!
//! ## Async version
//!
//! The crate also ships with an asynchronous version that can be enabled with a feature flag.
//! It is enabled by default. For a blocking-only build, disable default features and select
//! a TLS backend, such as `native-tls`.
//! The async version implements the same features mentioned above.
//! The asynchronous version has a similar API, just with async functions. Currently the futures
//! can be executed with [`tokio`](https://tokio.rs).
//! To make use of the async version, import the crate as follows:
//! ```toml
//! [dependencies]
//! rust_engineio = { git = "https://github.com/shenjackyuanjie/rust-socketio.git", tag = "v0.9.1" }
//! ```
//!
#![allow(clippy::rc_buffer)]
#![warn(clippy::complexity)]
#![warn(clippy::style)]
#![warn(clippy::perf)]
#![warn(clippy::correctness)]
/// A small macro that spawns a scoped thread. Used for calling the callback
/// functions.
macro_rules! spawn_scoped {
    ($e:expr_2021) => {
        std::thread::scope(|s| {
            s.spawn(|| $e);
        });
    };
}

pub mod asynchronous;
mod callback;
pub mod client;
/// Generic header map
pub mod header;
mod heartbeat;
pub mod packet;
mod polling_response;
mod socket;
pub mod transport;
pub mod transports;

pub const ENGINE_IO_VERSION: i32 = 4;

/// 建立连接的默认期限，覆盖 TCP/TLS 握手、Engine.IO 握手、WebSocket 升级探测与建连期的 POST。
///
/// 这是每一步各自的预算，不是整次连接的总预算。服务端接受连接却不回包时，没有期限的等待
/// 会一直挂着，调用方永远拿不到失败。
pub const DEFAULT_CONNECT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(15);

/// 客户端对单个 polling GET 响应体设置的默认上限（64 MiB）。
///
/// 取与现有 WebSocket 单消息限制相近的量级，不是 Engine.IO 协议规定的默认值，
/// 也不等同于握手中的 `maxPayload`。可按业务需要用客户端构建器调整。
pub const DEFAULT_MAX_POLLING_RESPONSE_BYTES: usize = 64 * 1024 * 1024;

/// Engine.IO 的 `t` 查询参数，用于绕开中间层缓存。
///
/// 服务端只把它当作一次性标记，本身不参与任何校验。用毫秒时间戳加进程内自增序号，
/// 保证同一毫秒内接连发出的轮询请求也各自不同，不会被中间层当成同一个响应复用。
pub(crate) fn cache_buster() -> String {
    static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let millis = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis())
        .unwrap_or_default();
    let seq = SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    format!("{millis}-{seq}")
}

/// Contains the error type which will be returned with every result in this
/// crate. Handles all kinds of errors.
pub mod error;

pub use client::{Client, ClientBuilder};
pub use error::Error;
pub use packet::{Packet, PacketId};

/// 两套客户端构建器接受的 TLS 配置类型，随启用的 TLS 特性变化。
///
/// 在 `native-tls` 系列特性下是 `native_tls::TlsConnector`，在 `rustls` 系列特性下是
/// `rustls::ClientConfig`。公开它，使用方（包括 bench 与 Socket.IO crate）才能直接命名该类型。
#[cfg(all(feature = "_native-tls", not(feature = "_rustls-tls")))]
pub use native_tls::TlsConnector as TlsConfig;
#[cfg(feature = "_rustls-tls")]
pub use rustls::ClientConfig as TlsConfig;

// Both native-tls and rustls is not supported at the same time
#[cfg(not(feature = "_fallback-tls"))]
#[cfg(all(feature = "_native-tls", feature = "_rustls-tls"))]
compile_error!("Both native-tls and rustls features are enabled. Please enable only one of them.");

#[cfg(not(any(feature = "_native-tls", feature = "_rustls-tls")))]
compile_error!("No TLS feature is enabled. Please enable either native-tls or rustls.");

#[cfg(any(feature = "_test", test))]
pub mod test {
    use super::*;
    #[cfg(test)]
    pub(crate) use test_inner::*;
    const CERT_PATH: &str = "../ci/cert/ca.crt";

    pub fn tls_connector() -> error::Result<TlsConfig> {
        let cert_path = std::env::var("CA_CERT_PATH").unwrap_or_else(|_| CERT_PATH.to_owned());
        let buf = std::fs::read(cert_path)?;
        #[cfg(all(feature = "_native-tls", not(feature = "_rustls-tls")))]
        {
            let cert = native_tls::Certificate::from_pem(&buf[..]).unwrap();
            Ok(native_tls::TlsConnector::builder()
                // ONLY USE FOR TESTING!
                .danger_accept_invalid_hostnames(true)
                .add_root_certificate(cert)
                .build()
                .unwrap())
        }
        #[cfg(feature = "_rustls-tls")]
        {
            use rustls::pki_types::{CertificateDer, pem::PemObject};

            let mut root_store = rustls::RootCertStore::empty();
            for cert in CertificateDer::pem_slice_iter(&buf) {
                root_store
                    .add(cert.expect("Invalid PEM cert"))
                    .expect("Failed to add cert to store");
            }
            // `builder()` 走进程默认的 CryptoProvider，这样本 crate 不必替使用者选
            // aws-lc-rs 还是 ring；rustls 0.23.49 起它被标记为 deprecated。
            #[allow(deprecated)]
            let mut config = rustls::ClientConfig::builder()
                .with_root_certificates(root_store)
                .with_no_client_auth();
            config.enable_sni = false;
            Ok(config)
        }
    }
    #[cfg(test)]
    mod test_inner {
        /// The `engine.io` server for testing runs on port 4201
        const SERVER_URL: &str = "http://localhost:4201";
        /// The `engine.io` server that refuses upgrades runs on port 4203
        const SERVER_POLLING_URL: &str = "http://localhost:4203";
        const SERVER_URL_SECURE: &str = "https://localhost:4202";
        use url::Url;

        pub(crate) fn engine_io_server() -> crate::error::Result<Url> {
            let url = std::env::var("ENGINE_IO_SERVER").unwrap_or_else(|_| SERVER_URL.to_owned());
            Ok(Url::parse(&url)?)
        }

        pub(crate) fn engine_io_polling_server() -> crate::error::Result<Url> {
            let url = std::env::var("ENGINE_IO_POLLING_SERVER")
                .unwrap_or_else(|_| SERVER_POLLING_URL.to_owned());
            Ok(Url::parse(&url)?)
        }

        pub(crate) fn engine_io_server_secure() -> crate::error::Result<Url> {
            let url = std::env::var("ENGINE_IO_SECURE_SERVER")
                .unwrap_or_else(|_| SERVER_URL_SECURE.to_owned());
            Ok(Url::parse(&url)?)
        }
    }
}
