[![Fork version](https://img.shields.io/github/v/tag/shenjackyuanjie/rust-socketio)](https://github.com/shenjackyuanjie/rust-socketio/tags)

# Rust-engineio-client

A Rust client for Engine.IO protocol revision 4.

## Example usage

Add the tagged Git dependency for this fork and the example’s direct dependencies:

```toml
[dependencies]
rust_engineio = { git = "https://github.com/shenjackyuanjie/rust-socketio.git", tag = "v0.9.0" }
bytes = "1"
url = "2"
```

``` rust
use rust_engineio::{ClientBuilder, Client, packet::{Packet, PacketId}};
use url::Url;
use bytes::Bytes;

// get a client with an `on_open` callback
let client: Client = ClientBuilder::new(Url::parse("http://localhost:4201").unwrap())
     .on_open(|_| println!("Connection opened!"))
     .build()
     .expect("Connection failed");

// connect to the server
client.connect().expect("Connection failed");

// create a packet, in this case a message packet and emit it
let packet = Packet::new(PacketId::Message, Bytes::from_static(b"Hello World"));
client.emit(packet).expect("Server unreachable");

// disconnect from the server
client.disconnect().expect("Disconnect failed")
```

The main entry point for using this crate is the `ClientBuilder` (or `asynchronous::ClientBuilder` respectively)
which provides the opportunity to define how you want to connect to a certain endpoint. 
The following connection methods are available:
* `build`: Start with polling and upgrade to WebSocket if the server advertises it. An attempted but failed upgrade returns an error.
* `build_with_fallback`: Like `build`, but tries a fresh polling connection if `build` fails.
* `build_polling`: Use only HTTP long-polling.
* `build_websocket_with_upgrade`: Require a polling-to-WebSocket upgrade.
* `build_websocket`: Use only WebSocket; returns an error if it cannot connect.


## Current features

The client implements HTTP long-polling and WebSocket transports from the [Engine.IO protocol](https://github.com/socketio/engine.io-protocol). WebSocket `permessage-deflate` and WebTransport are not supported.
This includes various transport options, the possibility of sending engine.io packets and registering the
common engine.io event callbacks:
* on_open
* on_close
* on_data
* on_error
* on_packet

You can pass custom opening headers and a `TlsConfig`: `native_tls::TlsConnector` for the default
`native-tls` backend, or `rustls::ClientConfig` for a rustls backend.

## Documentation

For this fork’s API, run `cargo doc -p rust_engineio --all-features --open` from the repository root.
The [docs.rs page](https://docs.rs/rust_engineio) documents versions published by upstream, which may differ.

## Async version

The crate also ships with an asynchronous version that can be enabled with a feature flag.
It is enabled by default. For a blocking-only build, disable default features and select a TLS backend,
for example:

```toml
rust_engineio = { git = "https://github.com/shenjackyuanjie/rust-socketio.git", tag = "v0.9.0", default-features = false, features = ["native-tls"] }
```
The async version implements the same features mentioned above.
The asynchronous version has a similar API, just with async functions. Currently the futures
can be executed with [`tokio`](https://tokio.rs).
