[![Fork version](https://img.shields.io/github/v/tag/shenjackyuanjie/rust-socketio)](https://github.com/shenjackyuanjie/rust-socketio/tags)
[![Build and code style](https://github.com/shenjackyuanjie/rust-socketio/actions/workflows/build.yml/badge.svg)](https://github.com/shenjackyuanjie/rust-socketio/actions/workflows/build.yml)
[![Test](https://github.com/shenjackyuanjie/rust-socketio/actions/workflows/test.yml/badge.svg)](https://github.com/shenjackyuanjie/rust-socketio/actions/workflows/test.yml)

# Rust-socketio-client

A Rust client for Socket.IO protocol revision 5 and Engine.IO protocol revision 4.
See the [async version](#async-version) for Tokio support.

The current workspace uses Rust 2024 and requires Rust 1.95 or newer for both `rust_engineio`
and `rust_socketio`. The edition of a downstream crate does not need to change.

## Example usage

Add the tagged Git dependency for this fork to your `Cargo.toml`:

```toml
[dependencies]
rust_socketio = { git = "https://github.com/shenjackyuanjie/rust-socketio.git", tag = "v0.9.1" }
serde_json = "1"
```

Then you're able to run the following example code:

``` rust
use rust_socketio::{ClientBuilder, Payload, RawClient};
use serde_json::json;
use std::time::Duration;

// define a callback which is called when a payload is received
// this callback gets the payload as well as an instance of the
// socket to communicate with the server
let callback = |payload: Payload, socket: RawClient| {
       match payload {
           Payload::Text(values) => println!("Received: {:#?}", values),
           Payload::Binary(bin_data) => println!("Received bytes: {:#?}", bin_data),
       }
       socket.emit("test", json!({"got ack": true})).expect("Server unreachable")
};

// Start a connection to the /admin namespace.
let socket = ClientBuilder::new("http://localhost:4200")
     .namespace("/admin")
     .on("test", callback)
     .on("error", |err, _| eprintln!("Error: {:#?}", err))
     .connect()
     .expect("Connection failed");

// emit to the "foo" event
let json_payload = json!({"token": 123});
socket.emit("foo", json_payload).expect("Server unreachable");

// The callback runs if the server acknowledges the event in time.
let ack_callback = |message: Payload, _| {
    println!("Ack data: {:#?}", message);
};

let json_payload = json!({"myAckData": 123});
// emit with an ack
socket
    .emit_with_ack("test", json_payload, Duration::from_secs(2), ack_callback)
    .expect("Server unreachable");

// Keep the connection open while you still expect events or acknowledgements.
// When done: socket.disconnect().expect("Disconnect failed");

```

`ClientBuilder::connect()` opens the Engine.IO connection and sends the Socket.IO `CONNECT` packet. It does not wait for the namespace to accept it. Each client handles one namespace; create a separate client for each namespace you use.

## Documentation

For this fork’s API, run `cargo doc -p rust_socketio --all-features --open` from the repository root.
The [docs.rs page](https://docs.rs/rust_socketio) documents versions published by upstream, which may differ.
See also the [CI and local test guide](ci/README.md).

## Current features

The client supports HTTP long-polling, WebSocket, and polling-to-WebSocket upgrades.
It generally tries to make use of websockets as often as possible. This means most times
only the opening request uses http and as soon as the server mentions that he is able to upgrade to
websockets, an upgrade  is performed. But if this upgrade is not successful or the server
does not mention an upgrade possibility, http-long polling is used (as specified in the protocol specs).
Here's an overview of possible use-cases:
- connecting to a server.
- register callbacks for the following event types:
    - open
    - close
    - error
    - message
    - custom events like "foo", "on_payment", etc.
- send JSON data to the server (via `serde_json` which provides safe
handling).
- send JSON data to the server and receive an `ack`.
- send and handle Binary data.

The client does not support connection state recovery, WebSocket `permessage-deflate`, or WebTransport.

## Connection, acknowledgements, and reconnects

- In both clients, `connect_confirmed(timeout)` waits for the requested namespace after sending `CONNECT`.
  It returns `Error::NamespaceRejected` for `CONNECT_ERROR` and `Error::NamespaceTimeout` if the confirmation deadline expires.
  The same confirmation deadline applies to each reconnect attempt. The blocking builder also offers
  `connect_raw_confirmed(timeout)` without a background polling thread or automatic reconnect.
  With `connect()`, a later `CONNECT_ERROR` for the target namespace is reported through the `error` callback and ends the connection without retrying.
- `on_with_ack` receives `Option<AckResponder>`: `None` if the server did not request an ACK. `send` consumes the handle
  and accepts JSON arguments or a single binary argument; dropping it sends nothing. The handle only works on the
  original connection. Outgoing `emit_with_ack` callbacks are released at timeout even on an idle connection,
  or when their connection closes; expiry does not invoke the callback.
- Zero-argument events arrive as an empty `Payload::Text`. A single binary argument arrives as `Payload::Binary`;
  mixed or nested binary arguments preserve their structure in `Payload::Text`, with binary values represented as
  `{"type":"Buffer","base64":"…"}`. Each incoming Socket.IO event or ACK allows at most 10 attachments,
  with a shared 15-second deadline to receive them.
- Transport loss follows `reconnect` (on by default), and server-initiated namespace disconnect follows
  `reconnect_on_disconnect` (off by default). The switches are independent; manual disconnect, namespace
  rejection, and packet-level framing errors such as too many attachments do not trigger reconnect.
- Dropping an async send future can prevent the first frame from being written, but cannot retract a committed frame.
  Cancelling the caller alone does not interrupt the remaining attachments of a binary packet.
  Async `disconnect().await` requests shutdown and waits for cleanup except when called from a callback of the
  same client; then it only requests shutdown.

<a name="async"></a>

## Async version
This library provides an ability for being executed in an asynchronous context using `tokio` as
the execution runtime.
The async API is still experimental.
The async `Client` and `ClientBuilder` support a similar interface to the sync version and live
in the `asynchronous` module. In order to enable the support, you need to enable the `async`
feature flag:
```toml
[dependencies]
rust_socketio = { git = "https://github.com/shenjackyuanjie/rust-socketio.git", tag = "v0.9.1", features = ["async"] }
futures-util = "0.3"
serde_json = "1"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

The following code shows the example above in async fashion:
``` rust
use futures_util::FutureExt;
use rust_socketio::{
    asynchronous::{Client, ClientBuilder},
    Payload,
};
use serde_json::json;
use std::time::Duration;

#[tokio::main]
async fn main() {
    // define a callback which is called when a payload is received
    // this callback gets the payload as well as an instance of the
    // socket to communicate with the server
    let callback = |payload: Payload, socket: Client| {
        async move {
            match payload {
                Payload::Text(values) => println!("Received: {:#?}", values),
                Payload::Binary(bin_data) => println!("Received bytes: {:#?}", bin_data),
            }
            socket
                .emit("test", json!({"got ack": true}))
                .await
                .expect("Server unreachable");
        }
        .boxed()
    };

    // Start a connection to the /admin namespace.
    let socket = ClientBuilder::new("http://localhost:4200/")
        .namespace("/admin")
        .on("test", callback)
        .on("error", |err, _| {
            async move { eprintln!("Error: {:#?}", err) }.boxed()
        })
        .connect()
        .await
        .expect("Connection failed");

    // emit to the "foo" event
    let json_payload = json!({"token": 123});
    socket
        .emit("foo", json_payload)
        .await
        .expect("Server unreachable");

    // The callback runs if the server acknowledges the event in time.
    let ack_callback = |message: Payload, _: Client| {
        async move {
            println!("Ack data: {:#?}", message);
        }
        .boxed()
    };

    let json_payload = json!({"myAckData": 123});
    // emit with an ack
    socket
        .emit_with_ack("test", json_payload, Duration::from_secs(2), ack_callback)
        .await
        .expect("Server unreachable");

    // Keep the connection open while you still expect events or acknowledgements.
    // When done: socket.disconnect().await.expect("Disconnect failed");
}
```

## Content of this repository

This repository contains a rust implementation of the socket.io protocol as well as the underlying engine.io protocol.

The details about the engine.io protocol can be found here:

* <https://github.com/socketio/engine.io-protocol>

The specification for the socket.io protocol here:

* <https://github.com/socketio/socket.io-protocol>

Looking at the component chart, the following parts are implemented (Source: https://socket.io/images/dependencies.jpg):

<img src="docs/res/dependencies.jpg" width="50%"/>

## Licence

[MIT](LICENSE)
