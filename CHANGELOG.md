# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog], and this project adheres to
[Semantic Versioning]. The file is auto-generated using [Conventional Commits].

[keep a changelog]: https://keepachangelog.com/en/1.0.0/
[semantic versioning]: https://semver.org/spec/v2.0.0.html
[conventional commits]: https://www.conventionalcommits.org/en/v1.0.0/

## Overview

* [0.9.2](#092) - _2026.12.26_
* [`0.9.1`](#091) - _2026.12.19_
* [`0.9.0`](#090) - _2026.12.18_
* [`0.8.1`](#081) - _2026.12.14_
* [`0.8.0`](#080) - _2026.12.14_
* [`0.7.0`](#070) - _2026.12.14_
* [`0.6.0`](#060) - _2024.04.16_
* [`0.5.0`](#050) - _2024.03.31_
* [`0.4.4`](#044) - _2023.11.18_
* [`0.4.3`](#043) - _2023.07.08_
* [`0.4.2`](#042) - _2023.06.25_
* [`0.4.1-alpha.2`](#041a2) - _2023.03.26_
* [`0.4.1-alpha.1`](#041a1) - _2023.01.15_
* [`0.4.1`](#041) - _2023.01.15_
* [`0.4.0`](#040) - _2022.10.20_
* [`0.3.1`](#031) - _2022.03.19_
* [`0.3.0`](#030) - _2021.12.16_
* [`0.3.0-alpha.3`](#030a3) - _2021.12.04_
* [`0.3.0-alpha.2`](#030a2) - _2021.10.14_
* [`0.3.0-alpha.1`](#030a1) - _2021.09.20_
* [`0.2.4`](#024) - _2021.05.25_
* [`0.2.3`](#023) - _2021.05.24_
* [`0.2.2`](#022) - _2021.05.13_
* [`0.2.1`](#021) - _2021.04.27_
* [`0.2.0`](#020) – _2021.03.13_
* [`0.1.1`](#011) – _2021.01.10_
* [`0.1.0`](#010) – _2021.01.05_

## <a name="092">[0.9.2] - _WebSocket receive limits and dependency refresh_ </a>

_2026.12.26_

### Added

- 更新运行时依赖，并让异步 WebSocket 接收上限在同步/异步构建器中保持一致；构造器的复杂参数仅作为内部实现细节保留。
- 异步 Engine.IO 和 Socket.IO 的 `ClientBuilder::max_websocket_receive_bytes` 可显式限制 WebSocket 单帧和完整消息的接收字节数，适用于 `ws://` 和 `wss://`。未设置时保留当前默认行为，不影响同步客户端或 polling。

## <a name="091">[0.9.1] - _Binary attachment uploads and transport reliability_ </a>

_2026.12.19_

### Added

- 异步 `Client::emit_with_binary_attachment_and_ack` 支持一个顶层原生二进制附件，前后可带普通 JSON 参数，并沿用既有 ACK、写入期限和断链清理。适用于参数顺序为 `uploadFile(fileHash, offset, Buffer, chunkHash, callback)` 的分块上传；不自动拆块或重试，原有发送 API 与回执形状不变。

### Fixed

- 同步和异步 Engine.IO polling GET 按实际合并的响应体字节数限制单次读取，默认 64 MiB；
  超限返回 `Error::PollingResponseTooLarge`，限内仍收齐后解包。该值不是 Engine.IO 协议默认值；
  可用 Engine.IO 或 Socket.IO 的 `ClientBuilder::max_polling_response_bytes` 按正常业务尺寸调整，
  polling 握手、传输回退和重连沿用该设置。
- 同步和异步 Engine.IO 统一计算心跳期限，保留正常协商的 `pingInterval + pingTimeout`，并避免计时溢出或期限超出运行时的可表示范围。
- 同步和异步 Engine.IO polling GET 在读取响应体前检查 HTTP 状态：非 2xx 响应返回保留状态码的 `Error::IncompleteHttp`，成功响应仍读取完整响应体后解包。
- 同步 Engine.IO 读到传输终止错误后不再重复返回错误；迭代结束且只通知一次关闭。调用方自己的读取期限不关闭连接。
- Docker 测试夹具在宿主机上仅发布到 IPv4 回环地址；容器间使用各自的内部测试网络。
- GitHub 工作流声明只读仓库权限，固定外部 Action 提交并禁用 checkout 凭证持久化；移除基准测试的评论触发与令牌转交，改为手动运行冒烟检查。
- 同步 Engine.IO HTTP polling 按连接串行提交业务包和自动 Pong；等待前一笔 POST 完成计入写入期限，GET 长轮询仍可独立进行。

### Documentation

- 说明同步/异步客户端重连的次数限制与退避时间窗口彼此独立；注明毫秒单位、抖动与首轮行为差异，不扩展默认重连预算。

## <a name="090">[0.9.0] - _Namespace confirmation and bidirectional acknowledgements_ </a>

_2026.12.18_

### Added

- 新增同步与异步 `ClientBuilder::connect_confirmed(timeout)` 和同步
  `connect_raw_confirmed(timeout)`。期限从发出 CONNECT 后开始，在目标命名空间拒绝或等待
  超时时分别返回 `Error::NamespaceRejected` 和 `Error::NamespaceTimeout`。使用确认式连接时，
  每次自动重连也等待确认；既有 `connect` 仍在发出 CONNECT 后返回。
- 同步与异步 `ClientBuilder::on_with_ack` 可响应服务端发出且要求 ACK 的事件。回调收到的
  `AckResponder` 只对原连接有效，发送时消耗句柄，支持 JSON 参数或单个二进制参数；丢弃句柄不发送响应。
  `on` 和 `emit` 的用法不变。

### Fixed

- 同步与异步客户端按事件名分发零参数事件。`authFailed` 等具名回调和 `on_any`
  现在收到空 `Payload::Text`，不再把事件名误交给 `message`；带参数的 `message` 不变。
- 异步 `Client::disconnect().await` 先停止接收、在途重连和退避，再在一秒内尽力通知服务端。
  从客户端回调外调用时会等待任务退出并释放待确认的 ACK；从同一客户端的回调内调用时只请求停止，
  不等待自己。尚未完成的异步回调可能在停止时被取消。
  等待中的发送或关闭 future 即使暂停轮询，也不会阻塞其他调用方完成关闭；驱动异常退出也会收尾。
- 异步客户端会在实际写入首帧前再次检查取消，避免心跳持有传输写锁时取消的请求迟发。
  仅取消调用方不会截断首帧已写入的二进制请求。
  若主动关闭中止了已开始的二进制请求，只尝试关闭 Engine.IO，不再插入 Socket.IO 关闭帧。
- 异步传输写入（含 WebSocket 写入、首个 Pong 和 Socket.IO 命名空间 CONNECT 的发送）
  受到 15 秒超时限制。
- 同步与异步客户端收到目标命名空间的 CONNECT_ERROR 后都停止收包、清除待确认的 ACK，
  不再自动重试该拒绝。已运行的客户端通过 `error` 通知拒绝，包括确认式重连被拒绝时。
- 同步与异步客户端按占位符重建二进制事件和 ACK 的全部参数，ACK 回调仅执行一次。
  单个纯二进制参数仍是 `Payload::Binary`；混合或嵌套参数是 `Payload::Text`，
  其中二进制值为 `{"type":"Buffer","base64":"…"}`。
- 二进制附件共用 15 秒接收期限；心跳不重置期限，普通文本帧不再被误收为附件。
  缺附件或组包中断时结束该连接。两个客户端都不会因附件数量超限等 Socket.IO 帧格式错误
  触发自动重连；附件接收超时按传输失败处理。Engine.IO 保留 WebSocket 原生二进制帧的 `MessageBinary` 类型。
- 二进制报文的占位符须与附件一一对应，避免重复展开同一附件。已收齐附件但占位符有误的
  ACK 触发 `error`，不会中止后续事件分发。
- 同步发送失败后不再复用可能只写入部分报文的连接。收到命名空间断开时，重连前释放旧代
  ACK 并关闭底层连接。
- Engine.IO WebSocket 文本写入在本地拒绝无效 UTF-8 时会返回错误，但保留连接。

### Changed

- `rust_engineio` 和 `rust_socketio` 迁移到 Rust 2024 edition，最低 Rust 版本由 1.88 提高到 1.95；
  CI 在该版本上检查全部目标及特性，以覆盖需要 Rust 1.93.1 的测试依赖。
- 每条入站 Socket.IO 二进制报文最多接收 10 个附件，与 Socket.IO 4.8.4 默认解析器一致。
- 同步客户端与异步客户端一致：`reconnect` 控制传输失败后的重连，
  `reconnect_on_disconnect` 单独控制服务端主动断开命名空间后的重连。
- 同步与异步客户端在 ACK 到期时释放待确认的回调，即使连接没有业务流量。
  即使异步写入已完成，调用方在取走发送结果前丢弃 future 也会撤销尚未交付的 ACK。
  最后一个同步 `RawClient` 释放时，回收线程不再独自持有未到期的 ACK 回调。
- CI 测试服务统一使用 Node.js 26.15.0、Socket.IO 4.8.4 和 Engine.IO 6.6.13。
  七个服务共用 `ci/` 下唯一的 npm 项目，由提交的锁文件复现依赖，不再保留旧版服务矩阵。
  Docker 仍使用基础镜像随附的 npm / npx 11.21.3；本地也验证了 npm / npx 12.2.3。
- 更新 `Cargo.lock` 中兼容的 Rust 传递依赖。测试、基准和示例改用 rustls 自带的 PEM 证书解析，
  移除已停止维护的 `rustls-pemfile` 依赖。
- 更新 Git 标签安装示例、公开 API 文档和本地测试指南，区分此 fork 的发布与上游 crates.io 版本。

### Known limitations

- 尚不支持 Socket.IO 连接状态恢复（`pid` / offset）、WebSocket `permessage-deflate` 与 WebTransport。

## <a name="081">[0.8.1] - _Protocol framing, reconnect state machine and ACK lifetime_ </a>

_2026.12.14_

- The synchronous `RawClient` now emits `Event::Close` (`CloseReason::TransportClose`) exactly once
  when the transport closes without a prior `Disconnect` packet, matching the async client. Explicit
  client- and server-initiated disconnects keep their own reasons and are not followed by a second
  notification.
- The sync iterator integration test now asserts the "iterator ends on close" contract directly
  instead of relying on thread timing.
- WebSocket frames are no longer decoded as polling batches. A WebSocket frame carries exactly one
  Engine.IO packet, so `0x1e` bytes inside a binary frame are data, not separators; previously an
  attachment containing `0x1e` was silently truncated. Polling still splits on the separator.
- The synchronous auto-reconnecting client now decides from the recorded close reason: `io client
  disconnect` never reconnects, `io server disconnect` follows `reconnect_on_disconnect`, and
  `transport close` follows `reconnect`. Before, a transport failure was detected only through
  `IncompleteResponseFromEngineIo` and every restart closed the old connection with
  `IOClientDisconnect`, losing the real reason.
- Opening a connection is bounded by `rust_engineio::DEFAULT_CONNECT_TIMEOUT` (15s per step): the
  TCP/TLS handshake, the async Engine.IO handshake read, the WebSocket upgrade (probe write, reply
  and upgrade write together) are bounded, and the polling `POST` carries a request timeout too, so
  a server that accepts and never answers can no longer hang the caller. The async paths report
  `Error::OpenTimeout`; the blocking `POST` surfaces the underlying `reqwest` timeout error. The
  blocking handshake uses the same limit instead of the old 45s poll timeout.
- The handshake now decodes the first packet with the transport's own framing rule and rejects a
  first packet that is not `Open`. Decoding the whole polling body as one JSON document failed with
  a trailing-data error whenever the server batched another packet with the handshake.
- A zero-length WebSocket binary frame maps to an empty `Message` packet instead of being rejected as
  an incomplete packet, and the async packet stream skips empty responses the way the blocking
  client already did.
- The synchronous reconnect decision no longer loses the manual-stop intent: `RawClient::disconnect`
  records `io client disconnect` before touching the network, a `Disconnect` packet for this
  namespace ends the current poll round, parse errors no longer count as a transport close, and a
  reconnect that is disabled, out of attempts or out of backoff budget returns `ReconnectFailed`
  instead of letting the poll thread spin on the old client. The async driver stops the same way
  when its reconnect loop gives up.
- Outstanding ACKs are reclaimed in both clients: an ACK whose `emit` failed is removed right away,
  expired entries are pruned whenever the table is touched (previously they stayed until the same id
  was acked), and the table is dropped when the connection ends (replaced connection, manual stop,
  or a reconnect loop that gave up) so callbacks are neither inherited by the next connection nor
  kept alive through the closure they capture. Registering and sending an ACK now happen under the
  same socket lock generation (lock order `socket -> acks`), and the blocking client no longer holds
  the ACK table across the blocking send.
- Ack expiry is still judged when the response is handled, not when it arrived: a response that was
  in flight may be ignored, and an expired entry is reclaimed lazily instead of through a timer. The
  official client fires an error callback from a timer instead; this crate stays silent, as before.

- Packets batched with the handshake response in the same polling body are no longer dropped: the
  builder keeps them and the socket dispatches them first, in order, before reading the transport.
  The `Open` check now lives in `HandshakePacket::try_from`, so both clients reject a non-`Open`
  first packet the same way.
- A message with only its packet header (`4`) is now a valid empty `Message` on both transports,
  matching what the encoder already produced for empty messages; a truly zero-byte fragment is
  still rejected. The async stream no longer reports an incomplete packet for a fresh frame.
- Reconnect budgeting is per failure instead of process-wide: each drop gets its own exponential
  backoff window, so a connection that ran for hours still gets a full window on the first drop.
  Attempts are counted in `u32` (a 255 limit no longer risks overflow), and `disconnect()` cancels
  an in-flight or backing-off reconnect in both clients by re-checking the stop flag while holding
  the write lock that publishes the new connection.
  A reconnect still counts as successful once the new transport is up and the namespace `CONNECT`
  has been sent, not when the server answers it: a server that accepts and then immediately drops
  the client starts a fresh window each time, exactly like the official client. The limit is a
  per-failure-window limit, not a lifetime cap.
- Calling `disconnect()` from inside an event callback no longer deadlocks on the callback table:
  the close reason is recorded first, the notification is deferred to the poll thread, and the
  async driver copies the disconnect reason out of its lock before running the close callback.
- `Engine.IO` `connect()` rolls `connected` back when the first `Pong` cannot be sent and only fires
  `on_open` afterwards, while `disconnect()` always clears local state even if the close packet
  fails. An attachment stream that ends early now reports a transport close instead of a malformed
  packet, so the reconnect decision sees the truth.

### Known limitations

The limitations below apply to the 0.8.1 release.

- An ACK that was already read but not yet handed to its callback can still be dropped when the
  connection ends in the same instant (`handle_ack` vs `clear_acks`); the crate has no way to tell
  "already received" from "never received".
- Attachment collection has no deadline of its own: as long as the server keeps sending heartbeats,
  a connection that never delivers the announced attachments keeps the poll loop busy. The engine
  ping timeout still catches a dead link.
- A blocking WebSocket write has no timeout of its own; a peer that stops reading can make
  `disconnect()` wait for backpressure.
- The 15s deadline covers the blocking handshake, the async handshake read, the WebSocket upgrade
  probe and the polling `POST`; the first `Pong` and the namespace `CONNECT` writes still rely on
  the socket write itself, which has no deadline.
- `reconnect(false)` turns reconnection off. In the blocking client it also overrides
  `reconnect_on_disconnect(true)`; in the async client a server-initiated namespace disconnect is
  gated by `reconnect_on_disconnect` alone. The two switches are not one rule across clients.

## <a name="080">[0.8.0] - _Shared protocol decisions and behaviour parity_ </a>

_2026.12.14_

### Breaking

- Remove the deprecated `Payload::String` variant. `Payload::from(String)`/`From<&str>` already
  produce `Payload::Text` and keep the "parse as JSON when possible" behaviour, so string payloads
  still work; only the enum variant and its hand-written JSON encoding are gone.
- Remove the `SocketBuilder`/`Socket` aliases deprecated since `0.3.0-alpha-2`; use
  `ClientBuilder`/`RawClient`.
- `rust_engineio::TlsConfig` is now a documented public re-export, and `rust_socketio::TlsConfig`
  re-exports it, so both crates expose one name for the TLS configuration type.
- `rust_socketio` re-exports the auto-reconnecting `Client` at the crate root.

### Fixed

- Async polling now reads a whole HTTP response body before decoding and re-reads the shared base
  URL for every request, so chunked bodies and `set_base_url` behave like the blocking transport.
- Sync and async attachment collection share one state machine: a connection that closes before
  all attachments arrive now returns `IncompletePacket` in both, instead of panicking in async.
- Sync ACK ids are allocated monotonically (like the async client) instead of `random_range(0..999)`,
  which collided at ~71% probability with 50 outstanding requests; the `rand` dependency is gone.
- Sync client no longer panics on an unexpected `Open`/`Pong` packet, and an invalid opening header
  now surfaces as an error instead of an `unwrap` panic.
- `Error::is_already_closed()` on both crates gives a typed check for a closed WebSocket instead of
  matching on the `Display` text.
- The internal synchronous poll loop ends when the Engine.IO connection closes instead of spinning on
  `StoppedEngineIoSocket` forever (the iterator is crate-private, so this is not an API break).
- WebSocket frame conversion is shared between the async reader and the `Stream` impl.

## <a name="070">[0.7.0] - _Dependency refresh and leaner dependency tree_ </a>

_2026.12.14_

- Update the direct dependencies to their current releases and re-resolve the lockfile:
  `serde` 1.0.230, `serde_json` 1.0.157, `http` 1.6, `tokio` 1.54.2, `url` 2.5.9,
  `rustls` 0.23.49 and `rand` 0.10.5 (`reqwest` 0.13.5 and `tokio-tungstenite` 0.30 are unchanged).
- Declare `rust-version = "1.88"` in both manifests. That lower bound comes from the resolved
  `url` → `idna` → `idna_adapter`/`icu_*` chain (1.86/1.88); running this test suite needs 1.93.1
  because of `serial_test`.
- Keep building rustls client configurations through the process-default `CryptoProvider`
  (annotated with `#[allow(deprecated)]`) instead of naming a provider in the helper code, after
  rustls 0.23.49 deprecated `ClientConfig::builder()`. Note that the rustls feature paths already
  pull `aws-lc-rs` in through `reqwest`. For the same reason `allocate_ack_id` keeps the
  deprecated `Atomic::fetch_update`: its rename to `try_update` is only stable since Rust 1.95.
- Refresh the install snippets in the crate docs and READMEs to `0.7`.
- Note for users coming from `0.6.0`, which this fork now ships for the first time:
  - A TLS backend has to be selected explicitly when default features are disabled, and both
    backends enabled at once is a compile error (see `socketio`/`engineio` feature lists).
  - The `close` callback now receives the disconnect reason (`CloseReason`) as its payload.
  - Async ACK ids are allocated without collisions under concurrent emits.
- Remove the `adler32` dependency from both crates (Socket.IO never used it). The `t`
  cache-buster query parameter is now a plain millisecond timestamp instead of an adler32 hash of
  the formatted `SystemTime` debug output.
- Remove the direct `tungstenite` dependency and use the re-export from `tokio-tungstenite`.
- Replace the `lazy_static` dev-dependency used by the benchmarks with `std::sync::LazyLock`.

## <a name="060">[0.6.0] - _Multi-payload fix and http 1.0_ </a>

_2024.04.16_

- Fix issues with processing multi-payload messages ([#392](https://github.com/1c3t3a/rust-socketio/pull/392)).
  Credits to shenjackyuanjie@.
- Bump http to 1.0 and all dependencies that use http to a version that also uses http 1.0 ([#418](https://github.com/1c3t3a/rust-socketio/pull/418)).
  Bumping those dependencies makes this a breaking change.

## <a name="050">[0.5.0] - _Packed with changes!_ </a>

_2024.03.31_

- Support multiple arguments to the payload through a new Payload variant called
  `Text` that holds a JSON value ([#384](https://github.com/1c3t3a/rust-socketio/pull/384)).
  Credits to ctrlaltf24@ and SalahaldinBilal@!
  Please note: This is a breaking change: `Payload::String` is deprecated and will be removed soon.
- Async reconnections: Support for automatic reconnection in the async version of the crate!
  ([#400](https://github.com/1c3t3a/rust-socketio/pull/400)). Credits to rageshkrishna@.
- Add an `on_reconnect` callback that allows to change the connection configuration
  ([#405](https://github.com/1c3t3a/rust-socketio/pull/405)). Credits to rageshkrishna@.
- Fix bug that ignored the ping interval ([#359](https://github.com/1c3t3a/rust-socketio/pull/359)).
  Credits to sirkrypt0@. This is a breaking change that removes the engine.io's stream impl.
  It is however replaced by a method called `as_stream` on the engine.io socket.
- Add macros `async_callback` and `async_any_callback` for async callbacks ([#399](https://github.com/1c3t3a/rust-socketio/pull/399)).
  Credits to shenjackyuanjie@.

## <a name="044">[0.4.4] - _Bump dependencies_ </a>

_2023.11.18_

- Bump tungstenite version to v0.20.1 (avoiding security vulnerability) [#368](https://github.com/1c3t3a/rust-socketio/pull/368)
- Updating other dependencies


## <a name="043">[0.4.3] - _Bugfix!_ </a>

_2023.07.08_

- Fix of [#323](https://github.com/1c3t3a/rust-socketio/issues/323)
- Marking the async feature optional

## <a name="042">[0.4.2] - _Stabilizing the async interface!_ </a>

_2023.06.25_

- Fix "Error while parsing an incomplete packet socketio" on first heartbeat killing the connection async client
([#311](https://github.com/1c3t3a/rust-socketio/issues/311)). Credits to [@sirkrypt0](https://github.com/sirkrypt0)
- Fix allow awaiting async callbacks ([#313](https://github.com/1c3t3a/rust-socketio/issues/313)). Credits to [@felix-gohla](https://github.com/felix-gohla)
- Various performance improvements especially in packet parsing. Credits to [@MaxOhn](https://github.com/MaxOhn)
- API for setting the reconnect URL on a connected client ([#251](https://github.com/1c3t3a/rust-socketio/issues/251)).
Credits to [@tyilo](https://github.com/tyilo)

## <a name="041a2">[0.4.1-alpha.2] - _Async socket.io fixes_ </a>

_2023.03.26_

- Add `on_any` method for async `ClientBuilder`. This adds the capability to
  react to all incoming events (custom and otherwise).
- Add `auth` option to async `ClientBuilder`. This allows for specifying JSON
  data that is sent with the first open packet, which is commonly used for
  authentication.
- Bump dependencies and remove calls to deprecated library functions.

## <a name="041a1">[0.4.1-alpha.1] - _Async socket.io version_ </a>

_2023.01.15_

- Add an async socket.io interface under the `async` feature flag, relevant PR: [#180](https://github.com/1c3t3a/rust-socketio/pull/180).
- See example code under `socketio/examples/async.rs` and in the `async` section of the README.

## <a name="041">[0.4.1] - _Minor enhancements_ </a>

_2023.01.05_

- As of [#264](https://github.com/1c3t3a/rust-socketio/pull/264), the callbacks
  are now allowed to be `?Sync`.
- As of [#265](https://github.com/1c3t3a/rust-socketio/pull/265), the `Payload`
  type now implements `AsRef<u8>`.

## <a name="040">[0.4.0] - _Bugfixes and Reconnection feature_ </a>

_2022.10.20_

### Changes
- Fix [#214](https://github.com/1c3t3a/rust-socketio/issues/214).
- Fix [#215](https://github.com/1c3t3a/rust-socketio/issues/215).
- Fix [#219](https://github.com/1c3t3a/rust-socketio/issues/219).
- Fix [#221](https://github.com/1c3t3a/rust-socketio/issues/221).
- Fix [#222](https://github.com/1c3t3a/rust-socketio/issues/222).
- BREAKING: The default Client returned by the builder will automatically reconnect to the server unless stopped manually.
  The new `ReconnectClient` encapsulates this behaviour.

Special thanks to [@SSebo](https://github.com/SSebo) for his major contribution to this release.

## <a name="031">[0.3.1] - _Bugfix_ </a>

_2022.03.19_

### Changes
- Fixes regarding [#166](https://github.com/1c3t3a/rust-socketio/issues/166).

## <a name="030">[0.3.0] - _Stabilize alpha version_ </a>

_2021.12.16_

### Changes
- Stabilized alpha features.
- Fixes regarding [#133](https://github.com/1c3t3a/rust-socketio/issues/133).

## <a name="030a3">[0.3.0-alpha.3] - _Bugfixes_ </a>

_2021.12.04_

### Changes

- fix a bug that resulted in a blocking `emit` method (see [#133](https://github.com/1c3t3a/rust-socketio/issues/133)).
- Bump dependencies.

## <a name="030a2">[0.3.0-alpha.2] - _Further refactoring_ </a>

_2021.10.14_

### Changes

* Rename `Socket` to `Client` and `SocketBuilder` to `ClientBuilder`
* Removed headermap from pub use, internal type only

* Deprecations:
    * crate::payload (use crate::Payload instead)
    * crate::error (use crate::Error instead)
    * crate::event (use crate::Event instead)

## <a name="030a1">[0.3.0-alpha.1] - _Refactoring_ </a>

_2021.09.20_

### Changes

* Refactored Errors
    * Renamed EmptyPacket to EmptyPacket()
    * Renamed IncompletePacket to IncompletePacket()
    * Renamed InvalidPacket to InvalidPacket()
    * Renamed Utf8Error to InvalidUtf8()
    * Renamed Base64Error to InvalidBase64
    * Renamed InvalidUrl to InvalidUrlScheme
    * Renamed ReqwestError to IncompleteResponseFromReqwest
    * Renamed HttpError to IncompleteHttp
    * Renamed HandshakeError to InvalidHandshake
    * Renamed ~ActionBeforeOpen to IllegalActionBeforeOpen()~
    * Renamed DidNotReceiveProperAck to MissingAck
    * Renamed PoisonedLockError to InvalidPoisonedLock
    * Renamed FromWebsocketError to IncompleteResponseFromWebsocket
    * Renamed FromWebsocketParseError to InvalidWebsocketURL
    * Renamed FromIoError to IncompleteIo
    * New error type InvalidUrl(UrlParseError)
    * New error type InvalidInteger(ParseIntError)
    * New error type IncompleteResponseFromEngineIo(rust_engineio::Error)
    * New error type InvalidAttachmentPacketType(u8)
    * Removed EmptyPacket
* Refactored Packet
    * Renamed encode to From<&Packet>
    * Renamed decode to TryFrom<&Bytes>
    * Renamed attachments to attachments_count
    * New struct member attachments: Option<Vec<Bytes>>
* Refactor PacketId
    * Renamed u8_to_packet_id to TryFrom<u8> for PacketId
* Refactored SocketBuilder
    * Renamed set_namespace to namespace
    * Renamed set_tls_config to tls_config
    * Renamed set_opening_header to opening_header
    * namespace returns Self rather than Result<Self>
    * opening_header accepts a Into<HeaderValue> rather than HeaderValue
* Allows for pure websocket connections
* Refactor EngineIO module

## <a name="024">[0.2.4] - _Bugfixes_ </a>

_2021.05.25_

### Changes

* Fixed a bug that prevented the client from receiving data for a message event issued on the server.

## <a name="023">[0.2.3] - _Disconnect methods on the Socket struct_ </a>

_2021.05.24_

### Changes

* Added a `disconnect` method to the `Socket` struct as requested in [#43](https://github.com/1c3t3a/rust-socketio/issues/43).

## <a name="022">[0.2.2] - _Safe websockets and custom headers_ </a>

_2021.05.13_

### Changes

* Added websocket communication over TLS when either `wss`, or `https` are specified in the URL.
* Added the ability to configure the TLS connection by providing an own `TLSConnector`.
* Added the ability to set custom headers as requested in [#35](https://github.com/1c3t3a/rust-socketio/issues/35).

## <a name="021">[0.2.1] - _Bugfixes_ </a>

_2021.04.27_

### Changes

* Corrected memory ordering issues which might have become an issue on certain platforms.
* Added this CHANGELOG to keep track of all changes.
* Small stylistic changes to the codebase in general.

## <a name="020">[0.2.0] - _Fully implemented the socket.io protocol 🎉_ </a>

_2021.03.13_


### Changes

* Moved from async rust to sync rust.
* Implemented the missing protocol features.
    * Websocket as a transport layer.
    * Binary payload.
* Added a `SocketBuilder` class to easily configure a connected client.
* Added a new `Payload` type to manage the binary and string payload.


## <a name="011">[0.1.1] - _Update to tokio 1.0_</a>

_2021.01.10_

### Changes

* Bumped `tokio` to version `1.0.*`, and therefore reqwest to `0.11.*`.
* Removed all `unsafe` code.

## <a name="010">[0.1.0] - _First release of rust-socketio 🎉_</a>

_2021.01.05_

* First version of the library written in async rust. The features included:
    * connecting to a server.
    * register callbacks for the following event types:
        * open, close, error, message
    * custom events like "foo", "on_payment", etc.
    * send json-data to the server (recommended to use serde_json as it provides safe handling of json data).
    * send json-data to the server and receive an ack with a possible message.
