# How the CI pipelines are set up

This document explains how the CI pipeline is set up. Generally, the pipeline runs on every push to the `main` branch or on a pull request.
The main build, test, and coverage workflows are:

  * Build and code style: Builds the workspace, checks each TLS backend configuration, runs `cargo clippy`, and checks formatting with `cargo fmt`.
    It also checks all workspace targets and features on Rust 1.95.0, the minimum supported Rust version.
    The other jobs use the current stable Rust toolchain.
    For local build, lint, formatting, and packet tests, run `make checks` in the repository root.
  *  Build and test: Starts seven Engine.IO and Socket.IO fixtures in a Docker container, then runs the workspace tests against them. The fixtures cover:
      * Engine.IO polling, WebSocket upgrades and TLS (`wss://` and `https://`).
      * Socket.IO events, authentication, binary attachments, acknowledgements in both directions and reconnects.
  * Generate coverage: This action acts like the `Build and test` action, but generates a coverage report as well. Afterward the coverage report is uploaded to codecov.io.
    This action also collects the docker server logs and uploads them as an artifact.

# How to run the tests locally

Run the commands from the repository root unless noted otherwise. `make test-all` builds and starts the Docker
fixtures and runs the two test configurations; `make pipeline` also builds, lints, and checks formatting.

As some tests depend on a running engine.io/socket.io server, you will need to provide those locally, too. See the
sections below for multiple options to do this.

Before starting the fixtures manually or building the Docker or Dev Container images, run `make keys`
from the repository root. This uses `./ci/keygen.sh node-engine-io-secure 127.0.0.1` to generate the test
certificates in `ci/cert/`; the certificate also covers `localhost`. The test clients load `ci/cert/ca.crt`
directly, so the host does not need a system-wide certificate installation.

## Running server processes manually via nodejs

The fixtures share one npm project in `ci/`: [`package.json`](package.json) specifies Socket.IO 4.8.4
and Engine.IO 6.6.13; [`package-lock.json`](package-lock.json) also pins transitive dependencies.
The [Dockerfile](Dockerfile) uses `node:26.15.0` without replacing its bundled npm and npx (11.21.3).
The fixtures have also been verified locally using npm and npx 12.2.3 with Node.js 26.15.0.
Install the locked dependencies from `ci/` with:

```
npm ci --ignore-scripts --no-audit --no-fund
```

Then run each of the seven services in a separate terminal from `ci/`:

```
node engine-io.js
node engine-io-polling.js
node engine-io-secure.js
node socket-io.js
node socket-io-auth.js
node socket-io-restart.js
node socket-io-restart-url-auth.js
```

If you'd like to see debug log as well, export this environment variable beforehand:

```
export DEBUG=*
```

With the fixtures running, run both test configurations from the repository root:

```
cargo test --workspace --all-features
cargo test --workspace --features rust_socketio/async
```

The first configuration uses rustls; the second uses native TLS. These test the same server versions.

## Running server processes in a Docker container

As running all the node scripts manually is pretty tedious, you can also use a prepared docker container, which can be
built with the Dockerfile located in the `ci/` folder. Use LF line endings for `ci/start_test_server.sh`
when building a Linux image from a Windows checkout:

```
docker build -t test_suite:latest ci
```

Run the container with host ports restricted to IPv4 loopback: the fixtures are for local tests, not network access.
The dev container uses its private service network for inter-container connections.

```
docker run -d --name test_suite -p 127.0.0.1:4200:4200 -p 127.0.0.1:4201:4201 -p 127.0.0.1:4202:4202 -p 127.0.0.1:4203:4203 -p 127.0.0.1:4204:4204 -p 127.0.0.1:4205:4205 -p 127.0.0.1:4206:4206 test_suite:latest
```

The Docker container starts the seven servers in the background. Remove the container when finished with
`docker rm -f test_suite`.

## Using the Visual Studio Code devcontainer

If you are using Visual Studio Code, the easiest method to get up and running would be to simply use the devcontainer
prepared in the `.devcontainer/` directory. This will also launch the needed server processes and set up networking etc.
See the VS Code [documentation](https://code.visualstudio.com/docs/devcontainers/containers) for more information
on how to use devcontainers.

# Polling vs. Websockets

The underlying engine.io protocol provides two mechanisms for transporting: polling and websockets. In order to test both in the pipeline, the two servers are configured differently. The socket.io test suite always upgrades to websockets as fast as possible while one of the engine.io suites just uses long-polling, the other one uses websockets but is reachable via `https://` and `wss://`. This assures that both the websocket connection code and the long-polling code gets tested (as seen on codecov.io). Keep that in mind while expanding the tests.
