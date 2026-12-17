# How the CI pipelines are set up

This document explains how the CI pipeline is set up. Generally, the pipeline runs on every push to the `main` branch or on a pull request.
There are three different pipelines:

  *  Build and Codestyle: Tries to build the application and checks the code quality and formatting through `cargo clippy` and `cargo fmt`. 
     If you'd like to trigger this manually, run `make checks` in the project root.
  *  Build and test: Starts seven Engine.IO and Socket.IO fixtures in a Docker container, then runs the workspace tests against them. The fixtures cover:
      * Engine.IO polling, WebSocket upgrades and TLS (`wss://` and `https://`).
      * Socket.IO events, authentication, binary attachments, acknowledgements in both directions and reconnects.
  * Generate coverage: This action acts like the `Build and test` action, but generates a coverage report as well. Afterward the coverage report is uploaded to codecov.io.
    This action also collects the docker server logs and uploads them as an artifact.

# How to run the tests locally

To run the tests locally, simply use `cargo test`, or the various Make targets in the `Makefile`. For example
`make pipeline` runs all tests, but also `clippy` and `rustfmt`.

As some tests depend on a running engine.io/socket.io server, you will need to provide those locally, too. See the
sections below for multiple options to do this.

You will also need to create a self-signed certificate for the secure engine.io server. This can be done with the
helper script `./ci/keygen.sh localhost 127.0.0.1`. The test clients load `ci/cert/ca.crt` directly; no system-wide
certificate installation is needed.

## Running server processes manually via nodejs

From `ci/`, use Node.js 26.15.0 and install the locked dependencies (Socket.IO 4.8.4 and Engine.IO 6.6.13)
with the same command as the Docker build:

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

## Running server processes in a Docker container

As running all the node scripts manually is pretty tedious, you can also use a prepared docker container, which can be
built with the Dockerfile located in the `ci/` folder. Use LF line endings for `ci/start_test_server.sh`
when building a Linux image from a Windows checkout:

```
docker build -t test_suite:latest ci
```

Then you can run the container and forward all the needed ports with the following command:

```
docker run -d --name test_suite -p 4200:4200 -p 4201:4201 -p 4202:4202 -p 4203:4203 -p 4204:4204 -p 4205:4205 -p 4206:4206 test_suite:latest
```

The Docker container runs a shell script that starts the seven servers in the background and checks the main services.

## Using the Visual Studio Code devcontainer

If you are using Visual Studio Code, the easiest method to get up and running would be to simply use the devcontainer
prepared in the `.devcontainer/` directory. This will also launch the needed server processes and set up networking etc.
Please refer to the vscode [documentation](https://code.visualstudio.com/docs/remote/containers) for more information
on how to use devcontainers.

# Polling vs. Websockets

The underlying engine.io protocol provides two mechanisms for transporting: polling and websockets. In order to test both in the pipeline, the two servers are configured differently. The socket.io test suite always upgrades to websockets as fast as possible while one of the engine.io suites just uses long-polling, the other one uses websockets but is reachable via `https://` and `wss://`. This assures that both the websocket connection code and the long-polling code gets tested (as seen on codecov.io). Keep that in mind while expanding the tests.
