.PHONY: build test-fast run-test-servers test-all clippy format checks pipeline

build:
	@cargo build --verbose --all-features

keys:
	@./ci/keygen.sh node-engine-io-secure 127.0.0.1

test-fast: keys
	@cargo test --verbose -p rust_engineio -p rust_socketio --lib -- packet::

run-test-servers:
	cd ci && docker build -t test_suite:latest . && cd ..
	docker run -d -p 127.0.0.1:4200:4200 -p 127.0.0.1:4201:4201 -p 127.0.0.1:4202:4202 -p 127.0.0.1:4203:4203 -p 127.0.0.1:4204:4204 -p 127.0.0.1:4205:4205 -p 127.0.0.1:4206:4206  --name socketio_test test_suite:latest

test-all: keys run-test-servers
	@cargo test --verbose --all-features
	# Test using the native-tls implementation since rustls overrides native-tls
	@cargo test --verbose --features async
	docker stop socketio_test

clippy:
	@cargo clippy --verbose --all-features

format:
	@cargo fmt --all -- --check

checks: build test-fast clippy format
	@echo "### Don't forget to add untracked files! ###"
	@git status
	@echo "### Awesome work! 😍 ###"""

pipeline: build test-all clippy format
	@echo "### Don't forget to add untracked files! ###"
	@git status
	@echo "### Awesome work! 😍 ###"""
