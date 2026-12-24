<div align="center">

# ⚡ Cacheman

### The Rust-native in-memory data server.

**Low-latency by design. Simple to run. Built to learn, measure, and evolve.**

[Documentation](docs/index.html) · [Quick start](#quick-start) · [Commands](#command-reference) · [Roadmap](#roadmap)

<br/>

![Rust](https://img.shields.io/badge/Rust-2021-orange?logo=rust)
![Tokio](https://img.shields.io/badge/runtime-Tokio-7F52FF)
![Protocol](https://img.shields.io/badge/protocol-RESP2%20subset-00A6A6)
![Status](https://img.shields.io/badge/status-experimental-orange)
![License](https://img.shields.io/badge/license-MIT-blue)

</div>

---

Cacheman is an experimental, asynchronous in-memory data server written in Rust. It exposes a Redis-style RESP2 subset over TCP and currently focuses on string values, expiration, append-only logging, basic eviction, and Pub/Sub.

It is designed as a foundation for a Redis-compatible system—not as a claim that full Redis compatibility has already been achieved.

> [!WARNING]
> **Experimental software. Do not use as a production Redis replacement.** The command set is incomplete, persistence durability has not been fully validated, and replication is currently a one-time Cacheman-native snapshot rather than continuous replication. Run it on loopback or a trusted network only.

## Why Cacheman?

- **Rust + Tokio:** asynchronous networking and a compact systems-level implementation.
- **Redis-style wire protocol:** connect with `redis-cli` for the supported command subset.
- **Useful primitives:** strings, integer counters, TTL, and Pub/Sub.
- **Persistence foundation:** append-only command logging and startup replay.
- **Operational basics:** optional TLS, shared-password authentication, structured logs, and basic `INFO` counters.
- **Readable codebase:** small modules intended to be extended and tested.

## Quick start

### Requirements

- Rust stable (edition 2021)
- Cargo
- Optional: `redis-cli`

### Build

```bash
git clone https://github.com/itshsvm/cacheman.git
cd cacheman
cargo build --release
```

### Run locally

```bash
cargo run --release
```

Default listener: `127.0.0.1:6380`  
Default AOF path: `data/cacheman.aof`

### Connect

```bash
redis-cli -p 6380
```

```redis
PING
SET greeting "hello from Cacheman"
GET greeting
INCR page:views
SET session:42 "active" EX 60
TTL session:42
INFO
```

Expected responses include `PONG`, `OK`, and integer/bulk-string replies. TTL values naturally decrease with time.

## Command reference

The table describes the intended surface of the current development build. Redis edge-case semantics and every optional argument are not guaranteed.

| Command | Current support | Purpose |
|---|---:|---|
| `PING [message]` | Yes | Health check / echo |
| `AUTH password` | Yes | Shared-password authentication when configured |
| `SET key value [EX seconds]` | Partial | Set a string, optionally with expiry |
| `GET key` | Yes | Read a string |
| `MGET key [key ...]` | Yes | Read multiple string keys |
| `MSET key value [key value ...]` | Yes | Set multiple string keys |
| `DEL key [key ...]` | Yes | Delete keys |
| `EXISTS key [key ...]` | Yes | Count existing keys |
| `INCR key` / `DECR key` | Yes | Increment/decrement integer string |
| `INCRBY key amount` / `DECRBY key amount` | Yes | Increment/decrement by an integer |
| `APPEND key value` | Yes | Append to a string |
| `EXPIRE key seconds` | Yes | Set a key expiry |
| `PERSIST key` | Yes | Remove a key expiry |
| `TTL key` | Yes | Remaining TTL (`-1` persistent, `-2` missing) |
| `KEYS pattern` | Partial | Lists live keys; pattern matching is not implemented |
| `PUBLISH channel message` | Yes | Publish to in-process subscribers |
| `SUBSCRIBE channel` | Partial | Subscribe; current connection enters subscriber mode |
| `INFO` | Partial | Basic server counters and memory/key estimates |
| `QUIT` | Yes | Close the client connection |

**Not implemented:** Redis hashes, lists, sets, sorted sets, streams, transactions (`MULTI`/`EXEC`), scripting, RESP3, `SCAN`, full Redis replication, Sentinel, and Redis Cluster.

## Configuration

Run `cargo run --release -- --help` for the authoritative options supported by the binary.

| Option | Default | Description |
|---|---|---|
| `--host` | `127.0.0.1` | Bind address |
| `--port` | `6380` | TCP port |
| `--aof` | `data/cacheman.aof` | Append-only file |
| `--max-memory-mb` | `64` | Approximate memory budget |
| `--password` | unset | Optional shared password |
| `--tls-cert` | unset | PEM certificate |
| `--tls-key` | unset | PEM private key |
| `--maintenance-seconds` | `5` | Expiration cleanup interval |
| `--replica-of` | unset | Upstream for one-time Cacheman snapshot |

Examples:

```bash
# Change listener port and memory budget
cargo run --release -- --port 6381 --max-memory-mb 256

# Set a password (avoid putting secrets in shell history in real deployments)
CACHEMAN_PASSWORD='use-a-long-random-secret' cargo run --release

# Enable TLS with your own certificate and private key
cargo run --release -- \
  --tls-cert config/server.crt \
  --tls-key config/server.key
```

## Architecture

```text
             Redis-style clients
          redis-cli / application SDKs
                      |
                 RESP2 subset
                      |
              Tokio TCP listener
                      |
              Command dispatcher
                 /         \
          In-memory store   Pub/Sub
          TTL + LRU         broadcast
                 |
            AOF append/replay
```

| Module | Responsibility |
|---|---|
| `protocol.rs` | RESP value types, parser, and encoder |
| `server.rs` | Listener, connection handling, command routing, TLS, replication snapshot |
| `store.rs` | In-memory values, TTL, memory accounting, eviction |
| `aof.rs` | Append-only log and startup replay |
| `config.rs` | CLI and environment configuration |

## Security

- The default bind address is loopback. Keep it unless remote access is necessary.
- Use TLS on untrusted networks.
- Use a long, unique password and restrict access to the AOF file.
- Authentication is a single shared password, not Redis ACL: there are no users, roles, or per-command permissions.
- Do not expose this experimental build directly to the public internet.
- Treat AOF files as sensitive data; they may contain application values in plaintext.

## Persistence and replication: current guarantees

The current AOF implementation appends RESP-encoded commands and replays supported records at startup. It does **not** yet provide configurable fsync guarantees, log checksums, compaction, or fully verified crash recovery. A successful write response should not be interpreted as a guarantee equivalent to a fully durable Redis deployment.

The `--replica-of` option performs an initial Cacheman-native snapshot transfer. It is **not** Redis replication, does not stream subsequent writes, and does not provide failover.

## Development

```bash
cargo fmt --check
cargo clippy --all-targets --all-features
cargo test
```

For a local manual smoke test:

```bash
cargo run --release
# In another terminal:
redis-cli -p 6380 PING
redis-cli -p 6380 SET demo 123
redis-cli -p 6380 INCR demo
redis-cli -p 6380 GET demo
```

Please include a reproducible test with every behavior or protocol change. Performance claims should include the machine, workload, concurrency, payload sizes, and percentile latency.

## Roadmap

- [x] Async TCP server and RESP2 subset
- [x] String commands, counters, TTL, and basic Pub/Sub
- [x] AOF append/replay foundation
- [x] Optional TLS and shared-password authentication
- [x] Basic server metrics and structured logging
- [ ] Harden parser limits, error handling, and connection lifecycle
- [ ] Define and test atomicity for multi-key commands
- [ ] Complete AOF durability policy, crash recovery, and compaction
- [ ] Add RDB snapshots and restore tests
- [ ] Implement Hash, List, Set, and Sorted Set data types
- [ ] Implement transactions and blocking commands
- [ ] Add continuous replication with offsets and resynchronization
- [ ] Add ACL, rate limiting, and Prometheus metrics
- [ ] Run Redis protocol compatibility and long-duration stress suites
- [ ] Publish reproducible benchmarks against Redis under identical workloads

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). Bug reports should include the Cacheman version, operating system, exact command sequence, expected behavior, actual behavior, and logs with secrets removed.

## License

Licensed under the MIT License. See [LICENSE](LICENSE).

<div align="center">

**Cacheman** · Built with Rust 🦀

*An ambitious cache engine, built one verified layer at a time.*

</div>
