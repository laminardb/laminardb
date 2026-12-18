# Contributing to LaminarDB

Thank you for contributing. Bug fixes, new connectors, tests and documentation corrections are all welcome.

This guide takes you from a fresh clone to a working build and the checks CI runs.

## Quick Setup

You need:

- **Rust stable**, 1.95 or newer (the repository pins the stable toolchain);
- **CMake** and a **C and C++ compiler**: the default build compiles librdkafka for the Kafka connector, and the `fix` and `fpml` features compile QuickFIX and libxml2;
- **Perl** and **make**: the default build compiles OpenSSL from source for the Kafka client.

You do not need `protoc`: the protobuf compiler used for cluster and remote-process code is vendored. The IBM MQ connector needs no IBM software to build; the IBM MQ client library is loaded at run time.

On Debian or Ubuntu, `sudo apt-get install build-essential cmake perl` covers these. On macOS, install the Xcode command-line tools and `brew install cmake`. On Windows, use the MSVC build tools, CMake and Strawberry Perl.

```bash
git clone https://github.com/laminardb/laminardb.git
cd laminardb
cargo build
cargo test --all --lib
cargo clippy --all -- -D warnings
```

If these pass, your build environment is complete.

### Optional system libraries (Linux only)

The default build needs no system libraries beyond the tools above: librdkafka, OpenSSL and zstd are compiled from source. On Linux, `--no-default-features` builds that turn on `websocket` without `kafka` link the system OpenSSL, so they need its headers:

```bash
sudo apt-get install pkg-config libssl-dev
```

## How the project is organised

LaminarDB is a Rust workspace with six crates:

| Crate | What it does |
|-------|-------------|
| **laminar-core** | The engine core: operators, window assigners, streaming channels (crossfire), the checkpoint barrier protocol, lookup tables, event time and watermarks, structured error codes, checkpoint manifests, object-store checkpoint persistence, cluster authority and shuffle. |
| **laminar-sql** | SQL parser with streaming extensions (EMIT, watermarks, windows and bounded joins), query planner, DataFusion integration, custom UDFs and the streaming physical optimiser. |
| **laminar-connectors** | All external connectors: Kafka, PostgreSQL CDC and sink, MongoDB CDC and sink, Delta Lake, Iceberg, NATS, RabbitMQ, IBM MQ, FIX, WebSocket, OpenTelemetry (OTLP/gRPC), files, the generator source, and PostgreSQL, MongoDB and Parquet lookups. Also the schema framework, the formats (including FpML) and the serialisation layer. |
| **laminar-db** | The main entry point. It ties everything together: the `StreamingCoordinator` pipeline, checkpoint coordination, recovery and the FFI API. |
| **laminar-derive** | Proc macros: `Record`, `FromRecordBatch`, `FromRow`, `ConnectorConfig`. |
| **laminar-server** | Standalone `laminardb` binary: TOML configuration, Axum HTTP and WebSocket API, PostgreSQL wire protocol, hot reload, Prometheus metrics and cluster startup. |

## Where things live

A few common starting points:

- **Connector traits**: `crates/laminar-connectors/src/connector/` -- `SourceConnector` and `SinkConnector`
- **Connector registry**: `crates/laminar-connectors/src/registry.rs`
- **Schema decoders**: `crates/laminar-connectors/src/schema/` -- JSON, CSV, Avro, Parquet
- **SQL parser**: `crates/laminar-sql/src/parser/` -- streaming SQL extensions
- **Operators & window assigners**: `crates/laminar-core/src/operator/` -- windows, changelog, table cache
- **Streaming channels**: `crates/laminar-core/src/streaming/` -- source/sink/subscription API (crossfire MPSC)
- **Checkpoint barrier protocol**: `crates/laminar-core/src/checkpoint/`
- **Streaming coordinator**: `crates/laminar-db/src/pipeline/streaming_coordinator/`
- **Checkpoint coordinator**: `crates/laminar-db/src/checkpoint_coordinator/`
- **Recovery manager**: `crates/laminar-db/src/recovery_manager/`
- **Server HTTP API**: `crates/laminar-server/src/http/` -- REST endpoints
- **FFI layer**: `crates/laminar-db/src/ffi/` -- C bindings for language interop

## Feature flags

Each connector is a Cargo feature. Most are on by default in `laminar-db` and `laminar-server`; RabbitMQ, IBM MQ, FIX and FpML are opt-in. The generator source is always built.

| Flag | What it enables | On by default |
|------|----------------|---------------|
| `kafka` | Kafka source and sink with Avro and a schema registry | yes |
| `kafka-zstd` | zstd compression in the Kafka client | no |
| `postgres-cdc` | PostgreSQL CDC (logical replication) source and PostgreSQL lookups | yes |
| `postgres-sink` | PostgreSQL sink | yes |
| `mongodb-cdc` | MongoDB change-stream source, sink and lookups | yes |
| `delta-lake` | Delta Lake source and sink | yes |
| `delta` | Delta Lake bundle in the server (local, S3, Azure, GCS, Unity Catalog and Glue); `delta-lake-all` in `laminar-db` | yes |
| `iceberg` | Apache Iceberg source and sink (REST catalogue, S3 and local storage) | yes |
| `iceberg-gcs`, `iceberg-azure` | Iceberg on Google Cloud Storage and Azure | no |
| `nats` | NATS source and sink | yes |
| `websocket` | WebSocket source and sink | yes (not in `laminar-connectors` itself) |
| `files` | Files source and sink (Auto Loader style) | yes |
| `parquet-lookup` | Parquet support for lookup tables | yes |
| `otel` | OpenTelemetry OTLP/gRPC source (traces, metrics, logs) | yes |
| `rabbitmq` | RabbitMQ source and sink | no |
| `ibmmq` | IBM MQ source and sink (client library loaded at run time) | no |
| `fix` | FIX source (vendored QuickFIX; needs CMake and a C++ compiler) | no |
| `fpml` | FpML format on the files, Kafka, RabbitMQ, IBM MQ and FIX sources (vendored libxml2) | no |
| `cluster` | Cluster mode | server only |
| `ffi` | C FFI layer and Arrow C Data Interface | no |

To run tests with a specific connector:

```bash
cargo test --all --features kafka
cargo test --all --features postgres-cdc,postgres-sink
```

## The hot path rules

If you are changing operator code in `laminar-core` (the event-processing path executed each pipeline cycle), these rules apply:

- **Minimise heap allocations.** Use pre-allocated buffers, SmallVec, and shared state maps. Per-event allocation destroys throughput.
- **No locks on the cycle path.** State is owned by the coordinator task; use lock-free or atomic types if cross-thread sharing is required.
- **No blocking system calls.** No `println!`, no file I/O, no network calls inside an execute cycle. Push I/O to the source/sink tokio tasks or to background checkpoint threads.
- **`// SAFETY:` comments** on every `unsafe` block. No exceptions.

If you are not sure whether your code is on the hot path, it probably is not. The hot path is the `StreamingCoordinator` → `PipelineCallback::execute_cycle()` path running on the dedicated `laminar-compute` thread. Most contributions (connectors, SQL planning, storage) run on the main tokio runtime, where these rules do not apply.

Run the benchmarks before and after a change to performance-sensitive code:

```bash
cargo bench --bench latency_bench     # End-to-end event latency (<10us mean target)
cargo bench --bench streaming_bench   # Streaming channel / source throughput
```

Benchmark suites live under `crates/*/benches/` -- see each crate for the full list.

## Running tests

```bash
# All unit tests (this is what CI runs)
cargo test --all --lib

# A specific crate
cargo test -p laminar-core

# A specific test by name
cargo test -p laminar-sql test_parse_tumbling_window

# With connector features
cargo test --all --features kafka,postgres-cdc,mongodb-cdc

# Benchmarks
cargo bench --bench streaming_bench
```

New functionality needs tests, and a bug fix should come with a regression test.

## Code style

- **Format**: `cargo +nightly fmt --all` (we use nightly rustfmt for import grouping)
- **Lint**: `cargo clippy --workspace --all-features --all-targets -- -D warnings` and `cargo clippy --workspace --no-default-features -- -D warnings` (both must be clean)
- **Docs**: All public APIs need doc comments. We enforce `#![deny(missing_docs)]`.
- **Errors**: Use `thiserror` in library crates, `anyhow` in the server binary.
- **Imports**: Group as std, external crates, then internal modules.

## Making a pull request

1. Fork the repo, create a branch from `main`
2. Make your changes -- keep commits focused
3. Add tests for new code
4. Run the checks:
   ```bash
   cargo +nightly fmt --all -- --check
   cargo clippy --workspace --all-features --all-targets -- -D warnings
   cargo clippy --workspace --no-default-features -- -D warnings
   cargo test --workspace --lib
   cargo run --quiet --manifest-path tools/readability-check/Cargo.toml -- .
   ```
5. Open a PR against `main`

### Commit messages

We use [Conventional Commits](https://www.conventionalcommits.org/):

```
feat(connectors): add Redis lookup table source
fix(sql): handle NULL in bounded JOIN keys
test(checkpoint): add barrier alignment integration test
perf(state): reduce AHashMap lookup from 500ns to 350ns
docs(contributing): update project structure
refactor(storage): extract WAL segment into separate module
chore(deps): update arrow to 57.2
```

### Review policy

**Open a draft PR early** if you want feedback before finishing. Early feedback is easier to act on than a review of a large finished change.

## Good places to start

Look at issues labelled [`good first issue`](https://github.com/laminardb/laminardb/issues?q=is%3Aissue+is%3Aopen+label%3A%22good+first+issue%22) -- these are scoped to be approachable without deep knowledge of the internals.

Areas that suit new contributors:

- **Tests** -- property tests, integration tests and edge cases.
- **Documentation** -- configuration options, connector setup guides, SQL examples and API docs.
- **Connectors** -- adding a new source or sink is self-contained. The `SourceConnector` and `SinkConnector` traits in `crates/laminar-connectors/src/connector/` are the interface.
- **Language bindings** -- Java, Node.js and .NET bindings are open for contribution. The Python bindings and the C FFI layer are the reference implementations.

## Questions?

Open an issue or comment on an existing one. Questions of any size are welcome.
