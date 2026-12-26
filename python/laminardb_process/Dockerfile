FROM rust:1.95-bookworm AS example-builder

WORKDIR /build
ENV CARGO_BUILD_JOBS=2 CARGO_PROFILE_DEV_DEBUG=0
RUN apt-get update && apt-get install -y --no-install-recommends cmake pkg-config libssl-dev \
    && rm -rf /var/lib/apt/lists/*
COPY Cargo.toml Cargo.lock ./
COPY crates/ ./crates/
COPY vendor/ ./vendor/
COPY examples/process_python/handler.manifest.json ./examples/process_python/handler.manifest.json
COPY examples/process_account/handler.manifest.json ./examples/process_account/handler.manifest.json
RUN cargo build --locked -p laminar-db --no-default-features --features process-remote --example process_python --example process_account

FROM debian:bookworm-slim AS example-runtime

RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates libssl3 \
    && rm -rf /var/lib/apt/lists/* \
    && install -d -o 10001 -g 10001 /var/lib/laminardb-process
ENV LAMINAR_PROCESS_ENDPOINT=http://127.0.0.1:50051
USER 10001:10001

FROM example-runtime AS example
COPY --from=example-builder /build/target/debug/examples/process_python /usr/local/bin/process_python
ENTRYPOINT ["process_python"]

# Published as laminardb-process-worker. An image that adds a handler starts from it.
FROM python:3.13-slim AS worker-runtime

WORKDIR /opt/laminardb-process
COPY python/laminardb_process/requirements.lock ./requirements.lock
RUN python -m pip install --no-cache-dir -r requirements.lock

COPY python/laminardb_process/pyproject.toml python/laminardb_process/README.md python/laminardb_process/LICENSE ./
COPY python/laminardb_process/laminardb_process ./laminardb_process
# The import caches the standard library's bytecode, which the worker's user cannot write.
RUN python -m pip install --no-cache-dir --no-build-isolation --no-deps . \
    && python -I -c "import laminardb_process.worker"

ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1
HEALTHCHECK --interval=10s --timeout=35s --start-period=15s --retries=3 \
    CMD ["laminardb-process", "run", "--manifest", "handler.manifest.json", "--handler-file", "handler.py", "--bind", "127.0.0.1:50051", "--check"]
USER 10001:10001
ENTRYPOINT ["laminardb-process", "run"]
CMD ["--manifest", "handler.manifest.json", "--handler-file", "handler.py", "--bind", "127.0.0.1:50051"]

FROM example-runtime AS account-example
COPY --from=example-builder /build/target/debug/examples/process_account /usr/local/bin/process_account
ENTRYPOINT ["process_account", "python"]

FROM worker-runtime AS account-worker
COPY examples/process_account/handler.py ./handler.py
COPY examples/process_account/handler.manifest.json ./handler.manifest.json

FROM worker-runtime AS worker
COPY examples/process_python/handler.py ./handler.py
COPY examples/process_python/handler.manifest.json ./handler.manifest.json
