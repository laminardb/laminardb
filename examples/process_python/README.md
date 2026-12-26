# Running total in Python

[`handler.py`](handler.py) keeps a total for each key and clears it with an event-time timer. The
[package guide](../../python/laminardb_process/README.md) explains the function and runs it without a
Rust toolchain. This page runs it from a checkout of the repository: embedded in a Rust program, in the
server, and in containers.

## Embedded

Use Python 3.13 in a virtual environment. From the repository root on Bash:

```bash
python3.13 -m venv .venv
export LAMINAR_PROCESS_PYTHON="$PWD/.venv/bin/python"
"$LAMINAR_PROCESS_PYTHON" -m pip install -r python/laminardb_process/requirements.lock
"$LAMINAR_PROCESS_PYTHON" -m pip install --no-deps ./python/laminardb_process
cargo run -p laminar-db --no-default-features --features process-remote --example process_python
```

On PowerShell:

```powershell
py -3.13 -m venv .venv
$env:LAMINAR_PROCESS_PYTHON = (Resolve-Path .venv/Scripts/python.exe).Path
& $env:LAMINAR_PROCESS_PYTHON -m pip install -r python/laminardb_process/requirements.lock
& $env:LAMINAR_PROCESS_PYTHON -m pip install --no-deps ./python/laminardb_process
cargo run -p laminar-db --no-default-features --features process-remote --example process_python
```

After an edit of the handler, write its manifest again:

```bash
"$LAMINAR_PROCESS_PYTHON" -m laminardb_process build examples/process_python/handler.py
```

On PowerShell:

```powershell
& $env:LAMINAR_PROCESS_PYTHON -m laminardb_process build examples/process_python/handler.py
```

The Rust program checks the manifest and the handler's digest, starts the Python
worker, registers it, prints the totals `60` and `110`, then stops the database and
the worker. Without `LAMINAR_PROCESS_PYTHON` it starts the `python` on `PATH`. The
worker listens only on a Unix socket or a loopback address, because its transport is
not encrypted.

To see state survive a database and Python worker restart, use a new checkpoint
directory and run these as two separate commands from the repository root:

```bash
checkpoint_dir="$(mktemp -d)"
cargo run -p laminar-db --no-default-features --features process-remote --example process_python -- checkpoint "$checkpoint_dir"
cargo run -p laminar-db --no-default-features --features process-remote --example process_python -- resume "$checkpoint_dir"
```

On PowerShell:

```powershell
$checkpointDir = Join-Path $env:TEMP ("laminardb-process-" + [guid]::NewGuid())
cargo run -p laminar-db --no-default-features --features process-remote --example process_python -- checkpoint $checkpointDir
cargo run -p laminar-db --no-default-features --features process-remote --example process_python -- resume $checkpointDir
```

The first command prints `key=a total=60` and commits a local checkpoint. The
second starts a new database and worker, restores the checkpoint, and prints
`key=a total=110`. Both commands use a direct in-memory source, so input that
was not checkpointed cannot be replayed after a crash.

To exercise the real Rust host client against this Python worker, set
`LAMINAR_PROCESS_PYTHON` to the Python executable that has the dependencies and
run:

```bash
cargo test -p laminar-db --no-default-features --features process-remote,files --lib process_function::tests::remote_pipeline
```

The tests also cover a source that resumes from a committed cursor, with the `FILES` source and a file
sink: a fresh database and worker replay the input that was pending when the worker or the host process
exited.

## Single-node server

The server registers the same function at startup from [`server.toml`](server.toml).
Install the Python package as above, then run from the repository root:

```bash
cargo run -p laminar-server --no-default-features --features process-remote --bin laminardb -- --config examples/process_python/server.toml
```

The config creates a direct `events` source, verifies the immutable manifest and
handler file, starts the loopback worker, and registers the `activity` output
before other pipeline DDL. Paths in `[[process_function]]` are relative to the
config file. In a second terminal, inspect the binding and insert one event:

```bash
curl http://127.0.0.1:8080/api/v1/process-functions
curl -X POST http://127.0.0.1:8080/api/v1/sql \
  -H 'Content-Type: application/json' \
  --data-binary @- <<'JSON'
{"sql":"INSERT INTO events VALUES ('a', 60, 100000)"}
JSON
```

On PowerShell, use `Invoke-RestMethod` with the same endpoints:

```powershell
Invoke-RestMethod http://127.0.0.1:8080/api/v1/process-functions
Invoke-RestMethod http://127.0.0.1:8080/api/v1/sql -Method Post `
  -ContentType 'application/json' `
  -Body '{"sql":"INSERT INTO events VALUES (''a'', 60, 100000)"}'
```

The integer timestamp is signed microseconds since the Unix epoch. Subscribe
to `ws://127.0.0.1:8080/ws/activity` before inserting to observe the result;
for example, a browser console can use:

```javascript
const ws = new WebSocket("ws://127.0.0.1:8080/ws/activity");
ws.onmessage = event => console.log(event.data);
```

Use a dedicated local `[checkpoint].url` for a restartable deployment. On
restart, the same config and immutable artefacts must be present so the
checkpoint binding can be verified. A new server and worker restore the state and
timers of the last checkpoint.

[Running the worker](../../python/laminardb_process/README.md#running-the-worker)
describes what happens when a worker is lost, and how to run it beside the server
instead of under it.
For replayable server input, set `server.delivery = "at_least_once"` and create a
replayable connector source in `source_sql`; see
[Delivery guarantees](../../python/laminardb_process/README.md#delivery-guarantees).
The HTTP control API uses the existing console bearer token policy; configure
`server.console_token` before binding it beyond loopback.

## Containers

Use Docker with Linux containers and the Compose plugin. From the repository
root, build the pinned worker and the Rust engine example:

```sh
docker build --target worker -f python/laminardb_process/Dockerfile -t laminardb-process-local .
docker build --target example -f python/laminardb_process/Dockerfile -t laminardb-process-example .
```

The default Dockerfile target is the worker. The `example` target builds the same
Rust example with the workspace MSRV and locked dependencies, without debug
symbols. It is a development build, not a performance reference.

Resolve the tags to local content-addressed image IDs before activation. On Bash:

```bash
export LAMINAR_PROCESS_WORKER_IMAGE="$(docker image inspect --format '{{.Id}}' laminardb-process-local)"
export LAMINAR_PROCESS_EXAMPLE_IMAGE="$(docker image inspect --format '{{.Id}}' laminardb-process-example)"
mkdir -p target/process-container
```

On PowerShell:

```powershell
$env:LAMINAR_PROCESS_WORKER_IMAGE = docker image inspect --format '{{.Id}}' laminardb-process-local
$env:LAMINAR_PROCESS_EXAMPLE_IMAGE = docker image inspect --format '{{.Id}}' laminardb-process-example
New-Item -ItemType Directory -Path target/process-container -Force | Out-Null
```

The following commands work in either shell. Use a fresh Compose project name
for the first checkpoint; reusing an existing checkpoint causes the example's
expected-total check to fail.

```sh
docker compose -p laminar-process-quickstart -f examples/process_python/compose.yaml config --output target/process-container/compose.resolved.yaml
docker compose -f target/process-container/compose.resolved.yaml run --rm example checkpoint /var/lib/laminardb-process/checkpoints
docker compose -f target/process-container/compose.resolved.yaml restart worker
docker compose -f target/process-container/compose.resolved.yaml run --rm example resume /var/lib/laminardb-process/checkpoints
docker compose -f target/process-container/compose.resolved.yaml down
```

The saved configuration retains the selected image IDs, so subsequent commands
do not resolve the build tags again. Keep it and the named checkpoint volume
for recovery. Local image IDs are specific to the Docker daemon. For registry
distribution, operators should use a resolved `repository@sha256:...` reference
and retain that image; the engine does not pull images or access a Docker socket.

The first engine container prints `key=a total=60` and commits a checkpoint.
After the worker restart, a new engine container restores state and prints
`key=a total=110`. `down` removes the containers and retains the checkpoint
volume. This demonstrates embedded `BestEffort` recovery from a completed cut.
The descriptor binds the handler and protocol; the saved deployment
configuration pins the complete images.

The worker verifies `handler.py` before loading it. Both images run as UID/GID
10001. The [Compose configuration](compose.yaml) sets each container to one CPU,
256 MiB memory without swap, 64 tasks, a read-only root filesystem, and a 16 MiB
temporary filesystem with execution disabled. It drops Linux capabilities and
forbids privilege escalation. The engine writes only to its checkpoint volume.
That volume uses ordinary Docker storage and has no quota; provision its
capacity separately for longer runs.
See the [Compose service options](https://docs.docker.com/reference/compose-file/services/)
for these deployment controls.

The worker's network namespace has only loopback, and the engine shares it.
The example publishes no ports and has no external egress. The worker answers the
health check once it has loaded the handler, and Compose waits for that before
launching the engine. The check of the image asks port 50051; override it if
you change the worker's bind address. Worker logs rotate at 1 MiB with two files.

SIGTERM stops new calls and gives active calls five seconds to complete before
gRPC cancellation. Compose allows ten seconds before forcibly stopping the
container. A blocked handler cannot be interrupted safely inside Python; the
container deadline is the final bound. A running engine sends the calls that were
cut off to the next worker, if one comes up within the function's timeout.
The drain uses [gRPC's graceful stop](https://grpc.github.io/grpc/python/grpc.html#grpc.Server.stop).

To use an independently deployed worker with the local Rust example, set
`LAMINAR_PROCESS_ENDPOINT=http://127.0.0.1:50051`, or `unix:` with the path of its
socket. It connects through the existing bounded client and uses the example's
compiled descriptor. The caller owns the worker lifecycle, and must run on the
same machine with the matching example package. Without this variable, the local
Python quickstart starts its own supervised worker.
