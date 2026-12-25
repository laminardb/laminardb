# LaminarDB Python process worker

This package supplies the Python/PyArrow worker for the versioned process
function transport. A handler gets the rows or the timers of many keys as Arrow
columns, with the state of each key, and returns the output, new state and timers
that it proposes. LaminarDB owns the state, timers, checkpoints and output
publication. What a handler keeps in its own variables is not managed state. See
[Writing a handler](#writing-a-handler).

The [account activity example](../../examples/process_account) runs the
same monitor in native Rust and Python. It checks running totals,
threshold crossings, named inactivity timers and completed-checkpoint recovery
against a fixed independent reference. Its container targets reuse the Compose
controls below. The smaller running-total quickstart remains available here.

## Local worker quickstart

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

The example accepts a `key`, `amount`, and UTC microsecond `ts` row, returns the
updated total, and registers a named event-time timer. See `handler.py` for the
complete user function. The Rust example checks the manifest and handler digest,
starts the Python child, registers its connected client, prints totals `60` and
`110`, then stops the database and worker. Set `LAMINAR_PROCESS_PYTHON` when the
Python executable is not named `python`. The worker listens only on a Unix socket
or a loopback address, because its transport is not encrypted.
Local worker concurrency is capped at 32 calls per process. A call above the
worker's limit waits for a free slot, and the wait counts towards its deadline.
The supervised local launcher and container set `OMP_NUM_THREADS=1` and
`OPENBLAS_NUM_THREADS=1` before Python imports native libraries. Arrow's CPU and
I/O pools use the configured call limit. These settings limit nested native
parallelism; they do not impose an OS CPU quota or control handler-created threads.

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
was not checkpointed cannot be replayed after a crash. The local recovery test
also checks that a saved event-time timer fires after restart.

To exercise the real Rust host client against this Python worker, set
`LAMINAR_PROCESS_PYTHON` to the Python executable that has the dependencies and
run:

```bash
cargo test -p laminar-db --no-default-features --features process-remote,files --lib process_function::tests::remote_pipeline
```

The local Rust API can register a connected Rust or Python worker into an
embedded pipeline. The example uses the Python supervisor and a running
database. Embedded registration also accepts an append-only connector source.
When that connector can resume from a committed cursor, a fresh database and
worker replay the input that was pending when the worker or the host process
exited; the tests above cover both with the `FILES` source and a file sink. See
[Delivery guarantees](#delivery-guarantees).

## Single-node server

The server can register the same Python package at startup from
[`examples/process_python/server.toml`](../../examples/process_python/server.toml).
Install the locked Python requirements above, then run from the repository root:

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
checkpoint binding can be verified. A committed state/timer checkpoint can be
restored by a new server and worker; the direct source cannot replay input
that was not committed. Install the worker package of the server's own release.
[Running the worker](#running-the-worker) describes what happens when a worker is
lost, and how to run it beside the server instead of under it.
For replayable server input, set `server.delivery = "at_least_once"` and create a
replayable connector source in `source_sql`; see [Delivery guarantees](#delivery-guarantees).
The HTTP control API uses the
existing console bearer token policy; configure `server.console_token` before
binding it beyond loopback.

The manifest fixes the input, output and state schemas, key, timer names, resource
limits, runtime, an implementation digest and `handler_function`, the function of the handler file
that the worker calls. The worker checks the canonical manifest digest on every
invocation; one final file newline is ignored. `LocalPythonWorker` verifies the
direct handler file before launch. The child checks the same digest and executes
the verified source bytes, including when a stale Python bytecode cache exists.
The supervised child uses the handler directory and configured
`python_paths`; it ignores the host's `PYTHONPATH`, Python user site, implicit
current-directory imports, and `PYTHONHOME`. Install dependencies into the
selected virtual environment or provide explicit import roots.

## Writing a handler

The engine calls the handler with one of two values, and the handler returns `Changes`:

```python
def handle(call: KeyedRows | DueTimers) -> Changes:
```

- `KeyedRows` holds up to `max_batch_rows` input rows of any number of keys. The rows of a key are in
  the order in which they arrived. `state` has one row for each key of the call, and
  `key_indices[i]` is the state row of input row `i`.
- `DueTimers` holds timers that fired, at most one for each key. Row `i` of `keys`, `names`, `times`
  and `state` belongs to timer `i`.

`state` has the columns of the manifest's `state_schema`, each of them nullable. All columns are null
for a key that has no state.

`Changes` names an input row or a timer by its position in the call, its *activation*. `output` and
`state` are an `ActivationRows`: a record batch, and the activation of each of its rows in ascending
order, or `None` when row `i` belongs to activation `i`. `output` may hold any number of rows for an
activation, and `state` at most one. The engine applies the changes of a call together, or none of
them when any part is invalid.

A call holds a key's state once, before its first row. When a call has several rows of a key, the
handler carries the state from one to the next, and the last state row of the key is the one that is
kept. A handler may return a state row for every input row, as
[`handler.py`](../../examples/process_python/handler.py) does, or only the last one of each key.
Return only the last one when a key's state is large, because a call and its response must fit in
the larger of `max_input_bytes` and `max_output_bytes`, plus `max_state_bytes`. A state row of nulls
clears the state, and a key without a state row in the response keeps what it had.

Work on whole columns where you can: a loop in Python over the rows is the slow part of most
handlers.

A row may set a timer at any time; a time behind the watermark becomes the
watermark, and the timer fires after the rows of the same engine step. A timer
callback must set a later timer than its own time, otherwise the engine rejects
the result. A periodic timer therefore fires once for every
period that the watermark passes. Rows older than the watermark do not reach the
handler. The engine counts them in `events_dropped_total` when they are late at
the source, and in `process_late_rows_total` when they are late at the function.

Put `RecordError(activation, "reason")` in `errors` for a record that the
handler cannot process, and nothing else for that activation. The manifest's
`record_error_policy` decides what follows:

- `fail` stops the pipeline. The error holds the reason and the record's event time. A restart meets
  the same record again, so fix the handler first.
- `skip` drops the row, or the timer that fired, and counts it in
  `process_skipped_records_total`. State, other timers and output stay as they were.

An exception stops the pipeline under either policy, because the engine cannot tell which record
caused it. A single-node server then restarts it from the last checkpoint, as often as its
`[supervision]` section allows, so return a `RecordError` for a record that no retry can process.
The worker writes the traceback of an exception to its standard error. A result that breaks the rules
above, such as one with another schema or an unknown timer name, stops the pipeline for good.

A call can reach the handler again when its worker was lost before it answered. The engine applies
one answer only, so this matters only to a handler that writes to something else. Make such a write
safe to repeat: the replay after a failure repeats it too, and a restored checkpoint does not undo it.

`max_input_rows` and `max_input_bytes` bound one engine step, and a larger
delivery takes several. `max_output_rows` and `max_output_bytes` bound the result
of one handler call, so size them for the output of `max_batch_rows` rows. The output of a call is
published as soon as the call has finished, together with that of others that finished meanwhile.

## Running the worker

A worker keeps no state, so the engine can replace it while the pipeline runs. A call that a lost
worker did not answer is sent to the next one. The pipeline restarts from its last checkpoint only
when no answer arrives within the function's `timeout` (15 seconds by default, 30 at most), which
covers the wait for a free call slot, the restart and the second call.

`[[process_function]]` names the worker in one of two ways:

- With `handler_file` the server starts the worker, as in the example above. It replaces a worker
  that exits, cannot be reached, or leaves a call unanswered until its timeout. After more than five
  replacements within a minute the server exits with an error, and in a cluster the other nodes take
  over its keys. The worker exits when its server does, also after `kill -9`. Native code in the
  handler that holds the GIL delays this until it returns.
- With `endpoint` you run the worker, for example as a container beside the server's. The server
  connects to its Unix socket when it starts, checks that it has the same manifest, and connects
  again whenever the worker comes back. Restarting a worker that is stuck is up to you. While the
  worker is away, the pipeline restarts after each timeout, in a cluster on every node. A single-node
  server stops trying after `max_restarts` of `[supervision]`, by default five within a minute. With a
  `timeout` of 10 seconds or more it keeps trying until the worker is back. A cluster node that
  cannot reach its worker for 3 minutes exits with an error, and the others take over its keys. It
  does not start without its worker, so let systemd or Kubernetes restart it until the worker is back.

```toml
[[process_function]]
source = "events"
output = "activity"
source_sql = "CREATE SOURCE events (...)"
manifest = "manifest.json"
endpoint = "unix:/run/laminardb/activity.sock"
```

```bash
laminardb-process-worker --manifest manifest.json --handler-file handler.py \
  --bind unix:/run/laminardb/activity.sock --max-in-flight 2
```

Give `--max-in-flight` the value of `max_in_flight` in the server's configuration. The worker's user
and group can connect to the socket, and nobody else. A new worker takes over the path of an earlier
one, so give every worker its own path. The same command with `--check` asks the worker behind
`--bind` whether it takes calls, and exits with 1 if it does not. It waits up to 30 seconds for a free
call slot, so a health check that uses it needs a longer timeout.

The image `laminardb/laminardb-process-worker` holds Python, PyArrow and this package. Add your
handler and what it imports:

```dockerfile
FROM laminardb/laminardb-process-worker:latest
COPY requirements.txt ./
USER root
RUN python -m pip install --no-cache-dir -r requirements.txt
USER 10001:10001
COPY handler.py ./
```

The [Helm chart](../../deploy/helm/laminardb/README.md#python-process-functions) runs such an image as
a sidecar of each server pod.

An embedded application starts a worker with `LocalPythonWorker::start`, or connects to one that
something else runs with `RemoteProcessClient::connect`.

These metrics have the label `operator`, the name of the function's output. The server puts
`laminardb_` before each name:

| Metric | Meaning |
|---|---|
| `process_worker_call_seconds` | Time of a call, with the wait for a lost worker |
| `process_worker_calls_in_flight` | Calls that wait for an answer |
| `process_worker_resent_calls_total` | Calls sent again because the worker was lost |
| `process_worker_restarts_total` | Workers that the server replaced; 0 with `endpoint` |
| `process_keys`, `process_timers` | Keys and timers that this node holds |

`managed_state_accounted_bytes` holds the size of the state.

## Delivery guarantees

| Mode | `best_effort` | `at_least_once` | `exactly_once` |
|---|---|---|---|
| Embedded, single-node server | An append-only source | A replayable append-only connector source, checkpoints on durable storage and an at-least-once sink | Refused |
| Cluster | Refused | The same, with a source that a cluster can place and the same handler and manifest on every node | Refused |

After a failure, at-least-once restores state and timers from the last checkpoint and replays the
input that followed it. Each input row that is not late changes the state once, but output rows can
be published again. A handler whose results depend on more than the rows and their state, such as
the clock, a random number or an external service, can publish a different row the second time.

A checkpoint is one consistent cut over the source positions, the state and the timers. It does not
record the order in which rows of different keys, or of different source partitions, arrived. The
replay can therefore see them in another order, and a row that was on time before the failure can be
late after it. To keep such rows:

- Give the source's `WATERMARK` a delay that covers the disorder between its partitions or files.
- Name the files of a `FILES` source in event-time order. After a restart it reads the unread ones in
  path order.
- Keep `source_idle_timeout`, if it is set, longer than a partition needs to catch up.

## Changing a handler

`implementation_digest` is the SHA-256 of the handler file. After an edit, write the new digest to
the manifest, or the worker does not start:

```bash
sha256sum handler.py
```

Stop the pipeline, deploy the new files and start it again. In a cluster, stop every node before the
first one starts with the new files: a node does not start beside nodes that run another handler or
manifest. The new version continues the state and the timers of the last checkpoint. The function id,
`pipeline_state_id`, key, event-time columns and the input, output and state schemas must stay the
same. To change one of them, start with a new checkpoint location.

The new version may also change `handler_function`, `record_error_policy`, `limits` and
`timer_names`. The database refuses to start when the stored state is above the new limits, or when a
stored timer has a name that `timer_names` no longer lists. To retire a periodic timer, first deploy a
version that lists it but no longer sets it, and remove the name once the last one has fired.

Imported modules and installed packages are not part of the digest. Pin them in the image or the
virtual environment that the worker runs in.

## Container checkpoint quickstart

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
volume. This demonstrates embedded `BestEffort` recovery from a completed cut;
the direct source does not replay uncommitted input. The descriptor binds the
handler and protocol; the saved deployment configuration pins the complete
images.

The worker verifies `handler.py` before loading it. Both images run as UID/GID
10001. The [Compose configuration](../../examples/process_python/compose.yaml)
sets each container to one CPU, 256 MiB memory without swap, 64 tasks, a read-only
root filesystem, and a 16 MiB temporary filesystem with execution disabled.
It drops Linux capabilities and forbids privilege escalation. The engine writes
only to its checkpoint volume. That volume uses ordinary Docker storage and has
no quota; provision its capacity separately for longer runs.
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

The checked-in Protobuf messages are generated from
`crates/laminar-db/proto/process_worker.proto` with `grpcio-tools==1.84.0`:

```bash
python -m grpc_tools.protoc -I crates/laminar-db/proto \
  --python_out=python/laminardb_process/laminardb_process \
  crates/laminar-db/proto/process_worker.proto
```
