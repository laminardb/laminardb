# laminardb-process

Stateful process functions for [LaminarDB](https://github.com/laminardb/laminardb), written in Python.
A function gets the rows of a source by key, keeps state for each key and sets timers, by event time or
by the wall clock. LaminarDB owns the state, the timers, the checkpoints and the output. The function runs in a worker
process beside the database and works on PyArrow columns.

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install laminardb-process
```

It needs Python 3.11 or later and no Rust toolchain. Install the version of your LaminarDB server.

## Quickstart

Write the function and its contract in one file, `handler.py`:

```python
"""Running total of each key; LaminarDB owns the total and the timer that clears it."""

import pyarrow as pa
from laminardb_process import ActivationRows, Changes, DueTimers, KeyedRows, ProcessFunction, TimerChange

FLUSH_AFTER_US = 100


class RunningTotal(ProcessFunction):
    function_id = "running_total"
    pipeline_state_id = "python_quickstart"
    input_schema = pa.schema([
        pa.field("key", pa.utf8(), nullable=False),
        pa.field("amount", pa.int64(), nullable=False),
        pa.field("ts", pa.timestamp("us"), nullable=False),
    ])
    output_schema = pa.schema([
        pa.field("key", pa.utf8(), nullable=False),
        pa.field("total", pa.int64(), nullable=False),
        pa.field("ts", pa.timestamp("us"), nullable=False),
    ])
    state_schema = pa.schema([pa.field("total", pa.int64())])
    key_columns = ("key",)
    event_time_column = "ts"
    output_event_time_column = "ts"
    timer_names = ("flush",)

    def process_rows(self, call: KeyedRows) -> Changes:
        amounts = call.rows.column("amount").to_pylist()
        totals_by_key = call.state.column("total").to_pylist()
        totals = []
        for key, amount in zip(call.key_indices.to_pylist(), amounts):
            totals_by_key[key] = (totals_by_key[key] or 0) + amount
            totals.append(totals_by_key[key])

        totals = pa.array(totals, pa.int64())
        times = call.rows.column("ts")
        output = pa.record_batch([call.rows.column("key"), totals, times], schema=self.output_schema)
        changed = [row for row, amount in enumerate(amounts) if amount != 0]
        return Changes(
            output=ActivationRows(output.take(pa.array(changed, pa.uint32())), changed),
            state=ActivationRows(pa.record_batch([totals], schema=self.state_schema)),
            timers=[TimerChange(row, "flush", time + FLUSH_AFTER_US)
                    for row, time in enumerate(times.cast(pa.int64()).to_pylist())],
        )

    def on_timers(self, call: DueTimers) -> Changes:
        cleared = pa.record_batch([pa.nulls(len(call.keys), pa.int64())], schema=self.state_schema)
        return Changes(state=ActivationRows(cleared))
```

Try it in a unit test, without a database:

```python
from handler import RunningTotal
from laminardb_process.testing import ProcessHarness

harness = ProcessHarness(RunningTotal())
output = harness.process_rows([{"key": "a", "amount": 60, "ts": 0}, {"key": "a", "amount": 50, "ts": 10}])
assert output.column("total").to_pylist() == [60, 110]
harness.advance_watermark(110)  # The timer clears the total.
assert harness.state("a") is None
```

Write its manifest, which binds the exact file and the contract:

```bash
laminardb-process build handler.py  # writes handler.manifest.json beside it
```

Give both files to a server that has process functions, in its `laminardb.toml`:

```toml
[server]
bind = "127.0.0.1:8080"
delivery = "best_effort"  # the source below has no connector, so it cannot be replayed

[[process_function]]
source = "events"
output = "totals"
source_sql = """
CREATE SOURCE events (
    key VARCHAR NOT NULL,
    amount BIGINT NOT NULL,
    ts TIMESTAMP NOT NULL,
    WATERMARK FOR ts AS ts - INTERVAL '5' SECOND
)
"""
manifest = "handler.manifest.json"
handler_file = "handler.py"
python = ".venv/bin/python"  # the interpreter with this package
```

```bash
laminardb --config laminardb.toml
```

The server starts the worker and publishes the stream `totals`. Subscribe to
`ws://127.0.0.1:8080/ws/totals` and insert a row to see it:

```bash
curl http://127.0.0.1:8080/api/v1/sql -H 'Content-Type: application/json' \
  -d "{\"sql\":\"INSERT INTO events VALUES ('a', 60, 100000)\"}"
```

[Changing a handler](#changing-a-handler) says what a new version may change, and
[Delivery guarantees](#delivery-guarantees) what a source that can be replayed adds.

More to run: the
[quickstart with checkpoints and containers](https://github.com/laminardb/laminardb/tree/main/examples/process_python)
and the
[account activity monitor](https://github.com/laminardb/laminardb/tree/main/examples/process_account), a
larger function in native Rust and in Python.

## Writing a handler

A handler is a subclass of `ProcessFunction`. Its attributes are the contract:

| Attribute | Meaning |
|---|---|
| `function_id`, `pipeline_state_id` | Who owns the state. A new version keeps both, and two pipelines need different `pipeline_state_id`s |
| `input_schema` | The columns of the source, with their types and `nullable=False` where the source says `NOT NULL`. For [a stream](#functions-inside-a-pipeline), a column can be declared nullable although it never is |
| `output_schema`, `state_schema` | The columns of the output stream, and those kept for each key. All state columns are nullable |
| `added_state_columns` | The state columns that [a later version](#changing-a-handler) added. Default: none |
| `key_columns` | The one input column to key by, a `utf8` column that is not nullable |
| `event_time_column`, `output_event_time_column` | A `timestamp("us")` column in UTC that is not nullable |
| `named_outputs` | [Further outputs](#more-than-one-output) by their names. Default: none |
| `timer_names` | The [timers](#timers) that a key can have by event time. Default: none |
| `processing_time_timer_names` | The [timers](#timers) that a key can have by the wall clock. Default: none |
| `state_ttl` | A `timedelta` after which [a key without rows expires](#state-that-expires). Default: none, so keys stay |
| `record_error_policy` | `"fail"` (default), `"skip"` or `"dead_letter"`, see below |
| `late_row_policy` | `"drop"` (default) or `"dead_letter"`, see below |
| `limits` | A `Limits`, whose fields have the engine's defaults |

Columns can be `bool`, `int8` to `int64`, `float32`, `float64`, `utf8`, `binary`, `decimal128` and
`timestamp("us")`. The engine calls one of two methods, and each returns `Changes`:

```python
def process_rows(self, call: KeyedRows) -> Changes:
def on_timers(self, call: DueTimers) -> Changes:
```

- `KeyedRows` holds up to `max_batch_rows` input rows of any number of keys. The rows of a key are in
  the order in which they arrived. `state` has one row for each key of the call, and
  `key_indices[i]` is the state row of input row `i`.
- `DueTimers` holds timers that fired, at most one for each key and all of one clock. Row `i` of `keys`,
  `names`, `times` and `state` belongs to timer `i`.

`state` has the columns of `state_schema`. All of them are null for a key that has no state.

A worker creates one instance and calls it from up to `max_in_flight` threads at once. What it keeps in
its own attributes is not managed state and is lost with the worker, so keep there only what `__init__`
can load again, such as a model.

`Changes` names an input row or a timer by its position in the call, its *activation*. `output` and
`state` are an `ActivationRows`: a record batch, and the activation of each of its rows in ascending
order, or `None` when row `i` belongs to activation `i`. `output` may hold any number of rows for an
activation, and `state` at most one. The engine applies the changes of a call together, or none of
them when any part is invalid. A later timer change of a key replaces an earlier one with the same name,
so one for the last row of each key is enough.

A call holds a key's state once, before its first row. When a call has several rows of a key, the
handler carries the state from one to the next, and the last state row of the key is the one that is
kept. A handler may return a state row for every input row, as the quickstart does, or only the last
one of each key. Return only the last one when a key's state is large, because a call and its response
must fit in the larger of `max_input_bytes` and `max_output_bytes`, plus `max_state_bytes`. A state
row of nulls clears the state, and a key without a state row in the response keeps what it had.

Work on whole columns where you can: a loop in Python over the rows is the slow part of most
handlers.

Rows older than the watermark do not reach the handler. The engine counts them in
`events_dropped_total` when they are late at the source, and in `process_late_rows_total` when they
are late at the function. With `late_row_policy = "dead_letter"` it also writes them to the
[dead letters](#dead-letters).

Put `RecordError(activation, "reason")` in `errors` for a record that the handler cannot process, and
nothing else for that activation. `record_error_policy` decides what follows:

- `fail` stops the pipeline. The error holds the reason and the record's event time. A restart meets
  the same record again, so fix the handler first.
- `skip` drops the row, or the timer that fired, and counts it in
  `process_skipped_records_total`. State, other timers and output stay as they were.
- `dead_letter` does the same, and writes the row or the timer to the [dead letters](#dead-letters).

An exception stops the pipeline under every policy, because the engine cannot tell which record
caused it. A single-node server then restarts it from the last checkpoint, as often as its
`[supervision]` section allows, so return a `RecordError` for a record that no retry can process.
The worker writes the traceback of an exception to its standard error. A result that breaks the rules
above, such as one with another schema or an unknown timer name, stops the pipeline for good.

A call can reach the handler again when its worker was lost before it answered. The engine applies
one answer only, so this matters only to a handler that writes to something else. Make such a write
safe to repeat: the replay after a failure repeats it too, and a restored checkpoint does not undo it.

`max_input_rows` and `max_input_bytes` bound one engine step, and a larger
delivery takes several. `max_output_rows` and `max_output_bytes` bound the result
of one handler call over all its outputs, so size them for the output of `max_batch_rows` rows. The
output of a call is published as soon as the call has finished, together with that of others that
finished meanwhile.

### Timers

`TimerChange(activation, name, at_us)` sets a timer of the activation's key, and `at_us=None` cancels
it. A key has at most one timer of each name. The name decides the clock:

| | `timer_names` | `processing_time_timer_names` |
|---|---|---|
| Fires when its time is reached by | the watermark | the engine's wall clock |
| While no row arrives | only if the watermark moves on | yes, up to about 100 ms late |
| `call.times` | event times | times of the wall clock |
| `call.event_times`, the earliest that its output can have | the same as `call.times` | the watermark |
| On a replay | sees the same time | sees another time, and perhaps other rows |

- A row may set a timer at any time. An event time behind the watermark becomes the watermark, and that
  timer fires after the rows of the same engine step.
- A timer callback must set a timer of its own clock later than its own time, otherwise the engine
  rejects the result. A periodic timer by event time therefore fires once for every period that the
  watermark passes.
- `call.processing_time_us` is the engine's wall clock, in UTC microseconds, when the function declares
  such timers. Count from it: `TimerChange(row, "retry", call.processing_time_us + 30_000_000)`. A
  periodic timer that counts from `call.times` fires once for every period of an outage.
- The due timers of a key fire before its next row, so a row cannot put one off by setting it again. One
  by the wall clock that a callback sets to a time that has passed too can fire after that row. A row
  that a checkpoint kept waiting for a timer by event time can go before those by the wall clock.
- Of the due timers of a key, those by event time go first, and can cancel one by the wall clock. While
  many timers by event time catch up, those by the wall clock can be later than usual.
- A due timer by the wall clock holds back no rows, no watermark and no checkpoint while its key has no
  new row. Timers that came due while the pipeline was stopped fire soon after it starts. None fires
  before the function has its first watermark.
- While the source is idle, what else a window, a join or a `UNION ALL` reads can take event time past
  the function's watermark. Output that a timer by the wall clock writes then is late there.

### State that expires

With `state_ttl = timedelta(days=1)` a key loses its state and its timers a day after its latest row, by
event time:

- A row decides with its own event time. One that is a day or more after the latest row of its key finds
  no state, wherever the watermark is, so a replay gives the same answer.
- A timer by event time that is set to the expiry or earlier fires first, and still finds the state. Until
  it has fired, a row past the expiry finds the state too, so for such a key a replay can give another
  answer. All other timers of the key go with the state.
- Only rows keep a key, also those that the handler reports a `RecordError` for. Timers do not.
- The engine frees the memory of expired keys once the watermark passes them, so the function can see
  many more keys than `max_keys` over time. `process_expired_keys_total` counts them.

## More than one output

`named_outputs` declares up to 16 outputs besides the main one, each with its own schema and
event-time column. Return their rows in `Changes.named_outputs`, by the same rules as `output`:

```python
class RunningTotal(ProcessFunction):
    ...
    named_outputs = {"alerts": NamedOutput(ALERT_SCHEMA, event_time_column="ts")}

    def process_rows(self, call: KeyedRows) -> Changes:
        ...
        return Changes(output=totals, state=state, named_outputs={"alerts": ActivationRows(alerts, alert_rows)})
```

Each one is a stream of its own, named after the main output: with `output = "totals"` the stream is
`totals_alerts`. A sink, a view or a query reads it like any other stream:

```toml
[[sink]]
name = "alerts"
pipeline = "totals_alerts"
connector = "kafka"
format = "json"
[sink.properties]
"bootstrap.servers" = "localhost:9092"
topic = "alerts"
```

The state, the source position and the rows of every output belong to one checkpoint, so exactly-once
holds for each output whose sink is certified for it. The sinks of a checkpoint do not commit at the
same moment.

### Dead letters

With `record_error_policy` or `late_row_policy` set to `"dead_letter"`, the records that the function
did not apply go to the stream `totals_dead_letter`. It has the columns of `input_schema` and three
more, whose names an input column then cannot have:

| Column | Value |
|---|---|
| `dead_letter_reason` | `late_row`, `row_error` or `timer_error` |
| `dead_letter_error` | The handler's message, up to 512 bytes. Null for a late row |
| `dead_letter_timer` | The name of the timer that failed. Null for a row |

A timer that failed has its key and its event time in `call.event_times`. Its other input
columns are null, so all of them but these two are nullable in this stream. The rows are not in
event-time order. They do not count against `max_output_rows` and `max_output_bytes`, and the metrics
count the records as before.

To process a dead letter after all, repair it and write it to the source again with a new event time.
With the old one it is late, unless the watermark has not reached that time yet.

## Functions inside a pipeline

`source` can name a stream instead of a source: a `[[pipeline]]`, or the output of another function.
The stream must be append-only and carry `event_time_column`: a projection, filter or `UNION ALL`
that forwards the column, an interval join, a closed window, or a function's output other than its
dead letters. Each output of a function carries its own event-time column, so a window or an
interval join can read it:

```toml
[[source]]
name = "events"
connector = "kafka"
# ...

[[pipeline]]
name = "positive"
sql = "SELECT key, amount, ts FROM events WHERE amount > 0"

[[process_function]]
source = "positive"
output = "totals"
manifest = "handler.manifest.json"
handler_file = "handler.py"

[[pipeline]]
name = "updates_per_minute"
sql = """
SELECT key, COUNT(*) AS updates, tumble_end(ts, INTERVAL '1' MINUTE) AS ts FROM totals
GROUP BY key, tumble(ts, INTERVAL '1' MINUTE), tumble_end(ts, INTERVAL '1' MINUTE)
EMIT ON WINDOW CLOSE
"""
```

`input_schema` must name the columns of the stream in their order. SQL types many results as
nullable, such as a `SUM`, and the schema then has to declare the column nullable too. The server
refuses to start with a function whose input does not fit, and its error lists the columns of both.

Several functions can read one source or stream, each with its own state. The server creates the
sections in this order: `[[source]]`, `source_sql`, `[[pipeline]]`, `[[sink]]` and `sql`. Pipelines keep
the order of the file, so put a pipeline that reads a function after the ones that the function reads.
If the function reads a stream of `sql`, the pipelines and sinks that read the function belong in `sql`
too.

In a cluster, a function that reads a stream counts as one of the three
[remote exchanges](https://github.com/laminardb/laminardb/blob/main/docs/SQL_REFERENCE.md#cluster-sql-boundary)
that a pipeline may have.

## Testing a handler

`ProcessHarness` holds the state and the timers of a function in memory and applies its changes by the
engine's rules. It splits rows into calls, drops late rows, and fires timers when the watermark reaches
them. Changes that the engine would refuse, such as an output row with a null in a column that takes
none, raise `ValueError`.

- `process_rows` takes a record batch or a list of dictionaries, `advance_watermark` a time in
  microseconds, and `advance_clock` one of the wall clock, which starts at 0. All return the output
  rows as a `pyarrow.Table`.
- `take_output(name)` returns the rows of a named output, or of `"dead_letter"`, since it was last
  called for that output.
- `state(key)` and `timers(key)` return what the function keeps for a key.
- `late_rows`, `skipped_records` and `expired_keys` count what the engine would count.

The harness does not check the limits in bytes, and it calls the function from one thread.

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
  handler that holds the GIL delays this until it returns. The handler imports from its own directory,
  from `python_paths`, and from the packages of `python`, but not from the server's `PYTHONPATH` or a
  user's site directory. OpenMP and OpenBLAS get one thread for each call.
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
source_sql = "CREATE SOURCE events (...)"  # unless something else in the file defines `events`
manifest = "handler.manifest.json"
endpoint = "unix:/run/laminardb/activity.sock"
```

```bash
laminardb-process run --manifest handler.manifest.json --handler-file handler.py \
  --bind unix:/run/laminardb/activity.sock --max-in-flight 2
```

Give `--max-in-flight` the value of `max_in_flight` in the server's configuration, at most 32. The
worker's user and group can connect to the socket, and nobody else. A new worker takes over the path of
an earlier one, so give every worker its own path. The same command with `--check` asks the worker behind
`--bind` whether it takes calls, and exits with 1 if it does not. It waits up to 30 seconds for a free
call slot, so a health check that uses it needs a longer timeout.

The image `laminardb/laminardb-process-worker` holds Python, PyArrow and this package, and runs the
`handler.py` and `handler.manifest.json` of its working directory. Add your handler and what it imports:

```dockerfile
FROM laminardb/laminardb-process-worker:latest
COPY requirements.txt ./
USER root
RUN python -m pip install --no-cache-dir -r requirements.txt
USER 10001:10001
COPY handler.py handler.manifest.json ./
```

The
[Helm chart](https://github.com/laminardb/laminardb/blob/main/deploy/helm/laminardb/README.md#python-process-functions)
runs such an image as a sidecar of each server pod.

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
| `process_expired_keys_total` | Keys that [`state_ttl`](#state-that-expires) removed |

`managed_state_accounted_bytes` holds the size of the state.

## Delivery guarantees

| Mode | `best_effort` | `at_least_once` | `exactly_once` |
|---|---|---|---|
| Embedded, single-node server | Append-only sources | Replayable append-only connector sources, checkpoints on durable storage and an at-least-once sink | The same, with sources and sinks that are certified for exactly-once |
| Cluster | Refused | The same, with a source that a cluster can place and the same handler and manifest on every node | The same, with a source and sinks that are certified for exactly-once in a cluster |

The [delivery guarantees](https://github.com/laminardb/laminardb/blob/main/docs/DELIVERY_GUARANTEES.md)
of LaminarDB list the certified sources and sinks.

After a failure, both restore state and timers from the last checkpoint and replay the input that
followed it. Each input row that is not late changes the state once. At-least-once, output rows can
be published again, and a handler whose results depend on more than the rows and their state, such
as the clock, a timer by the wall clock, a random number or an external service, can publish a
different row the second time.
Exactly-once, the sinks publish the output of a checkpoint once it has committed, and never what a
failed attempt produced. That covers what the handler returns. What it writes to another system
itself can repeat after a failure.

A checkpoint is one consistent cut over the source positions, the state and the timers. It does not
record the order in which rows of different keys, or of different source partitions, arrived. The
replay can therefore see them in another order, and a row that was on time before the failure can be
late after it. To keep such rows:

- Give the source's `WATERMARK` a delay that covers the disorder between its partitions or files.
- Name the files of a `FILES` source in event-time order. After a restart it reads the unread ones in
  path order.
- Keep `source_idle_timeout`, if it is set, longer than a partition needs to catch up.

## Changing a handler

The manifest holds the SHA-256 of the handler file, so run `laminardb-process build` after every edit,
or the worker does not start.

Stop the pipeline, deploy the new files and start it again. In a cluster, stop every node before the
first one starts with the new files: a node does not start beside nodes that have another handler or
manifest for the function. The new version continues the state and the timers of the last checkpoint. The function id,
`pipeline_state_id`, key, event-time columns and the input, output and state schemas must stay the
same. To change one of them, start with a new checkpoint location.

The new version may change the name of the class, `limits`, the names of the timers, `state_ttl`,
`record_error_policy` and `late_row_policy`. It may also [add state columns](#adding-state-columns) and
[change its other outputs](#changing-the-other-outputs).
The database refuses to start when the stored state is above the new limits, or when a stored timer
has a name that is no longer declared, or is now declared for the other clock. To retire a periodic
timer, first deploy a version that declares it but no longer sets it, and remove the name once the
last one has fired. Keys that were saved without a `state_ttl` count from the watermark of that
checkpoint, or from the function's first watermark if there was none yet.

Imported modules and installed packages are not part of the digest. Pin them in the image or the
virtual environment that the worker runs in.

### Adding state columns

Put a new column at the end of `state_schema` and name it in `added_state_columns`:

```python
class RunningTotal(ProcessFunction):
    state_schema = pa.schema([pa.field("total", pa.int64()), pa.field("largest", pa.int64())])
    added_state_columns = ("largest",)
```

`largest` is null in state that an earlier version saved, so the handler decides what that means.
Keep the name in `added_state_columns` for as long as the state lives, and put the columns of later
versions after it. A column cannot be removed, renamed or given another type, and once the new version
has saved a checkpoint, the earlier one no longer starts over that state. A manifest with added
columns, timers by the wall clock or a `state_ttl` has version 3, which release 0.47 cannot read.

### Changing the other outputs

On one node, a new version may add, change or remove a named output or the dead letters, as long as no
sink, view or query reads that output. To start reading an output that the new version adds, start
the new version first, and then add the sink or the view in a topology change. With `config_topology =
"migrate"` a server does both in one start, except under exactly-once delivery. To change or remove an
output that something reads, drop its readers in a topology change first.

In a cluster, the named outputs and whether the function writes dead letters must stay the same.

### Changing the rest of the pipeline

Sources, views and sinks beside a function can be added and dropped while the pipeline runs, on one
node and in a cluster. The function keeps its state and its timers.

## Adding and dropping a function

Before the first checkpoint of a pipeline, every function in the configuration runs. After that, a
topology change adds or drops one while the pipeline runs. An added function starts empty at the
checkpoint of the change, and so reads no earlier rows. A dropped one loses its state and its timers
for good: created again later, it starts empty.

On one node, add the `[[process_function]]` section and the sinks that read it, or remove them, and
[reload](https://laminardb.io/docs/#hot-reload) the configuration. The server starts or stops the
worker.

In a cluster, add a function in two steps:

1. Put the files and the section on every node, without `source_sql` and without sinks that read the
   output, and restart the nodes one at a time. Each node now offers the function, and
   `GET /api/v1/process-functions` shows it with `"running": false`.
2. Send the change to `POST /api/v1/sql` of any node, as one script. Put a `CREATE SOURCE` first if the
   source is new too:

   ```sql
   CREATE STREAM totals AS SELECT * FROM laminar_process('events');
   CREATE SINK totals_out FROM totals INTO KAFKA (...);
   ```

   The request fails if the leader lacks the function. Another node that lacks it withdraws the
   change after about 30 seconds, and nothing changes. `withdrawal` in
   `GET /api/v1/cluster/topology/operations/{operation_id}` then names the node and its error.

To drop it, send `DROP SINK totals_out; DROP STREAM totals`. Then remove the section from every node,
again with one restart at a time. To replace a function by one with another key or other schemas, give
the new one another output name, or drop the old one in a change of its own first.

A worker that is lost for good ends a cluster node only while its function runs. The node stops
offering a function that does not.

## Working on this package

From a checkout of the repository:

```bash
pip install ./python/laminardb_process
python -m unittest discover -s python/laminardb_process/tests -p 'test_*.py'
```

The Protobuf messages are generated from `crates/laminar-db/proto/process_worker.proto` with
`grpcio-tools==1.76.0`. Code from that version runs with every `protobuf` that the package allows:

```bash
python -m grpc_tools.protoc -I crates/laminar-db/proto \
  --python_out=python/laminardb_process/laminardb_process \
  --pyi_out=python/laminardb_process/laminardb_process \
  crates/laminar-db/proto/process_worker.proto
```
