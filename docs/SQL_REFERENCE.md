# SQL Dialect Reference

> A guide to LaminarDB's SQL dialect: common mistakes, working patterns and tested examples.

LaminarDB uses [Apache DataFusion](https://datafusion.apache.org/) as its SQL engine. Most standard SQL works, but streaming operations differ from other streaming databases such as Flink SQL and ksqlDB. The examples in this reference are tested in LaminarDB embedded mode; sections that apply only to the server or to a cluster say so.

---

## Quick Reference

| What you might try | What works | Notes |
|---|---|---|
| `TUMBLE_START(ts, ...)` | `tumble(ts, ...)` | Returns `Timestamp(Millisecond)` directly |
| `FIRST(price)` / `LAST(price)` | `first_value(price)` / `last_value(price)` | DataFusion aggregate function names |
| `ts - INTERVAL '10' SECOND` | `ts - INTERVAL '10' SECOND` | Native on `TIMESTAMP` columns since v0.20.1 |
| `CASE WHEN ... THEN vol ELSE 0` | `CASE WHEN ... THEN vol ELSE CAST(0 AS BIGINT)` | ELSE branch must match column type |
| `SHOW TABLES` | `SHOW SOURCES` / `SHOW STREAMS` | LaminarDB uses source/stream terminology |
| `date_trunc('hour', ts)` | `date_trunc('hour', ts)` | Available via DataFusion built-ins |
| `UNNEST(array_col)` | `UNNEST(array_col)` | Available via DataFusion built-ins |

---

## Sources

Columns can be omitted for metadata-capable or built-in source formats. Creation
resolves a validated contract, and durable deployments commit it before activation.
Explicit columns remain authoritative. See [connector schema resolution](SCHEMA_RESOLUTION.md)
for format policies, query-derived sinks, sampling and recovery/migration behaviour.

Create data sources using `CREATE SOURCE`. Event-time columns must be
declared as `TIMESTAMP`. LaminarDB uses Arrow `Timestamp(_)` internally
at any precision and rescales to milliseconds via the Arrow cast kernel.

```sql
CREATE SOURCE trades (
    account_id VARCHAR NOT NULL,
    symbol     VARCHAR NOT NULL,
    side       VARCHAR NOT NULL,
    price      DOUBLE NOT NULL,
    volume     BIGINT NOT NULL,
    order_ref  VARCHAR NOT NULL,
    ts         TIMESTAMP NOT NULL,
    WATERMARK FOR ts AS ts - INTERVAL '5' SECOND
)
```

Note: `TIMESTAMP` in DDL maps to `Timestamp(Microsecond, None)` on the
Arrow side. Connectors that produce their own schemas (OTel, Kafka+Avro,
CDC) may use a different precision (nanosecond for OTel's
`_laminar_received_at`, millisecond for CDC's `_ts_ms`); all precisions
compose correctly with `INTERVAL` arithmetic and window functions.

For a direct source, `INSERT INTO ... VALUES` accepts a signed integer Unix
epoch microsecond literal for a `TIMESTAMP` column. For example,
`INSERT INTO events VALUES ('a', 60, 100000)` inserts an event at 0.1 seconds
after the epoch. String timestamp literals are not accepted by this insertion
path.

A FIX session source (`fix` feature) declares every column and maps it to a tag path; see
[FIX source](FIX_SOURCE.md) for options, the mapping grammar, and the recovery contract:

```sql
CREATE SOURCE fills (
    exec_id       VARCHAR NOT NULL,
    last_px       DECIMAL(18, 8),
    transact_time TIMESTAMP NOT NULL,
    party_ids     ARRAY<VARCHAR>,
    _fix_seq_num  BIGINT NOT NULL,
    WATERMARK FOR transact_time AS transact_time - INTERVAL '2' SECOND
) FROM FIX (
    host = 'fix.venue.example', port = '9443',
    'sender.comp.id' = 'LAMINAR', 'target.comp.id' = 'VENUE',
    password = '${FIX_PASSWORD}',
    'dictionary.path' = '/etc/laminardb/fix/venue-FIX44.xml',
    messages = '8', 'journal.path' = '/var/lib/laminardb/fix/venue',
    'column.exec_id' = '17', 'column.last_px' = '31',
    'column.transact_time' = '60', 'column.party_ids' = '453.448'
)
```

FpML documents (`fpml` feature) arrive through the files, Kafka, RabbitMQ, or IBM MQ source with
`FORMAT FPML`; a projection profile supplies the schema, so declare at most a watermark. A FIX
source reads them from a field such as SecurityXML with `'fpml.field' = '1185'` and appends them as
an `fpml` struct column. See [FpML source](FPML_SOURCE.md) for profiles, options, and the recovery
contract:

```sql
CREATE SOURCE rates (
    WATERMARK FOR creation_time_utc AS creation_time_utc - INTERVAL '1' SECOND
) FROM FILES (
    'path' = '/data/fpml', 'fpml.profile' = 'fpml-5-13-confirmation-rates'
) FORMAT FPML;
```

**Rust side:**
```rust
#[derive(Record)]
pub struct Trade {
    pub account_id: String,
    pub symbol: String,
    pub side: String,
    pub price: f64,
    pub volume: i64,
    pub order_ref: String,
    #[event_time]
    pub ts: i64,  // epoch microseconds; the record macro handles the Arrow mapping
}
```

---

## Window Types

### TUMBLE (Fixed windows)

Non-overlapping windows of fixed size. Every event belongs to exactly one window.

```sql
CREATE STREAM ohlc AS
SELECT symbol,
       tumble(ts, INTERVAL '5' SECOND) AS window_start,
       first_value(price) AS open,
       MAX(price) AS high,
       MIN(price) AS low,
       last_value(price) AS close,
       SUM(volume) AS volume,
       COUNT(*) AS trade_count
FROM trades
GROUP BY symbol, tumble(ts, INTERVAL '5' SECOND)
```

**Window offset for timezone alignment:**

```sql
-- Tumble with 8-hour offset (align to UTC+8 day boundaries)
SELECT symbol,
       tumble(ts, INTERVAL '1' HOUR, INTERVAL '8' HOUR) AS window_start,
       COUNT(*) AS trade_count
FROM trades
GROUP BY symbol, tumble(ts, INTERVAL '1' HOUR, INTERVAL '8' HOUR)
```

**Key points:**
- Use lowercase `tumble()`. `TUMBLE()` also works, but lowercase is canonical.
- `tumble()` returns `Timestamp(Millisecond)` directly. There is no `TUMBLE_START()` function.
- Optional third argument for timezone offset alignment
- Window closes when watermark passes window end

### HOP (Sliding windows)

Overlapping windows: each event appears in multiple windows. Useful for smoothing/baselines.

```sql
CREATE STREAM vol_baseline AS
SELECT symbol,
       SUM(volume) AS total_volume,
       COUNT(*) AS trade_count,
       AVG(price) AS avg_price
FROM trades
GROUP BY symbol, HOP(ts, INTERVAL '2' SECOND, INTERVAL '10' SECOND)
```

**Key points:**
- First interval = slide, second interval = window size
- Each event appears in `size / slide` windows (here: 10/2 = 5)
- More output rows than TUMBLE. Plan downstream capacity accordingly.

### SESSION (Gap-based windows)

Windows that close after a period of inactivity. Groups bursts of events.

```sql
CREATE STREAM rapid_fire AS
SELECT account_id,
       COUNT(*) AS burst_trades,
       SUM(volume) AS burst_volume,
       MIN(price) AS low,
       MAX(price) AS high
FROM trades
GROUP BY account_id, SESSION(ts, INTERVAL '2' SECOND)
```

**Key points:**
- Session closes when watermark passes `last_event_ts + gap_duration`
- Useful for detecting bursts/spikes in per-entity activity
- Each entity (GROUP BY key) has independent sessions

### The time column of a window

A window with `EMIT ON WINDOW CLOSE` or `EMIT FINAL` closes on the watermark of its input, so it has to
use the event-time column that the watermark is declared on. `CREATE` refuses a window over another
column, except in the cases listed below, because the window can close before its rows arrive. Renaming
the column in a stream, a subquery, a join or one side of a `UNION ALL` does not change that:

```sql
CREATE SOURCE trades (symbol VARCHAR, booked_at TIMESTAMP, ts TIMESTAMP,
    WATERMARK FOR ts AS ts - INTERVAL '5' SECOND);

-- Refused: no watermark follows 'booked_at'. Window on ts, or declare WATERMARK FOR booked_at.
CREATE STREAM per_minute AS
SELECT symbol, COUNT(*) AS trades
FROM trades
GROUP BY symbol, tumble(booked_at, INTERVAL '1' MINUTE)
EMIT ON WINDOW CLOSE;
```

To window the same data by two columns, create a source for each, with its own watermark.

A cluster needs the event-time column itself. An embedded database and a single-node server also accept
the following windows, so there a successful `CREATE` does not prove that a watermark follows the time:

- A window over a time computed from the event time, such as `ts - INTERVAL '1' HOUR`. A row is late when
  the watermark of `ts` has already closed the window that the computed time falls in.
- A window over a time that `CREATE` cannot judge: one that reads no column, such as `proctime()`, one
  from a subquery in the `SELECT` list, or a column of a source without a declared watermark.
- A window that a checkpoint already holds. The pipeline warns when it starts. A checkpoint on an object
  store records no definitions, so once one has committed there, new windows are accepted too.
- A stream created before its input. The pipeline warns when it starts, or when the window drops its
  first rows.

### Late rows and `ALLOW LATENESS`

With `EMIT ON WINDOW CLOSE`, a window closes when the watermark reaches its end. A row that
arrives for a closed window is dropped, counted in `window_late_dropped_total` and reported by a
warning in the log, at most every 10 seconds for each window.
`ALLOW LATENESS` keeps each window open for longer:

```sql
CREATE STREAM per_minute AS
SELECT symbol, tumble(ts, INTERVAL '1' MINUTE) AS window_start, COUNT(*) AS trades
FROM trades
GROUP BY symbol, tumble(ts, INTERVAL '1' MINUTE)
EMIT ON WINDOW CLOSE ALLOW LATENESS INTERVAL '30' SECOND
```

- Each window is emitted once, when the watermark reaches its end plus the lateness.
- The clause must follow `EMIT ON WINDOW CLOSE`. `CREATE` rejects it with `EMIT FINAL` (which
  drops late rows), with any other `EMIT` mode, on a query without a window, and in cluster mode.
  `LATE DATA TO` is rejected too.

### Windows over windows

A closed `TUMBLE` or `HOP` window's output carries one event-time column, and its watermark
trails the watermark its windows close at, so a window over that column never receives a row
after the window that row belongs to has closed:

- When the upstream projects `tumble_end` or `hop_end`, that end column is its event time, and its
  watermark trails by the allowed lateness.
- Otherwise, when it projects `tumble(...)` or `hop(...)`, that start column is its event time, and
  its watermark also trails by the window size.

`CREATE` rejects a window over a window stream that groups by any other column, and a window over a
session window or over a window that projects no boundary, which carry no event time.

### `UNION ALL` over event-time inputs

A `UNION ALL` carries its inputs' event-time column when every branch is a projection or filter
over one append-only input that forwards that input's event-time column unchanged to the same
output column, with the same type, and every input's column comes from the same kind of operator
(a source, an interval join, a closed window, or a [process function](#process-functions-in-a-pipeline)).
Its watermark is the lowest of its inputs' watermarks; an input that is idle does not hold it back.
A window or an interval join may then read the union on that column, and an append-only view over it
keeps an interval on it.

```sql
CREATE STREAM all_trades AS
  SELECT symbol, price, ts FROM nyse_trades
  UNION ALL
  SELECT symbol, price, ts FROM lse_trades;

CREATE STREAM bars AS
  SELECT symbol, tumble(ts, INTERVAL '1' MINUTE) AS minute, MAX(price) AS high
  FROM all_trades
  GROUP BY symbol, tumble(ts, INTERVAL '1' MINUTE)
  EMIT ON WINDOW CLOSE;
```

A union that computes the column in any branch, places it in different columns, or mixes kinds of
operators carries no event time. In cluster mode see [Cluster SQL boundary](#cluster-sql-boundary).

### Process functions in a pipeline

A [process function](../crates/laminar-db/README.md#stateful-process-functions) reads a source or an
append-only stream that carries the function's event-time column: a projection, filter or `UNION ALL`
that forwards it, an interval join, a closed window, or the output of another function. Several
functions can read one source or stream.

Each output of a function carries the event-time column that its manifest declares. Windows, interval
joins, `UNION ALL`, views with a time-based retention and other functions read it like the column of a
source. The stream of dead letters carries none: its rows are not in event-time order, and a window
over it is rejected.

A pipeline without checkpoints, or before its first one, runs every function that is registered, or
that the server's configuration names. After that, a topology change adds and drops them:

```sql
CREATE STREAM activity AS SELECT * FROM laminar_process('events');
```

```sql
DROP STREAM activity;
```

`CREATE STREAM` names the main output and the input of a registered function. It creates all its
outputs, and the function starts empty at the checkpoint of the change. It takes no other columns,
filter or clause. `DROP STREAM` drops all the outputs with the state, and is refused while something
still reads one of them. One change can create a function with its readers, or drop them together, but it
cannot both create and drop a function: do that in two changes. In a cluster every node needs the
function first. See
[adding and dropping a function](../python/laminardb_process/README.md#adding-and-dropping-a-function).

In a cluster a window over an output needs a source with a bounded watermark below the function, as a
window over that source does. A node that reads no rows does not count as idle for the readers of a
function, so a window over it closes once the function's watermark has passed the window on every
node. A function that reads a stream counts as a remote exchange, of which a
[cluster pipeline](#cluster-sql-boundary) may have three.

---

## Joins

Local and cluster joins use the same vnode state, checkpoint, recovery, and rebalance lifecycle
under at-least-once and exactly-once delivery. The bounded path supports `INNER`, `LEFT`, `RIGHT`,
`FULL`, `LEFT SEMI`, `RIGHT SEMI`, `LEFT ANTI`, and `RIGHT ANTI` for append-only inputs and for the
certified mutable-source route described below.

A join between streams runs at a statement's top level, or in a stage the planner splits out (see
[Nested aggregates and aggregates over a join](#nested-aggregates-and-aggregates-over-a-join)).
In every mode `CREATE` refuses the following, because each would see only the rows of one cycle:
- a join between streams anywhere else: inside a subquery, a CTE or a set operation branch;
- a subquery expression (`IN`, `EXISTS` or a scalar subquery) that reads a stream;
- `INTERSECT`, `EXCEPT` or `UNION` without `ALL` between two streams.

Write the join as a named stream and read that stream. A subquery may still join a reference table,
and `IN (SELECT ... FROM <reference table>)` still filters.

### Bounded event-time join

Join two sources within a time window. Both sources must have compatible timestamps.

```sql
CREATE STREAM suspicious_match AS
SELECT t.symbol AS symbol,
       t.price AS trade_price,
       t.volume AS volume,
       o.order_id AS order_id,
       o.account_id AS account_id,
       o.side AS side,
       o.price AS order_price,
       t.price - o.price AS price_diff
FROM trades t
INNER JOIN orders o
ON t.tenant_id = o.tenant_id
AND t.symbol = o.symbol
AND o.ts BETWEEN t.ts AND t.ts + INTERVAL '10' SECOND;
```

**Key points:**

- Each input must carry a watermark on its `TIMESTAMP NOT NULL` event-time column: a source that
  declares it, or an append-only stream that carries it (a projection, filter or `UNNEST` that
  forwards it unchanged, also through subqueries, another interval join, a closed window, or a
  [process function](#process-functions-in-a-pipeline)). Append-only pairs use the ordinary path. If
  either input is a mutable connector, both connectors must expose ordered deterministic row positions and a replayable recovery contract.
- Append-only bounded intervals retain live hot-add support in a running local checkpoint-disabled
  pipeline; their post-projection is initialised before the first cycle can route or retain input.
  Mutable bounded intervals and consumers of their changelog are fixed startup topology and must be
  created while stopped.
- A keyed-upsert input needs an explicit primary key containing every equality key and its
  event-time column. A full-changelog input needs one exact trailing non-null `BIGINT __weight`;
  append-only and keyed-upsert source schemas cannot declare that column.
- A mutable source may feed only its admitted bounded joins. Mutable joins do not admit pushed-down
  source predicates, volatile projection/filter functions, or explicit references/aliases for the
  engine-owned `__weight` column. Their output is a full changelog, so every downstream projection
  preserves the trailing weight and external sinks must declare full-changelog support.
- In local and single-node recoverable runtime, a changelog may enrich against a static reference
  table whose snapshot is checkpointed. Process-local `INSERT INTO` is available only when local
  checkpointing is disabled; recoverable deployments load reference data before intake and restore
  the checkpointed image. Cluster execution rejects this enrichment until every participant and
  future owner can bind the same snapshot identity. This ensures a later retraction joins the same
  dimension values as its original insertion.
- Equality keys may contain one or more ordered `VARCHAR`/`BIGINT` columns. Types must match at each
  position; SQL `NULL` keys do not match.
- The directional predicate is `right.ts BETWEEN left.ts AND left.ts + positive_finite_bound`.
- Every projected expression needs an explicit alias, including columns whose names are unique;
  every projected or filtered column must also use its left/right input qualifier. Nested
  projection/filter subqueries are not supported by the flattened pair projection.
- Outer and anti unmatched rows become final only when the opposite input watermark closes their
  possible match interval.
- Cross, unbounded, general non-equality, and intermediate-input joins fail closed on this bounded
  stream-stream path, and so does a join of three or more inputs unless it is a chain of interval
  joins over named inputs, which is split into stages (below). `FOR SYSTEM_TIME AS OF` and
  `TEMPORAL PROBE JOIN` use the separate managed vnode-keyed temporal path for one direct `INNER`
  or `LEFT` join in single-node and cluster mode. `ASOF JOIN` is not an alias; use
  `FOR SYSTEM_TIME AS OF`.

To aggregate rows from any of the eight kinds, name the join output and create a separate keyed
aggregate stage:

```sql
CREATE STREAM matched AS
SELECT t.account_id AS account_id, t.volume AS volume
FROM trades t
INNER JOIN orders o
ON t.account_id = o.account_id
AND o.ts BETWEEN t.ts AND t.ts + INTERVAL '10' SECOND;

CREATE STREAM matched_totals AS
SELECT account_id, SUM(volume) AS total_volume, COUNT(*) AS match_count
FROM matched
GROUP BY account_id;
```

The same aggregate may be written over the join in one statement; it is split into the same two
stages (see [Nested aggregates and aggregates over a join](#nested-aggregates-and-aggregates-over-a-join)).
A cycle that would exceed 262,144 output rows or 64 MiB causes a terminal controlled failure;
operators cannot resume or spill that fanout.

### Temporal ASOF join

```sql
CREATE STREAM valued_trades AS
SELECT t.trade_id AS trade_id, q.price AS quote_price
FROM trades t
LEFT JOIN quotes FOR SYSTEM_TIME AS OF t.ts AS q
  ON t.symbol = q.symbol;
```

This direct two-input path supports `INNER` and `LEFT`. The left source must be append-only; the
right source must declare its equality keys as a primary key and may be append-only or keyed-upsert.
Both event-time columns require watermarks. A result becomes final only after the right watermark
passes its probe time. Configure `server.temporal_join_idle_history_retention` to bound version
history when an input idles. The same rules apply in single-node and cluster mode.

### Lookup tables

A lookup table holds reference rows under a one-column key, for enriching a stream with `JOIN`,
or with `LEFT JOIN` to keep stream rows that have no match:

```sql
CREATE LOOKUP TABLE instruments (
    symbol VARCHAR NOT NULL,
    venue  VARCHAR NOT NULL,
    PRIMARY KEY (symbol)
) WITH (
    'connector' = 'postgres',
    'host'      = 'refdata.example',
    'database'  = 'refdata',
    'user'      = 'laminar',
    'table'     = 'public.instruments'
);

CREATE STREAM enriched_orders AS
SELECT o.symbol, o.qty, i.venue
FROM orders o
LEFT JOIN instruments i ON o.symbol = i.symbol;
```

```sql
CREATE LOOKUP TABLE [IF NOT EXISTS] <name> (<column definitions>, PRIMARY KEY (<column>)) WITH (...)
DROP LOOKUP TABLE [IF EXISTS] <name>
```

- The `WITH` clause is required, and the primary key must be exactly one column. With a connector
  that reports its schema, the column list may hold only the `PRIMARY KEY`; see
  [connector schema resolution](SCHEMA_RESOLUTION.md).
- `CREATE OR REPLACE LOOKUP TABLE` is refused; drop the table and create it again.
- Embedded and single-node mode only: a cluster refuses `CREATE LOOKUP TABLE`.
- Aggregate before you enrich: a windowed aggregate over a lookup join is not supported. Put the
  window in one stream and join that stream's output to the lookup table in the next.
- A database with checkpointing, which includes every server, refuses a password, token or other
  secret in a lookup table's options or connection URI, even as a `${VAR}` reference. Use a
  database role that needs no password from the LaminarDB host, or a database without
  checkpointing. A user name in a URL's `user@host` part also counts as a secret, so name the
  role with `?user=` or the `host=... user=...` form instead.

| Option | Default | Meaning |
|---|---|---|
| `connector` | required | `static`, `postgres`, `mongodb`, `delta-lake` or `iceberg`. The connector's own options, such as `table` above, go in the same clause. |
| `strategy` | `replicated` | `replicated` loads a snapshot of the whole table into memory. `on-demand` fetches the keys each batch needs from the connector and caches them. |
| `cache.memory` | `64mb` | `on-demand` only: the cache's size in bytes, with an optional `b`, `kb`, `mb`, `gb` or `tb` suffix. |
| `cache.ttl` | none | `on-demand` only: seconds after which a cached row is fetched again. Without it, a row stays cached until it is evicted for space. |
| `pushdown` | `auto` | `auto`, `enabled` (also `true` or `on`) or `disabled` (also `false` or `off`): whether `WHERE` and `ON` predicates on the table's columns may be passed to the connector instead of being evaluated by the engine. |

`cache.disk` is refused, because the on-demand cache is held in memory only.

Each connector supports these strategies:

| Connector | `replicated` | `on-demand` | Build feature |
|---|---|---|---|
| `static` | yes | no | none |
| `postgres` | yes | yes | `postgres-cdc` |
| `mongodb` | no | yes | `mongodb-cdc` |
| `delta-lake` | yes | yes | `delta-lake` |
| `iceberg` | yes | yes | `iceberg` |

A `static` table reads from no external system. Fill it with `INSERT INTO <name> VALUES (...)` while the
pipeline is stopped, in a database without checkpointing. An `on-demand` table is refused under
exactly-once delivery, because the rows it fetches are not checkpointed.

---

## Aggregation Patterns

### CASE WHEN inside aggregates

Split aggregations by condition within a single stream:

```sql
CREATE STREAM wash_score AS
SELECT account_id,
       symbol,
       SUM(CASE WHEN side = 'buy' THEN volume ELSE CAST(0 AS BIGINT) END) AS buy_volume,
       SUM(CASE WHEN side = 'sell' THEN volume ELSE CAST(0 AS BIGINT) END) AS sell_volume,
       SUM(CASE WHEN side = 'buy' THEN 1 ELSE 0 END) AS buy_count,
       SUM(CASE WHEN side = 'sell' THEN 1 ELSE 0 END) AS sell_count
FROM trades
GROUP BY account_id, symbol, TUMBLE(ts, INTERVAL '5' SECOND)
```

**Key point:** The `ELSE` branch must match the column type. Use `CAST(0 AS BIGINT)` when summing BIGINT columns. `ELSE 0` alone produces INT32, causing a type mismatch.

### Computed columns

Arithmetic in SELECT works inline:

```sql
SELECT symbol,
       MAX(price) - MIN(price) AS price_range,
       AVG(price) * COUNT(*) AS notional
FROM trades
GROUP BY symbol, tumble(ts, INTERVAL '5' SECOND)
```

### Managed aggregate functions

The non-windowed managed path used by named join outputs in local and cluster mode supports these
non-`DISTINCT` aggregates:

| Function | Notes |
|----------|-------|
| `COUNT(*)` / `COUNT(col)` | Row/non-null count |
| `SUM(col)` | Sum (respects type) |
| `AVG(col)` | Average (returns DOUBLE) |
| `MIN(col)` / `MAX(col)` | Min/max |

`first_value` and `last_value` are available on supported local window paths, not on the distributed
named-aggregate path. `DISTINCT` aggregates over changelog inputs remain rejected. `MIN` and `MAX`
over a changelog (an `EMIT CHANGES` aggregate, a changelog view, or a CDC or change-feed source)
keep each value a group holds with its net weight, so retracting the current extreme falls back
to the next one; that state counts towards the memory budgets like other retained state. In
cluster mode a global (ungrouped) `MIN` or `MAX` over a changelog has every node send its rows to
the owner of vnode 0, which holds every value, so that one node applies the whole input. Mutable
bounded-join output can feed `COUNT`, `SUM`, and `AVG` aggregate stages or a full-changelog sink;
append-only join output keeps the ordinary row stream.

### Nested aggregates and aggregates over a join

A `CREATE STREAM` or `CREATE MATERIALIZED VIEW` that no single operator can run is split into
internal stages named `<name>$stage<n>`, each admitted by the rules for its own shape in every
mode:

```sql
-- A join stage, then a keyed aggregate over it.
CREATE STREAM matched_totals AS
SELECT t.account_id AS account_id, SUM(t.volume) AS total_volume
FROM trades t
INNER JOIN orders o
ON t.account_id = o.account_id
AND o.ts BETWEEN t.ts AND t.ts + INTERVAL '10' SECOND
GROUP BY t.account_id;

-- An aggregate stage that emits changes, then an aggregate over its changelog.
CREATE STREAM accounts_by_trade_count AS
SELECT trade_count, COUNT(*) AS accounts
FROM (SELECT account_id, COUNT(*) AS trade_count FROM trades GROUP BY account_id)
GROUP BY trade_count
EMIT CHANGES;

-- The same split under a view, which keeps only the outer aggregate's rows.
CREATE MATERIALIZED VIEW trade_count_histogram AS
SELECT trade_count, COUNT(*) AS accounts
FROM (SELECT account_id, COUNT(*) AS trade_count FROM trades GROUP BY account_id)
GROUP BY trade_count;
```

- An aggregate over one two-way join reads a join stage that projects each input column the
  aggregate uses as `<qualifier>_<column>` (`t.volume` becomes `t_volume`). Every column the
  aggregate reads must carry its input qualifier, and `WHERE` filters the join stage.
- An aggregate over a subquery in `FROM` that aggregates or joins reads that subquery as a stage.
  An aggregating subquery emits changes, so the outer aggregate supports `COUNT`, `SUM` and `AVG`
  but not `MIN` or `MAX`. In cluster mode a windowed subquery is rejected, because cluster windows
  emit only closed windows.
- In cluster mode an aggregate reads any other subquery in `FROM` as a stage too, so a projection,
  filter or `UNNEST` beneath it runs before its rows move to the aggregate's nodes. In embedded and
  single-node mode one operator runs such a query.
- No subquery with a column alias list (`AS t(x)`) or a set operation such as `UNION ALL` is
  staged, so cluster mode rejects an aggregate over one. Name the columns inside the subquery, or
  write it as a named stream.
- In any mode an aggregate or window cannot read a `DISTINCT`, a row limit or a window function
  below it in the same statement, through a CTE or a subquery: each cycle would apply it to its own
  rows alone. A subquery that only deduplicates is not staged, so `FROM (SELECT DISTINCT ...)` is
  refused too. To count each key once, group in the subquery with an aggregate function, as
  `trade_count_histogram` above does.
- An aggregate or window cannot `UNNEST` in its own `SELECT` in any mode. `UNNEST` in a named
  stream that the aggregate reads, or that reads the aggregate; in cluster mode a subquery that
  unnests below the aggregate also works, because it becomes a stage.
- Stages belong to their stream or view. `SHOW STREAMS` and `SUBSCRIBE` see only the stream,
  `DROP STREAM` or `DROP MATERIALIZED VIEW` removes its stages, and no other statement may read,
  drop or create a `$stage` name. A failed `CREATE` removes the stages it created.
- A join's output carries one event-time column, the time column of a side present on every
  output row when the join projects it unchanged: for `INNER` the left one, otherwise the right
  one; the left one for `LEFT`, `LEFT SEMI` and `LEFT ANTI`; the right one for `RIGHT`,
  `RIGHT SEMI` and `RIGHT ANTI`. A `FULL` join's output carries none. Its watermark trails the
  inputs' by the join bound, so a window or another interval join can read that column without
  late rows.
- A chain of interval joins over three or more named inputs (`a JOIN b ON .. JOIN c ON ..`, each
  `ON` with a `BETWEEN` bound) is split into one stage per join: the first joins `a` and `b`, and
  each later one joins the stage before it with the next input. Each stage projects the columns
  read after it as `<qualifier>_<column>`, so every column must carry its input qualifier. Without
  an aggregate the stream itself runs the last join and `WHERE` filters it; an aggregate or window
  reads the last join's stage, which `WHERE` filters.
- Each later join's `BETWEEN` must bound its time by the event-time column of the stage it reads,
  chosen as for any join output (above) among the columns the stage projects. An inner join's
  stage carries its left input's time column when anything after the join reads it, otherwise its
  right input's: a chain whose second join is bounded by `b.ts` in `a JOIN b ON .. b.ts BETWEEN
  a.ts AND ..` works only if nothing after the first join reads `a.ts`. Otherwise `CREATE` fails
  and names the column the stage carries.
- A window over a join or a chain in the same statement reads the last join's stage. In cluster
  mode it must window on the time column that stage carries.
- Other joins of three or more inputs, such as one with a lookup or temporal table, `USING`, or a
  subquery input, need named two-way stages.

### Spreading a hot key

In cluster mode every row of a group key goes to the node that owns the key's vnode, so one
frequent key loads one node. Aggregate in two stages with a salt: the first stage groups by the
key and the salt, which spreads the key's rows over the nodes that own the salted groups; the
second adds the per-salt results back up.

```sql
CREATE STREAM symbol_volume_salted AS
SELECT symbol, account_id % 8 AS salt, COUNT(*) AS trades, SUM(volume) AS volume
FROM trades
GROUP BY symbol, account_id % 8
EMIT CHANGES;

CREATE STREAM symbol_volume AS
SELECT symbol, SUM(trades) AS trades, SUM(volume) AS volume
FROM symbol_volume_salted
GROUP BY symbol
EMIT CHANGES;
```

- The salt must vary within the hot key; a column that is constant per key spreads nothing.
- The second stage reads changes: at most two rows per salted group per cycle instead of every row
  of the key.
- `COUNT` becomes a `SUM` of counts and `SUM` a `SUM` of sums. For an average, keep both and
  divide when reading, because an aggregate stage cannot compute `SUM(volume) / SUM(trades)`.
  `MIN` becomes a `MIN` of minimums and `MAX` a `MAX` of maximums; the second stage keeps every
  salted group's current extreme so it can take one back.
- The salted stage is one more remote exchange (a pipeline may have three below its sources) and
  adds one cycle of latency.

### Streaming UDFs

| Function | Returns | Use |
|----------|---------|-----|
| `tumble(ts, size)` | `Timestamp(Millisecond)` (window start) | `GROUP BY tumble(...)` |
| `tumble(ts, size, offset)` | `Timestamp(Millisecond)` | Timezone-aligned window boundaries |
| `tumble_end(ts, size)` | `Timestamp(Millisecond)` | Explicit window-end column in `SELECT` |
| `hop(ts, slide, size)` / `slide(ts, size, slide)` | `Timestamp(Millisecond)` | Sliding / hopping windows |
| `hop_end(ts, slide, size)` | `Timestamp(Millisecond)` | Window end for hop |
| `session(ts, gap)` | `Timestamp(Millisecond)` | Session windows |
| `cumulate(ts, step, max_size)` | `Timestamp(Millisecond)` | Cumulating windows (parsed; pipeline support pending) |
| `cumulate_end(ts, step, max_size)` | `Timestamp(Millisecond)` | Cumulating window end |
| `proctime()` | `Timestamp(Millisecond)` | Processing-time stamp at evaluation |

---

## Sinks and Subscriptions

After creating a stream, create a sink and subscribe to get results in Rust:

```sql
CREATE SINK ohlc_sink FROM ohlc
```

Sink input must be a named source or stream; inline `CREATE SINK ... FROM (SELECT ...)` queries are
rejected until they have a named graph node and the same schema/changelog admission. A stream that
carries `__weight` requires a sink whose connector contract supports full changelogs; the runtime
passes positive and negative weights through unchanged and fails closed if the weight is missing or
malformed.

A connector sink may read a source directly in embedded and single-node mode; cluster mode
requires a stream between them. A keyed-upsert source (for example MongoDB CDC
`output.mode=document`) can feed direct sinks keyed on exactly the source `PRIMARY KEY`, when
nothing else reads it: they receive the source columns plus `_op` (`U` = put, `D` = key-only delete).
PostgreSQL `write.mode=upsert` with `changelog.mode=true` and Delta `write.mode=upsert` qualify.
Otherwise the source must be owned by a route that keeps keyed state (a temporal-join right side
or a bounded interval join); sink filters and plain streams over it are rejected before any I/O.

```rust
#[derive(FromRow)]
pub struct OhlcRow {
    pub symbol: String,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
}

let mut sub = db.subscribe::<OhlcRow>("ohlc").await?;

// Poll for results without blocking; `sub.next_frame().await` waits instead.
while let Some(rows) = sub.poll()? {
    for row in &rows {
        println!("{}: O={} H={} L={} C={}", row.symbol, row.open, row.high, row.low, row.close);
    }
}
```

`FromRow` fills each field from the column with the same name, or the name given in
`#[column("...")]`, so alias SQL expressions to match the struct. An `i64` field needs a
`BIGINT` column; cast a window's `TIMESTAMP` first.

### Kafka

Kafka partitions do not decide aggregation groups. Every row is routed by its `GROUP BY` key, so
rows with the same key aggregate into one group even when they arrive on different partitions:

```sql
CREATE SOURCE orders (id BIGINT NOT NULL, customer BIGINT NOT NULL, amount BIGINT NOT NULL)
FROM KAFKA ('bootstrap.servers' = 'broker:9092', 'topic' = 'orders',
            'group.id' = 'orders-app', 'startup.mode' = 'earliest',
            'latency.profile' = 'low_latency') FORMAT JSON;

CREATE MATERIALIZED VIEW customer_totals AS
SELECT customer, SUM(amount) AS total, COUNT(*) AS orders FROM orders GROUP BY customer;

-- One record per change; the newest record per customer is the current total.
CREATE SINK customer_totals_out FROM customer_totals INTO KAFKA (
    'bootstrap.servers' = 'broker:9092', 'topic' = 'customer-totals',
    'key.column' = 'customer', 'key.format' = 'text',
    'envelope' = 'upsert', 'partition.count' = '6') FORMAT JSON;
```

`envelope = 'upsert'` writes each key to `murmur2(key) % partition.count` and a NULL value when a
key is deleted; it rejects a topic whose partition count differs, because a changed count would
split one key's history across partitions. Append sinks route keyed records the same way and
spread unkeyed batches across partitions. `latency.profile` (`low_latency`, `balanced`,
`throughput`) supplies batching defaults; explicit options still win.

With exactly-once delivery (`delivery_guarantee: ExactlyOnce` embedded, `delivery =
"exactly_once"` in the server) each Kafka sink also needs `'commit.topic'`, a topic with
`cleanup.policy=compact`. Output then becomes visible to `isolation.level=read_committed` readers
once per committed checkpoint, after a crash at any point included; `read_uncommitted` readers can
also see aborted attempts. In a cluster exactly-once Kafka output also needs `'partition.count'`,
and the leader publishes every node's output for a checkpoint in one transaction. A Kafka source
keyed by message key (key + value = upsert, key + NULL = delete) is not available; use the
Debezium envelope for keyed changes.

### RabbitMQ and IBM MQ

`FROM RABBITMQ` / `INTO RABBITMQ` (`rabbitmq` feature) and `FROM IBMMQ` / `INTO IBMMQ` (`ibmmq`
feature) read queues and write exchanges or queues with at-least-once delivery. Both sources are
commit-coupled: a message is acknowledged (RabbitMQ) or committed (`MQCMIT`) only after the
checkpoint containing it is durable, so they need checkpointing and at-least-once delivery;
exactly-once is not certified for either. In cluster mode each source runs at-least-once on one
node at a time: only the node that owns the source's home vnode opens the queue, and when that
vnode moves to another node, the source moves with it and resumes from the last committed
checkpoint. Messages that checkpoint did not cover stay unacknowledged (RabbitMQ) or are backed
out by the queue manager (IBM MQ) and are delivered again to the next owner. A cluster IBM MQ
source must set `'queue.manager'`, so that the next owner connects to the same queue manager,
and `FORMAT FPML` on either source is rejected in cluster mode. The sinks run on every node as independent at-least-once
writers, like at-least-once Kafka output. `FORMAT RAW` with a `value BYTEA` column keeps payload
bytes exactly; `metadata.columns` appends typed broker metadata after the declared columns.

```sql
CREATE SOURCE orders (id BIGINT, amount DOUBLE) FROM RABBITMQ (
    'url' = 'amqps://broker:5671/sales', 'username' = 'laminar',
    'password' = '${RABBITMQ_PASSWORD}', 'queue' = 'orders',
    'metadata.columns' = 'routing_key,redelivered') FORMAT JSON;

CREATE SINK large_orders FROM big INTO IBMMQ (
    'queue.manager' = 'QM1', 'channel' = 'APP.SVRCONN', 'connection.name' = 'mq1(1414)',
    'username' = 'laminar', 'password' = '${MQ_PASSWORD}', 'queue' = 'ORDERS.LARGE') FORMAT JSON;
```

See [RabbitMQ](RABBITMQ.md) and [IBM MQ](IBMMQ.md) for options, the acknowledgement and commit
boundaries, poison-message handling, and tested behaviour.

### Cluster SQL boundary

Cluster `CREATE STREAM` admits projection, filter and `UNNEST` pipelines over one input (also
through subqueries and CTEs), supported non-windowed keyed aggregates,
the eight bounded join kinds described above, and managed `TUMBLE`, `HOP`, and `SESSION` aggregates.
A cluster window reads a source, or an append-only stream that carries an event-time column: a
projection, `UNNEST` or `UNION ALL` that forwards a source's, an interval join other than `FULL`, a closed
`TUMBLE` or `HOP` window, or the output of a [process function](#process-functions-in-a-pipeline). It windows on that column, requires a bounded watermark on it, and needs
`EMIT ON WINDOW CLOSE` or `EMIT FINAL`. An interval join may read another interval join's stream on
that stream's event-time column. A join output may feed a keyed aggregate or a window, either as a
named stream or in one statement that is split into stages, and a chain of interval joins over three
or more inputs is split the same way. A `UNION ALL` is admitted when every branch forwards one
source event-time column unchanged through projections and filters (see [`UNION ALL` over event-time
inputs](#union-all-over-event-time-inputs)), or every branch that of a process function; each node
unions the rows it holds, and a window or join over it closes on the lowest of its inputs' watermarks. Other multi-input queries, and a union
over a join or window stream or one that drops the event-time column, are rejected with
`[LDB-4007]`. A stream may sit at most three remote exchanges (joins, aggregates, or windows)
downstream of its sources, the depth for which checkpoint pauses are measured; a deeper pipeline is
rejected with `[LDB-4007]`.

Cluster `CREATE MATERIALIZED VIEW` admits the query shapes `CREATE STREAM` admits:

- a keyed or global aggregate view;
- a projection or filter over such a view, keeping or dropping its key columns;
- an append-only view: a projection over a source, a `UNION ALL` of them, a closed window, or an
  interval join;
- a chain of interval joins, an aggregate or window over a join or a chain, or an aggregate over
  an aggregating or joining subquery, split into stages as for a stream.

Each node keeps the result rows of the vnodes it owns, checkpoints them with the aggregate, and
moves them with their vnodes when ownership changes. A view that drops or changes its input's
key places each row by the whole row, so the node that produces a row sends it to the node that
owns it; that counts as one more remote exchange. Each node keeps the part of an append-only
view's log that it produced. When a node leaves, through rebalancing or failure, another node
takes over its log in the next checkpoint without copying it. A topology migration that adds,
replaces or drops other objects keeps every view and its rows. A migration may also add a view
(`CREATE MATERIALIZED VIEW`) or drop one (`DROP MATERIALIZED VIEW` without `CASCADE`), but not
drop and recreate the same view. A new view over an existing aggregate or view starts from that
input's rows at the migration's checkpoint, then follows its later changes; a new view over a
source starts empty there and sees only later rows. A new view over a stream that only reshapes
an aggregate's changes is rejected, because no node keeps that stream's rows; define it over the
aggregate. `LaminarDB::query_committed` on any node reads every view at one committed checkpoint,
from every node's checkpointed state. A node that takes part in no checkpoint (draining, or not
yet assigned) learns of each new checkpoint from the cluster's checkpoint authority within about
a second; after a topology migration it keeps the last checkpoint of its own topology until it
runs the new one. A `SELECT` over pgwire or HTTP on a cluster node reads committed checkpoints in
the same way unless the session asks for the latest cycle, which a cluster node refuses because
it holds only its part of each view (see section 8). `SUBSCRIBE` to a view reads committed
checkpoints in the same way, as described below. [Delivery guarantees](DELIVERY_GUARANTEES.md#materialised-view-reads)
lists what a committed read guarantees and the fault soak that checks it.

An append-only view's interval retention follows one event-time frontier per view, committed
with each checkpoint: the lowest frontier among the nodes whose input is active, never moving
back. Every node keeps the same rows, wherever they were written. A row that arrives behind that
frontier minus the interval is dropped and counted in `mv_rows_below_horizon_total`; embedded and
single-node runtimes count their drops the same way. A `'<n> rows'` retention applies on each
node separately, so a cluster keeps up to `n` rows per node and may keep fewer after a node
leaves; when a node takes over another's log, the adopted rows count as its newest. A cluster
checkpoint retains at most 24,576 view-log segments across all nodes, an even share per node
(8,192 each on three nodes), and a rebalance is refused before it starts when the remaining nodes
could not take over the leaving nodes' logs within their share.

A `SUBSCRIBE` to a materialised view first delivers the view's rows, then each change to them.
A changelog view (an aggregate, or a projection or filter over one) adds an Int64 `__weight`
column. Every snapshot row has weight 1. A change gives each row the amount by which it changed
the row's count, so an update retracts the old row with `-1` and inserts the new one with `+1`,
and a row whose count did not change is not sent. Adding up everything received by weight gives
the view's current rows. An append-only view delivers plain rows: its retained rows, then each
row it keeps. A row leaving its retention is not a change, and a row dropped behind the retention
horizon is never delivered. In embedded and single-node runtimes the snapshot is the view after
the latest cycle and each later cycle's change follows it; `AS OF EPOCH` on a view is rejected
(`0A000`), because a view subscription always starts from the view's rows. Earlier releases sent
a changelog view's whole contents as plain rows after every cycle instead.

In a cluster any node serves a subscription to any view from committed checkpoints. The snapshot
is the view at the newest committed checkpoint, or at `AS OF EPOCH <n>` while checkpoint `n` is
retained, and a progress frame for that epoch follows it. Each later committed checkpoint then
delivers the view's change since the one before, followed by its own progress frame. A changelog
view's change is netted over the whole checkpoint interval, so a row that changes and changes back
between two checkpoints is not sent; rows within one interval arrive in no particular order. An
append-only view delivers the rows each node appended in that interval; rows a node takes over
from a node that left, and segments its log compaction rewrites, are not new rows. A subscription
survives rebalancing, a node leaving, and topology migrations that keep the view. It ends with a
typed error when a migration drops the view, or when it falls so far behind that the checkpoint
it last delivered is no longer retained.

### SUBSCRIBE over the Postgres wire protocol

When the server is started with `pgwire_bind` set, a PostgreSQL client can read a materialised
view or a named stream as it changes:

```sql
SUBSCRIBE <name> [AS OF EPOCH <n>] [WHERE <predicate>]
```

- `<name>` may be a materialised view or a resolved named stream. A bare source is not subscribable. A view's rows arrive as described above.
- The optional `WHERE` clause is compiled by DataFusion against the target's schema and applied per batch before the row reaches the wire. Named streams whose output schema is not resolved reject `WHERE`.
- A subscription has no end, so the server reads it only in bounded steps. Sent as a simple query,
  which is what `psql` sends for a statement typed at its prompt or passed with `-c`, `SUBSCRIBE`
  fails with `0A000` ("continuous pgwire SUBSCRIBE is not supported; use WebSocket or a bounded
  portal/cursor fetch"). Read it through a cursor (below), or through an extended-query portal
  that the client executes with a positive row limit inside a transaction, as `tokio-postgres`
  `query_portal` does. An `Execute` without a
  row limit fails with `0A000`. The subscription opens at the first `Execute`.
- Each row carries the subscribed columns followed by six `VARCHAR` control columns:
  `__laminar_kind` (`data` or `progress`), `__laminar_epoch`, `__laminar_checkpoint_id`,
  `__laminar_log_sequence`, `__laminar_row_index` and `__laminar_through_sequence`. A progress row
  has every subscribed column `NULL`. A reader that falls too far behind is ended with `54000`;
  a failed subscription ends with `XX000`.
- On a single-node server rows arrive after each cycle; in a cluster they become visible only
  after a complete cluster checkpoint commits.
- Cluster `SUBSCRIBE` is supported for materialised views, as described above, and for named, non-windowed managed keyed aggregate streams whose planner certificate binds the aggregate grouping to stable vnode ownership. Stateless streams, raw join output, windowed aggregates, and uncertified plans fail before subscription backend I/O.
- Every cluster server is a gateway over the same shared committed history; clients do not need to locate current vnode owners.
- Cluster ordering is strict and contiguous within each vnode output partition. Fair gateway merging defines no order between partitions and does not imply arrival, event-time, SQL-sort, or global total order.
- Partition sequences describe committed source-log frames. A `WHERE` predicate can remove every row from a frame, so optional frame metadata observed by a filtered client can have non-adjacent partition sequences without indicating that a matching row was skipped.

#### Reconnect without gaps: `RETAIN HISTORY` + `AS OF EPOCH`

Create the stream with bounded history:

```sql
CREATE STREAM positions AS
  SELECT account_id, SUM(pnl) AS total_pnl
  FROM raw_trades
  GROUP BY account_id
  WITH ('retain_history' = '64mb');
```

Local runtimes keep the suffix in a byte-bounded registry. For the supported cluster
aggregate scope, history is a byte-bounded suffix of verified immutable Arrow segments referenced
by authoritative committed checkpoint indexes in shared object storage. Object listing is never
commit authority.

WebSocket consumers receive `progress` frames containing `epoch` and `checkpoint_id`; in a
cluster, a materialised view's data frames also carry `committed_epoch` and `snapshot`. Pgwire
reports the same through its control columns (`__laminar_kind = 'progress'` with
`__laminar_epoch` and `__laminar_checkpoint_id`) without changing the user data schema. Cluster
progress is emitted only after the complete participant roster and partition-frontier vector
commit. Durably record a marker after processing its preceding data, then
resume from the exclusive frontier of that checkpoint:

```sql
SUBSCRIBE positions AS OF EPOCH 42;
```

If epoch `42` was not committed, was pruned, belongs to another generation of the named stream, or
references missing/corrupt history, the server returns a structured terminal error rather than
skipping rows. `AS OF EPOCH` is checkpoint-granular durable replay, not acknowledgement storage for
a named consumer. A disconnect after processing part of the next checkpoint interval can therefore
cause that interval to be delivered again.

A bare `SUBSCRIBE positions` attaches at the current committed tail: rows committed before attachment
are excluded, and rows exposed by later committed checkpoints are delivered.

#### Cursored consumption: `DECLARE` / `FETCH` / `CLOSE`

From `psql`, or any client that sends simple queries, read a subscription through a cursor
inside an explicit transaction. Setting `\set FETCH_COUNT` in `psql` does not change how
`SUBSCRIBE` is sent, so type the cursor statements yourself.

```sql
BEGIN;
DECLARE c CURSOR FOR SUBSCRIBE positions WHERE total_pnl > 0;
FETCH FORWARD 100 FROM c;
FETCH FORWARD 100 FROM c;
CLOSE c;
COMMIT;
```

- `DECLARE`, `FETCH` and `CLOSE` outside a transaction fail with `25001`. `COMMIT` or `ROLLBACK`
  closes every cursor on the connection, so a cursor lasts as long as its transaction.
- A `FETCH` asks for at most 1,024 rows; a larger count fails with `22023`. `FETCH NEXT` and a
  bare `FETCH FORWARD` read one row. `FETCH ALL`, backward and absolute directions fail with
  `0A000`.
- A `FETCH` returns when it has the rows it asked for, when the subscription ends, or after one
  second in which nothing new arrives, with whatever rows it has by then. Rows a `FETCH` did not
  take stay on the cursor for the next one.
- The cursor is forward-only and has the same `WHERE` and `AS OF EPOCH` semantics as a bare
  `SUBSCRIBE`.

---

## Watermarks

Watermarks tell the engine "no more data before this time." Windows emit when the watermark passes the window boundary.

```rust
// Advance watermark on all sources
source.watermark(current_ts + 10_000);  // 10s ahead covers HOP(10s) windows
```

**Key points:**
- Advance watermark on **all** sources (both sides of a join)
- Watermark should be at least `current_ts + largest_window_size`
- HOP(10s) needs watermark 10s ahead; SESSION(2s) needs 2s past last event
- LaminarDB processes in 100ms micro-batch ticks. Results appear after the next tick.

---

## Introspection

### SHOW Commands

List registered sources, sinks, and streams with metadata:

```sql
-- Returns columns: name, connector, format, watermark, ...
SHOW SOURCES;

-- Returns columns: name, input, sql, ...
SHOW SINKS;
SHOW STREAMS;

-- Reconstruct the original DDL for a source or sink
SHOW CREATE SOURCE trades;
SHOW CREATE SINK my_sink;
```

### EXPLAIN

`EXPLAIN CREATE STREAM` also reports how each input reaches the stream and what the stream
provides downstream, without creating it:

```sql
EXPLAIN CREATE STREAM per_symbol AS
  SELECT symbol, COUNT(*) AS n FROM trades GROUP BY symbol EMIT CHANGES;
-- exchange.input.trades  repartition on (symbol Utf8) from arbitrary, append-only, event time ts
-- exchange.output        hash(symbol Utf8), weighted changelog
```

An input is `forward` (rows stay where they are), `repartition on (...)` (rows move to the
owner of their key), `colocated on (...)` (an aggregate whose input is already hashed on its
group key, so no rows move), `gather partials to vnode N` (a global aggregate: in cluster mode
each other node sends one partial row per input batch instead of its rows), or `gather to vnode N`
(a window without a group key, or a global aggregate with a `MIN` or `MAX` over a changelog: the
other nodes send their rows). Join inputs are named
`left:<input>` and `right:<input>`. The output is `hash(...)`, `singleton(...)`, or
`arbitrary`, with its changelog kind: `append-only`, `weighted changelog`, or `running state`
(an aggregate without `EMIT CHANGES`), and `event time <column>` when the rows carry an
event-time column: a source's watermark column, one a projection, `UNNEST` or `UNION ALL` forwards unchanged,
an interval join's time column, a closed window's boundary, or the one a process function declares (see
[Windows over windows](#windows-over-windows), [Bounded event-time join](#bounded-event-time-join) and
[Process functions in a pipeline](#process-functions-in-a-pipeline)).

For a statement that is split into stages, `EXPLAIN` lists each stage's SQL as a
`stage.<name>` row, followed by that stage's `stage.<name>.exchange.*` rows. An aggregate that
groups by exactly the key its join stage is hashed on (that stage's `exchange.output` row) reads
the stage `colocated`, so no rows move between them.

### EXPLAIN ANALYZE

Execute a query and report execution metrics:

```sql
EXPLAIN ANALYZE SELECT symbol, COUNT(*) FROM trades GROUP BY symbol;
-- Returns: rows_produced, execution_time_ms, batches_processed
```

---

## Common Gotchas

### 1. Event-time columns must be `TIMESTAMP`, not `BIGINT`

The event-time path requires a non-null Arrow `Timestamp(_)` column.
Declare `ts TIMESTAMP NOT NULL` (at any precision your connector emits);
numeric and nullable event-time columns fail during admission.

```sql
CREATE SOURCE trades (symbol VARCHAR, price DOUBLE, ts TIMESTAMP NOT NULL,
                      WATERMARK FOR ts AS ts - INTERVAL '5' SECOND);

-- Join predicates on Timestamp columns compose with INTERVAL:
WHERE o.ts BETWEEN t.ts AND t.ts + INTERVAL '10' SECOND
```

If you need an `i64` millis derived column for downstream consumption
(e.g. a dashboard that wants a plain number), cast the Timestamp and
divide by the precision factor:

```sql
CAST(ts AS BIGINT) / 1000   -- Timestamp(Microsecond) → epoch millis
CAST(ts AS BIGINT) / 1000000 -- Timestamp(Nanosecond) → epoch millis
```

### 2. Type mismatch in CASE WHEN

```sql
-- FAILS: ELSE 0 is INT32, volume is BIGINT
SUM(CASE WHEN side = 'buy' THEN volume ELSE 0 END)

-- WORKS: explicit cast
SUM(CASE WHEN side = 'buy' THEN volume ELSE CAST(0 AS BIGINT) END)
```

### 3. Window function names

```sql
-- FAILS
SELECT TUMBLE_START(ts, INTERVAL '5' SECOND), FIRST(price), LAST(price)

-- WORKS
SELECT tumble(ts, INTERVAL '5' SECOND), first_value(price), last_value(price)
```

### 4. FromRow matches columns by name

```rust
// SQL: SELECT symbol, SUM(volume) AS total, AVG(price) AS avg_price

#[derive(FromRow)]
pub struct Summary {
    pub avg_price: f64,    // field order does not matter
    pub symbol: String,
    #[column("total")]
    pub total_volume: i64, // reads the `total` column
}
```

Each field reads the column with its own name, or the name given in `#[column("...")]`. A field
whose column is missing from the result panics when rows are converted, so alias SQL
expressions to match the struct.

### 5. Both sources must advance watermarks for bounded joins

```rust
// WRONG for state finality: unmatched rows cannot finalize and old state cannot be evicted
trade_source.watermark(ts + 10_000);

// CORRECT: advance both
trade_source.watermark(ts + 10_000);
order_source.watermark(ts + 10_000);
```

An inner match can emit before either watermark advances. Both sources must still define and
advance watermarks for bounded state cleanup and for outer or anti unmatched-row finalisation.

### 6. Chained aggregates need `EMIT CHANGES` upstream

Without an `EMIT` clause, an aggregate stream re-emits each updated group on every cycle and never
retracts the earlier value. A downstream aggregate, window, or interval or temporal join would
treat every one of those snapshots as new input, so `CREATE STREAM` and `CREATE MATERIALIZED VIEW`
reject that input. This applies whether the consumer reads the aggregate stream directly or through
projection/filter streams or lookup joins, including a projection declared with `EMIT CHANGES`: an
emit clause changes what an aggregate emits, while a projection or lookup join forwards whatever
its input emits.

```sql
-- WRONG: rejected, per_key re-emits running state
CREATE STREAM per_key AS SELECT k, COUNT(*) AS n FROM events GROUP BY k;

-- CORRECT: per_key emits a retracting changelog
CREATE STREAM per_key AS SELECT k, COUNT(*) AS n FROM events GROUP BY k EMIT CHANGES;
CREATE STREAM histogram AS SELECT n, COUNT(*) AS keys FROM per_key GROUP BY n;
```

A server configuration or sealed cluster catalogue containing this chain is rejected when it is
replayed at startup.

A non-windowed aggregate inside `CREATE MATERIALIZED VIEW` always emits its changelog, global
aggregates included, so an aggregate or projection over a view needs no `EMIT` clause. The same
rule makes a window or join over such a view fail, and a sink that reads the view must accept
full changelogs.

### 7. Append-only views keep rows by a declared retention

A view whose query only appends rows (a projection or filter over a source, a `UNION ALL` of them,
a window with `EMIT ON WINDOW CLOSE` or `EMIT FINAL`, or an interval join) keeps its rows as a log.
With checkpointing, each checkpoint writes the rows appended since the previous one as one segment
beside the checkpoint's state, memory holds only those rows, and `SELECT` reads committed segments
back from the checkpoint store. Retention decides which rows a read returns and which segments later
checkpoints keep:

- `WITH (retention = '<interval>')`, for example `'2 hours'`: rows whose event time is at or after
  the view's watermark minus the interval. The event-time column is the source's watermark column
  when the query forwards it unchanged (a projection or `UNNEST`, or a `UNION ALL` as described in
  [`UNION ALL` over event-time inputs](#union-all-over-event-time-inputs)), an interval join's
  event-time column, or the one a [process function](#process-functions-in-a-pipeline) declares. A
  windowed view keeps rows by the first window column it projects, in `GROUP BY` order:
  - a `TUMBLE` or `HOP` view keeps a window while the window's end is within the interval of the
    watermark its windows close at, less the allowed lateness, whichever boundary it projects;
  - a session view keeps a session while its start is within the interval plus the gap and the
    allowed lateness. A session whose rows span longer than the interval can be behind that
    horizon when it closes; it is then not kept.

  A view that declares nothing keeps 1 hour.
- `WITH (retention = '<n> rows')`: the latest `n` rows. A view without an event-time column (a
  `FULL` join, a join that projects neither time column, or a source without a watermark) must declare
  it.
- `WITH (retention = 'unbounded')`: every row. It needs checkpointing, because without it the
  whole log stays in memory.
- A changelog view rejects `retention`.

```sql
CREATE MATERIALIZED VIEW minute_volume AS
SELECT symbol, tumble(ts, INTERVAL '1' MINUTE) AS window_start, SUM(qty) AS volume
FROM trades GROUP BY symbol, tumble(ts, INTERVAL '1' MINUTE)
EMIT ON WINDOW CLOSE
WITH (retention = '6 hours');
```

Rows waiting for the next checkpoint count against `materialized_view_max_rows` and
`materialized_view_max_bytes`, and a cycle that would exceed them fails instead of dropping rows.
Without checkpointing the whole retained log stays in memory under the same limits. A row whose
event time is NULL is not returned once the view has a watermark. Earlier releases kept the last
1,000 batches of an append view instead.

Each checkpoint adds at most one segment per view. After each checkpoint, a background task
merges consecutive older segments of a view, up to 16 MiB each, into one segment without the rows
its retention no longer keeps, and the next checkpoint writes it in their place; reads do not
change. A view therefore keeps a few dozen segments plus about one per 8 to 16 MiB of retained
rows, whatever its age. One checkpoint retains at most 32,768 segments across all views, so
`unbounded` views can grow to roughly 256 to 512 GiB of encoded rows per node before checkpoints
fail with an error naming the largest view.

### 8. Committed reads see one checkpoint; `freshness` bounds how old it may be

An ad-hoc `SELECT` reads each table as a snapshot, so it may join views with each other and with
sources and reference tables; the streaming join rules apply only to named streaming queries.
It reads views at one of three levels:

- **latest**: every view after the last completed cycle, under one guard. Recovery can roll this
  back. It is the default in embedded and single-node mode, and a cluster node refuses it.
- **committed**: every view at one committed checkpoint, as below. It is the default on a cluster
  node.
- **recent**: a committed read that waits for a checkpoint holding every record written to the
  views' Kafka sources before the read arrived, so a client reads its own writes; see
  `CommittedRead::Recent` below.

The Rust API `LaminarDB::read(sql, level)` takes a `ReadLevel` and returns the rows with the
committed cut it read; `LaminarDB::default_read_level()` gives the mode's default, and
`execute` reads at the latest level. Over pgwire, `SET laminar.read_level = 'latest' |
'committed' | 'recent' | 'default'` and `SET laminar.min_epoch = <n>` apply to the connection, `SHOW
laminar.read_epoch` returns the epoch of its last committed read, and a later committed read on
the connection never reads an earlier epoch. That floor lasts as long as the connection: after a
pipeline is reset to an empty checkpoint store, reconnect, or committed reads wait for an epoch
that will not come and fail after 30 seconds (`57014`). Over HTTP, `POST /api/v1/sql` takes `read_level`
and `min_epoch` fields and a committed response carries `epoch`, `checkpoint_id` and
`taken_at_ms`. Rows reach the reader in order and only as fast as it reads them; a query that
fails part way ends with its error instead of a partial result.

`LaminarDB::query_committed(sql, at)` reads every view a query scans at one committed checkpoint
and returns the checkpoint's epoch and when it was taken:

- `CommittedRead::Latest` reads the newest committed checkpoint.
- `CommittedRead::AtLeast(epoch)` waits for a checkpoint at or after `epoch`. Pass an epoch a
  previous result returned to read no earlier than it.
- `CommittedRead::Exact(epoch)` reads that checkpoint, and fails once checkpoint cleanup retired
  it. Cleanup keeps only the newest checkpoint and any checkpoint a read holds.
- `CommittedRead::Recent { at_least }` asks each source behind the scanned views, through streams
  and views of views, how far its upstream has been written when the read arrives, then reads the
  newest checkpoint at or after `at_least` (0 for none) that holds all of it. Kafka sources with a
  topic list can answer: transaction markers, and under `read_committed` open or aborted
  transactions, are not waited for. A view over any other source, a topic pattern, rows pushed
  through the API, or a process function, which can hold rows back, fails before waiting (`0A000` over pgwire); a source that cannot be asked fails
  with `58000`; when no checkpoint holds every source within 30 seconds, the error names the
  sources still behind (`57014`). Reference tables are looked up, not waited for. With
  `StreamCheckpointConfig::recent_read_interval_ms` (server `[checkpoint] recent_read_interval`),
  shorter than the periodic interval, a read waiting for a checkpoint starts the next one that
  long after the previous one ended instead of waiting the full interval.

Such a result is never rolled back and never mixes checkpoints. It is as fresh as the checkpoint
interval, or for a recent read with `recent_read_interval_ms`, that shorter interval plus one
checkpoint. A committed read needs checkpointing, may scan only materialised views, and holds its
checkpoint for at most 30 seconds, which also bounds the wait for `AtLeast`. A view with a
row-count retention is not exact, because which rows the cap keeps depends on arrival order.
Equality filters on every key column of an aggregate view read only the state of that key's
vnode, and range filters on the event-time column of an append view kept by an interval or
`unbounded` skip segments outside the range.
Decoded checkpoint state is cached up to `materialized_view_read_cache_bytes` (256 MiB).

`WITH (freshness = '<interval>')` declares the most committed reads of a view may lag. `CREATE`
rejects it when checkpoints are manual or disabled, or when it is below the checkpoint interval.
While the newest committed checkpoint is older than a view's freshness, a warning is logged and
`mv_freshness_breaches_total{view}` counts the breach once; `mv_committed_staleness_ms` exports
the age. Every view in a pipeline is read at the same newest checkpoint, so that age applies to
each of them. `mv_reads_total{level}` counts reads by level (`latest`, `committed` or `recent`),
`mv_committed_read_age_seconds` records the age of the checkpoint each committed or recent read
observed, `mv_recent_read_wait_seconds` how long each recent read waited for its checkpoint, and
`mv_recency_probe_failures_total{source}` the sources that could not be asked.

```sql
CREATE MATERIALIZED VIEW positions AS
SELECT account, SUM(qty) AS qty FROM fills GROUP BY account
WITH (freshness = '10 seconds');
```

### 9. Mixed string and number comparisons

A string compared with a number converts the string to a number, so `int_col > '100'` is numeric
and `int_col = 'hello'` fails with a cast error instead of matching no rows. `str_col IN ('a', 1)`
is also rejected. Cast explicitly when you want a text comparison. In a `UNION ALL`, give a computed
column an alias when another column in the same branch would otherwise share its output name.

---

## Tested Combinations

The following patterns are confirmed working in LaminarDB embedded mode (tested in [laminardb-test](https://github.com/laminardb/laminardb-test) and [laminardb-fraud-detect](https://github.com/laminardb/laminardb-fraud-detect)):

| Pattern | Example |
|---------|---------|
| TUMBLE + multiple aggregates | SUM, COUNT, AVG, MIN, MAX, first_value, last_value |
| TUMBLE + CASE WHEN in SUM | Buy/sell volume split |
| TUMBLE + computed columns | MAX(price) - MIN(price) |
| HOP + aggregates | Rolling volume baselines |
| SESSION + aggregates | Burst detection |
| All bounded join kinds + time window | Inner, outer, semi, and anti correlation |
| Cascading materialised views | Stream A -> Stream B -> Stream C |
| 5+ concurrent streams, 2 sources | Single LaminarDB instance |
| Multiple GROUP BY columns | account_id + symbol + window |
| SHOW SOURCES/SINKS/STREAMS | Metadata listing with connector/format info |
| SHOW CREATE SOURCE/SINK | DDL reconstruction |
| EXPLAIN ANALYZE | Query plan with execution metrics |
| TUMBLE with offset | Timezone-aligned window boundaries |

---

## Type Mapping

| SQL Type | Arrow Type | Rust Type | Notes |
|----------|------------|-----------|-------|
| `VARCHAR` | `Utf8` | `String` | |
| `BIGINT` | `Int64` | `i64` | Use for volumes, counts; **not** event-time columns |
| `TIMESTAMP` | `Timestamp(Microsecond)` | `i64` µs | Declared in DDL |
| `DOUBLE` | `Float64` | `f64` | Use for prices, averages |
| `INT` / `INTEGER` | `Int32` | `i32` | Avoid mixing with BIGINT in CASE WHEN |
| `BOOLEAN` | `Boolean` | `bool` | |

Connector-produced schemas may use other `Timestamp(_)` precisions:

| Column | Precision | Source |
|--------|-----------|--------|
| `_laminar_received_at` | `Timestamp(Nanosecond)` | OTel |
| `_timestamp` | `Timestamp(Millisecond)` | Kafka metadata |
| `file_modification_time` | `Timestamp(Millisecond)` | Files connector |

Despite the `_ms` / `_ns` suffixes in some historical names, these are
real Arrow `Timestamp` columns, not `Int64`. `INTERVAL` arithmetic and
window functions compose correctly against any precision.

---

*Tracks LaminarDB 0.47 on DataFusion 55.x / Arrow 59.x. Corrections welcome: open an issue or PR.*
