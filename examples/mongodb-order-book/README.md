# Live SQL over a MongoDB collection: Binance order books

A feeder keeps Binance's public order books in MongoDB, one document per price level, and
deletes a level when its quantity reaches zero. LaminarDB reads the collection's change stream
in `output.mode = 'changelog'` and keeps a materialized view of the top of each book that
always equals the collection. You query that view with `psql`. No Kafka, Debezium or
connector cluster is involved.

```
Binance depth stream ──> feeder.py ──> MongoDB `market.levels` ──change stream──> LaminarDB
                                                                                     │
                                                    psql ── top_of_book (materialized view)
```

Each update reaches LaminarDB as two rows: the level's old version, retracted (`__weight = -1`),
and its new version (`+1`). LaminarDB reads the old version from MongoDB's pre-image. A delete
retracts the level. `SUM`, `COUNT`, `MIN` and `MAX` therefore follow changes and deletes exactly,
not just inserts.

## Run it

You need MongoDB 6.0 or later as a replica set (change streams require one), Python 3.10 or
later, `psql`, and the `laminardb` server binary built with the `mongodb-cdc` feature, which is
on by default.

```bash
# MongoDB replica set on 127.0.0.1:27117
docker compose -f tests/docker/mongodb-cdc-compose.yml up -d --wait mongo-rs

cd examples/mongodb-order-book
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt

# 1. Keep BTCUSDT, ETHUSDT and SOLUSDT books in MongoDB. --reset creates the collection with
#    changeStreamPreAndPostImages enabled.
.venv/bin/python feeder.py --reset

# 2. In another terminal, start LaminarDB. The pipeline SQL is in config.toml.
laminardb -c config.toml

# 3. Query the live view.
psql postgresql://laminar@127.0.0.1:5433/laminar \
  -c "SELECT symbol, best_bid, best_ask, bid_qty, ask_qty, levels FROM top_of_book"
```

```
 symbol  |    best_bid    |    best_ask    |     bid_qty     |     ask_qty     | levels
---------+----------------+----------------+-----------------+-----------------+--------
 BTCUSDT | 49657.21000000 | 49657.22000000 |   2789.74406000 |    524.00460000 |   2389
 ETHUSDT |  1493.83000000 |  1493.84000000 |   9596.09960000 |   5751.39020000 |   2160
 SOLUSDT |    61.13000000 |    61.14000000 | 250265.08100000 | 152588.84900000 |   2016
```

The view starts with a consistent copy of the collection. Its first copy waits for the first
checkpoint, at most 10 s. After that the source reads the change stream, which starts just after
the copy's snapshot time, so no write is missed or counted twice.

## Check it

Stop the feeder, then compare the view with the same aggregation run inside MongoDB:

```bash
.venv/bin/python check.py
```

```
BTCUSDT best_bid=45963.59  best_ask=45963.6  bid_qty=4074.93169  ask_qty=764.02309  levels=2364
...
equal to the collection (6570 levels): top_of_book
```

Prices and quantities are stored as `Decimal128` and read as `DECIMAL(18, 8)`, so the comparison
is exact.

To test recovery, kill the server (`kill -9`) while the feeder is running and start it again with
the same config. It restores the last checkpoint, resumes the change stream from that checkpoint's
resume token, and `check.py` still reports equality.

## Add a view while it runs

With the server and the feeder running, wait until `top_of_book` returns rows: its copy starts
only once the first checkpoint has committed, and before that the server does not apply a changed
`sql` until a restart. Then add this view to the `sql` in `config.toml`, before the closing `"""`,
and save the file:

```sql
CREATE MATERIALIZED VIEW spreads AS
SELECT symbol, (best_bid + best_ask) / 2 AS mid, best_ask - best_bid AS spread
FROM top_of_book;
```

The server sees the change, takes a checkpoint and restarts the pipeline from it with the new view.
`spreads` starts from the rows `top_of_book` held at that checkpoint and then follows its changes.
`top_of_book` keeps its state and nothing is copied again. `check.py` compares `spreads` with
MongoDB too once it exists.

```bash
psql postgresql://laminar@127.0.0.1:5433/laminar -c "SELECT * FROM spreads"
```

A new view must read `top_of_book`, not `book`. `book` is a changelog source and keeps no rows of
its own, so a new view over it would miss the levels already in the collection, and the server
refuses it. It also refuses a change to an existing view, such as a new column in `top_of_book`.
A refused save changes nothing, and the server keeps running what it ran before; a restart with
such a file is refused too. To make either change, start over.

## Start over

Stop the server and delete `/tmp/laminardb-order-book`; the next start copies the collection again.
Delete it before `feeder.py --reset` too: `--reset` drops the collection, and a source resuming a
checkpoint of a dropped collection stops instead of guessing what changed.

## Measured

These numbers come from one laptop run: MongoDB 8.0 in Docker, the release `laminardb` binary, the
feeder on BTCUSDT, ETHUSDT and SOLUSDT, and a `kill -9` and restart partway through.

| | |
|---|---|
| Document changes from Binance, which follow the market | about 500/s (peak 1,170/s) after the feeder's REST snapshots, about 6,500 live levels |
| Server noticing the saved `config.toml` → `spreads` added | 0.23 s, `top_of_book` kept |
| Restart after `kill -9` → change stream resumed from the checkpoint | 0.06 s after the process started |
| MongoDB write acknowledged → visible in `top_of_book` | p50 9 ms, p95 10 ms, over 150 single-level probes (insert, update, delete) after the restart |
| Views after the feeder stops | `top_of_book` equal to MongoDB's `$group` in every column for every symbol, `spreads` equal to its mid and spread |

## Notes

- The collection must keep pre-images until LaminarDB reads them. If a pre-image has expired,
  the source stops; it never treats the missing image as a delete. See `expireAfterSeconds` in
  the server's `changeStreamOptions`.
- Changelog mode runs in embedded and single-node server mode, at least once.
- A view created over HTTP (`POST /api/v1/sql`) instead of in `config.toml` is also kept across
  restarts once a checkpoint has committed.
- The feeder follows Binance's diff-depth protocol (REST snapshot, then diffs in update-id order)
  and resyncs on a gap. Levels deeper than the 1,000-level snapshot appear once Binance updates
  them.
