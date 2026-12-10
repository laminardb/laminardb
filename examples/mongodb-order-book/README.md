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
BTCUSDT best_bid=49657.21  best_ask=49657.22  bid_qty=2789.74406  ask_qty=524.0046  levels=2389
...
view equals the collection (6565 levels)
```

Prices and quantities are stored as `Decimal128` and read as `DECIMAL(18, 8)`, so the comparison
is exact.

To test recovery, kill the server (`kill -9`) while the feeder is running and start it again with
the same config. It restores the last checkpoint, resumes the change stream from that checkpoint's
resume token, and `check.py` still reports equality.

To start over, stop the server and delete `/tmp/laminardb-order-book` before
`feeder.py --reset`. `--reset` drops the collection, and a source resuming a checkpoint of a dropped
collection stops instead of guessing what changed. Changing the SQL in `config.toml` after the
first checkpoint also needs that directory deleted: the server refuses to resume a checkpoint
taken by a different pipeline.

## Measured

These numbers come from one laptop run: MongoDB 8.0 in Docker, the release `laminardb` binary, the
feeder on BTCUSDT, ETHUSDT and SOLUSDT, and a `kill -9` and restart partway through.

| | |
|---|---|
| Document changes from Binance | about 950/s (peak 1,170/s), 67,605 in total, about 6,200 live levels |
| MongoDB write acknowledged → visible in `top_of_book` | p50 7 ms, p95 11 ms, over 150 single-level probes (insert, update, delete) |
| View after the feeder stops | equal to MongoDB's `$group`, every column, every symbol |

## Notes

- The collection must keep pre-images until LaminarDB reads them. If a pre-image has expired,
  the source stops; it never treats the missing image as a delete. See `expireAfterSeconds` in
  the server's `changeStreamOptions`.
- Changelog mode runs in embedded and single-node server mode, at least once.
- A pipeline created over HTTP (`POST /api/v1/sql`) on a single-node server is not kept across
  restarts. Put the SQL in the config file, as here.
- The feeder follows Binance's diff-depth protocol (REST snapshot, then diffs in update-id order)
  and resyncs on a gap. Levels deeper than the 1,000-level snapshot appear once Binance updates
  them.
