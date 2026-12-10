"""Keep Binance order books in MongoDB: one document per price level.

A level whose quantity becomes zero is deleted, so the collection always holds the live books.
Prices and quantities are stored as Decimal128 straight from Binance's decimal strings.

    python feeder.py --symbols btcusdt,ethusdt,solusdt --reset
"""

import argparse
import asyncio
import json
import ssl
import time
import urllib.request

import truststore
import websockets
from bson.decimal128 import Decimal128
from pymongo import DeleteMany, DeleteOne, MongoClient, UpdateOne

REST = "https://data-api.binance.vision/api/v3/depth?symbol={symbol}&limit=1000"
STREAM = "wss://data-stream.binance.vision/stream?streams={streams}"
TLS = truststore.SSLContext(ssl.PROTOCOL_TLS_CLIENT)


def level_id(symbol, side, price):
    return f"{symbol}:{side}:{price}"


def level_writes(symbol, bids, asks):
    """One write per `[price, qty]` level: a zero quantity deletes the level."""
    for side, levels in (("bid", bids), ("ask", asks)):
        for price, qty in levels:
            if float(qty) == 0:
                yield DeleteOne({"_id": level_id(symbol, side, price)})
            else:
                yield UpdateOne(
                    {"_id": level_id(symbol, side, price)},
                    {"$set": {"symbol": symbol, "side": side,
                              "price": Decimal128(price), "qty": Decimal128(qty)}},
                    upsert=True,
                )


def changes(result):
    """Documents inserted, changed or deleted; a no-op `$set` or a missing delete is not a change."""
    return result.upserted_count + result.modified_count + result.deleted_count


class Book:
    """One symbol's book: a REST snapshot, then diffs applied in update-id order."""

    def __init__(self, symbol, levels):
        self.symbol = symbol
        self.levels = levels
        self.last_update_id = None

    def resync(self, first_update_id=0):
        """Replace the book with a REST snapshot that reaches `first_update_id`."""
        while True:
            with urllib.request.urlopen(REST.format(symbol=self.symbol), context=TLS) as response:
                snapshot = json.load(response)
            if snapshot["lastUpdateId"] + 1 >= first_update_id:
                break
            time.sleep(0.5)
        live = [level_id(self.symbol, "bid", price) for price, _ in snapshot["bids"]]
        live += [level_id(self.symbol, "ask", price) for price, _ in snapshot["asks"]]
        writes = [DeleteMany({"symbol": self.symbol, "_id": {"$nin": live}})]
        writes += level_writes(self.symbol, snapshot["bids"], snapshot["asks"])
        result = self.levels.bulk_write(writes, ordered=False)
        self.last_update_id = snapshot["lastUpdateId"]
        return changes(result)

    def apply(self, event):
        """Apply one diff after the snapshot; return the documents it changed."""
        if event["u"] <= self.last_update_id:
            return 0
        if event["U"] > self.last_update_id + 1:
            print(f"{self.symbol}: gap after {self.last_update_id}, resyncing", flush=True)
            return self.resync(event["U"]) + self.apply(event)
        writes = list(level_writes(self.symbol, event["b"], event["a"]))
        self.last_update_id = event["u"]
        return changes(self.levels.bulk_write(writes, ordered=False)) if writes else 0


def prepare(database, name, reset):
    if reset:
        database.drop_collection(name)
    if name not in database.list_collection_names():
        database.create_collection(name, changeStreamPreAndPostImages={"enabled": True})
    else:
        database.command("collMod", name, changeStreamPreAndPostImages={"enabled": True})
    return database[name]


async def feed(levels, symbols, seconds):
    books = {symbol.upper(): Book(symbol.upper(), levels) for symbol in symbols}
    streams = "/".join(f"{symbol}@depth@100ms" for symbol in symbols)
    deadline = time.monotonic() + seconds if seconds else None
    report_at = time.monotonic() + 5
    async with websockets.connect(STREAM.format(streams=streams), ssl=TLS) as stream:
        changed = sum(await asyncio.gather(
            *(asyncio.to_thread(book.resync) for book in books.values())))
        while deadline is None or time.monotonic() < deadline:
            event = json.loads(await stream.recv())["data"]
            changed += await asyncio.to_thread(books[event["s"]].apply, event)
            if time.monotonic() >= report_at:
                count = await asyncio.to_thread(levels.estimated_document_count)
                print(f"{changed} level changes, {count} levels", flush=True)
                report_at += 5


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--uri", default="mongodb://127.0.0.1:27117/?directConnection=true")
    parser.add_argument("--database", default="market")
    parser.add_argument("--collection", default="levels")
    parser.add_argument("--symbols", default="btcusdt,ethusdt,solusdt")
    parser.add_argument("--seconds", type=float, help="stop after this long (default: run forever)")
    parser.add_argument("--reset", action="store_true", help="drop and recreate the collection")
    args = parser.parse_args()
    database = MongoClient(args.uri)[args.database]
    levels = prepare(database, args.collection, args.reset)
    asyncio.run(feed(levels, args.symbols.lower().split(","), args.seconds))


if __name__ == "__main__":
    main()
