"""Compare LaminarDB's top_of_book view with the same aggregation run inside MongoDB.

Stop the feeder first: the check waits until the view has caught up with the collection.

    python check.py
"""

import argparse
import subprocess
import time
from decimal import Decimal

from pymongo import MongoClient

COLUMNS = ("best_bid", "best_ask", "bid_qty", "ask_qty", "levels")


def number(value):
    """A normalized Decimal, or None for NULL (psql prints NULL as an empty field)."""
    return None if value in (None, "") else Decimal(str(value)).normalize()


def shown(value):
    return "NULL" if value is None else f"{value:f}"


def side_is(side, value, otherwise):
    return {"$cond": [{"$eq": ["$side", side]}, value, otherwise]}


def collection_books(levels):
    pipeline = [{"$group": {
        "_id": "$symbol",
        "best_bid": {"$max": side_is("bid", "$price", None)},
        "best_ask": {"$min": side_is("ask", "$price", None)},
        "bid_qty": {"$sum": side_is("bid", "$qty", 0)},
        "ask_qty": {"$sum": side_is("ask", "$qty", 0)},
        "levels": {"$sum": 1},
    }}]
    return {
        row["_id"]: tuple(number(row[column]) for column in COLUMNS)
        for row in levels.aggregate(pipeline)
    }


def view_books(pgwire):
    query = f"SELECT symbol, {', '.join(COLUMNS)} FROM top_of_book"
    output = subprocess.run(
        ["psql", pgwire, "-At", "-F", "|", "-c", query],
        check=True, capture_output=True, text=True,
    ).stdout
    books = {}
    for line in output.splitlines():
        symbol, *values = line.split("|")
        books[symbol] = tuple(number(value) for value in values)
    return books


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--uri", default="mongodb://127.0.0.1:27117/?directConnection=true")
    parser.add_argument("--database", default="market")
    parser.add_argument("--collection", default="levels")
    parser.add_argument("--pgwire", default="postgresql://laminar@127.0.0.1:5433/laminar")
    parser.add_argument("--wait", type=float, default=30, help="seconds to wait for agreement")
    args = parser.parse_args()
    levels = MongoClient(args.uri)[args.database][args.collection]
    deadline = time.monotonic() + args.wait
    while True:
        expected, actual = collection_books(levels), view_books(args.pgwire)
        if expected == actual:
            for symbol, values in sorted(actual.items()):
                print(symbol, "  ".join(f"{c}={shown(v)}" for c, v in zip(COLUMNS, values)))
            print(f"view equals the collection ({sum(v[-1] for v in actual.values())} levels)")
            return
        if time.monotonic() >= deadline:
            for symbol in sorted(expected.keys() | actual.keys()):
                print(symbol, "mongodb:", expected.get(symbol), "view:", actual.get(symbol))
            raise SystemExit("view differs from the collection")
        time.sleep(1)


if __name__ == "__main__":
    main()
