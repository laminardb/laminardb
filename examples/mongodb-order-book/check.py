"""Compare LaminarDB's top_of_book view with the same aggregation run inside MongoDB.

Once the spreads view has been added, it is compared too. Stop the feeder first: the check waits
until the views have caught up with the collection.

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


def psql_lines(pgwire, query):
    return subprocess.run(
        ["psql", pgwire, "-At", "-F", "|", "-c", query],
        check=True, capture_output=True, text=True,
    ).stdout.splitlines()


def view_rows(pgwire, query):
    """The query's rows keyed by their first column, the other columns as numbers."""
    rows = {}
    for line in psql_lines(pgwire, query):
        symbol, *values = line.split("|")
        rows[symbol] = tuple(number(value) for value in values)
    return rows


def has_view(pgwire, name):
    views = psql_lines(pgwire, "SHOW MATERIALIZED VIEWS")
    return any(line.startswith(f"{name}|") for line in views)


def spreads_of(books):
    """Mid and spread from each book's best bid and ask, as the spreads view computes them."""
    return {symbol: (None, None) if bid is None or ask is None
            else (((bid + ask) / 2).normalize(), (ask - bid).normalize())
            for symbol, (bid, ask, *_) in books.items()}


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--uri", default="mongodb://127.0.0.1:27117/?directConnection=true")
    parser.add_argument("--database", default="market")
    parser.add_argument("--collection", default="levels")
    parser.add_argument("--pgwire", default="postgresql://laminar@127.0.0.1:5433/laminar")
    parser.add_argument("--wait", type=float, default=30, help="seconds to wait for agreement")
    args = parser.parse_args()
    levels = MongoClient(args.uri)[args.database][args.collection]
    checks = {"top_of_book": (f"SELECT symbol, {', '.join(COLUMNS)} FROM top_of_book",
                              lambda books: books)}
    if has_view(args.pgwire, "spreads"):
        checks["spreads"] = ("SELECT symbol, mid, spread FROM spreads", spreads_of)
    deadline = time.monotonic() + args.wait
    while True:
        books = collection_books(levels)
        compared = {name: (expected_of(books), view_rows(args.pgwire, query))
                    for name, (query, expected_of) in checks.items()}
        if all(expected == actual for expected, actual in compared.values()):
            for symbol, values in sorted(books.items()):
                print(symbol, "  ".join(f"{c}={shown(v)}" for c, v in zip(COLUMNS, values)))
            total = sum(values[-1] for values in books.values())
            print(f"equal to the collection ({total} levels): {', '.join(checks)}")
            return
        if time.monotonic() >= deadline:
            for name, (expected, actual) in compared.items():
                for symbol in sorted(expected.keys() | actual.keys()):
                    print(name, symbol, "mongodb:", expected.get(symbol),
                          "view:", actual.get(symbol))
            raise SystemExit("a view differs from the collection")
        time.sleep(1)


if __name__ == "__main__":
    main()
