"""Totals, replay purity and error boundaries of the account example."""

from pathlib import Path
import unittest

import pyarrow as pa

from laminardb_process import DueTimers, KeyedRows, Manifest, TimerChange
from handler import handle


MANIFEST = Manifest.from_bytes(Path(__file__).with_name("manifest.json").read_bytes())
MAX_INT64 = (1 << 63) - 1


def keyed_rows(rows, totals):
    """Rows of (account, amount, time), and the total of each account before them."""
    accounts = list(totals)
    return KeyedRows(
        pa.RecordBatch.from_pylist(
            [{"account": account, "amount": amount, "ts": at_us} for account, amount, at_us in rows],
            schema=MANIFEST.input_schema),
        pa.array([accounts.index(row[0]) for row in rows], pa.uint32()),
        state(totals.values()),
    )


def state(totals):
    return pa.RecordBatch.from_pylist([{"total": total} for total in totals], schema=MANIFEST.state_schema)


def output_rows(changes):
    batch = changes.output.rows
    assert batch.schema == MANIFEST.output_schema
    times = batch.column("ts").cast(pa.int64())
    return list(zip(*(column.to_pylist() for column in batch.columns[:3]), times.to_pylist()))


class AccountActivityTests(unittest.TestCase):
    def test_rows_of_many_accounts_match_an_independent_reference(self):
        changes = handle(keyed_rows(
            [("alice", 25, 101_000), ("bob", 10, 112_000), ("alice", -10, 101_500), ("alice", 5, 101_600)],
            {"alice": 80, "bob": None}))
        self.assertEqual(output_rows(changes), [
            ("alice", "threshold", 105, 101_000),
            ("bob", "running", 10, 112_000),
            ("alice", "running", 95, 101_500),
            ("alice", "threshold", 100, 101_600),
        ])
        self.assertEqual(changes.state.rows, state([105, 10, 95, 100]))
        self.assertEqual(changes.timers, [
            TimerChange(0, "inactive", 111_000), TimerChange(1, "inactive", 122_000),
            TimerChange(2, "inactive", 111_500), TimerChange(3, "inactive", 111_600)])

    def test_a_timer_reports_the_total_and_keeps_it(self):
        changes = handle(DueTimers(pa.array(["charlie"]), pa.array(["inactive"]),
                                   pa.array([MAX_INT64], pa.timestamp("us")), state([7])))
        self.assertEqual(output_rows(changes), [("charlie", "inactive", 7, MAX_INT64)])
        self.assertIsNone(changes.state)
        self.assertEqual(changes.timers, ())

    def test_the_handler_keeps_nothing_between_calls(self):
        call = keyed_rows([("alice", 25, 101_000)], {"alice": 80})
        first = handle(call)
        handle(keyed_rows([("alice", 999, 102_000)], {"alice": None}))
        self.assertEqual(handle(call), first)

    def test_an_overflow_of_the_total_is_an_error(self):
        with self.assertRaises((OverflowError, ValueError)):
            handle(keyed_rows([("alice", 1, 100_000)], {"alice": MAX_INT64}))


if __name__ == "__main__":
    unittest.main()
