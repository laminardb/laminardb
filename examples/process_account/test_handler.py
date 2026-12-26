"""The account example against its fixed reference."""

import unittest

import pyarrow as pa
from handler import AccountActivity
from laminardb_process.testing import ProcessHarness

MAX_INT64 = (1 << 63) - 1


def accounts(*rows):
    return [{"account": account, "amount": amount, "ts": at_us} for account, amount, at_us in rows]


def reference(output):
    """(account, kind, total, time) of each output row."""
    times = output.column("ts").cast(pa.int64()).to_pylist()
    return list(zip(*(output.column(name).to_pylist() for name in ("account", "kind", "total")), times))


class AccountActivityTests(unittest.TestCase):
    def test_the_fixture_of_the_readme(self):
        harness = ProcessHarness(AccountActivity())
        self.assertEqual(reference(harness.process_rows(accounts(
            ("alice", 60, 100_000), ("bob", 20, 100_040), ("alice", 50, 100_080), ("bob", 20, 100_040),
            ("alice", -30, 100_090)))), [
            ("alice", "running", 60, 100_000),
            ("bob", "running", 20, 100_040),
            ("alice", "threshold", 110, 100_080),
            ("bob", "running", 40, 100_040),
            ("alice", "running", 80, 100_090),
        ])
        self.assertEqual(reference(harness.process_rows(accounts(
            ("alice", 25, 101_000), ("charlie", 7, 100_500)))), [
            ("alice", "threshold", 105, 101_000),
            ("charlie", "running", 7, 100_500),
        ])
        self.assertEqual(harness.advance_watermark(110_000).num_rows, 0)
        self.assertEqual(reference(harness.advance_watermark(111_000)), [
            ("bob", "inactive", 40, 110_040),
            ("charlie", "inactive", 7, 110_500),
            ("alice", "inactive", 105, 111_000),
        ])
        self.assertEqual(reference(harness.process_rows(accounts(
            ("bob", 10, 112_000), ("alice", -10, 112_001), ("alice", 5, 112_002)))), [
            ("bob", "running", 50, 112_000),
            ("alice", "running", 95, 112_001),
            ("alice", "threshold", 100, 112_002),
        ])
        self.assertEqual(reference(harness.advance_watermark(123_000)), [
            ("bob", "inactive", 50, 122_000),
            ("alice", "inactive", 100, 122_002),
        ])

    def test_an_overflow_of_the_total_is_an_error(self):
        harness = ProcessHarness(AccountActivity())
        harness.process_rows(accounts(("alice", MAX_INT64, 100_000)))
        with self.assertRaises((OverflowError, ValueError)):
            harness.process_rows(accounts(("alice", 1, 100_001)))


if __name__ == "__main__":
    unittest.main()
