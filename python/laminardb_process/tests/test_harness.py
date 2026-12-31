"""The harness holds a function to the engine's rules."""

import unittest
from datetime import timedelta

import pyarrow as pa
from laminardb_process import (
    ActivationRows,
    Changes,
    DueTimers,
    KeyedRows,
    Limits,
    NamedOutput,
    ProcessFunction,
    RecordError,
    TimerChange,
)
from laminardb_process.testing import ProcessHarness

ROWS = pa.schema([
    pa.field("key", pa.utf8(), nullable=False),
    pa.field("ts", pa.timestamp("us"), nullable=False),
])


class Scripted(ProcessFunction):
    """Returns what a test wants for each call, and keeps the calls."""

    function_id = "scripted"
    pipeline_state_id = "scripted_tests"
    input_schema = output_schema = ROWS
    state_schema = pa.schema([pa.field("seen", pa.int64())])
    key_columns = ("key",)
    event_time_column = output_event_time_column = "ts"
    timer_names = ("flush", "expire")

    def __init__(self, on_rows=None, on_timers=None):
        self.answers = {KeyedRows: on_rows, DueTimers: on_timers}
        self.calls = []

    def process_rows(self, call):
        return self.answer(call)

    def on_timers(self, call):
        return self.answer(call)

    def answer(self, call):
        self.calls.append(call)
        answer = self.answers[type(call)]
        return answer(call) if callable(answer) else answer or Changes()


class ByClock(Scripted):
    processing_time_timer_names = ("retry",)


class Expiring(ByClock):
    """Counts the rows of each key, and forgets a key after 10 µs without one."""

    state_ttl = timedelta(microseconds=10)

    def process_rows(self, call):
        counts = [count or 0 for count in call.state.column("seen").to_pylist()]
        key_indices = call.key_indices.to_pylist()
        for key in key_indices:
            counts[key] += 1
        first_rows = [key_indices.index(key) for key in range(len(counts))]
        return Changes(state=ActivationRows(seen(*counts), first_rows), timers=self.answer(call).timers)


class Sorted(Scripted):
    """Has an output for alerts, and writes what it does not apply to its dead letters."""

    input_schema = ROWS.append(pa.field("amount", pa.int64(), nullable=False))
    named_outputs = {"alerts": NamedOutput(ROWS, "ts")}
    record_error_policy = late_row_policy = "dead_letter"


def rows(*key_times):
    return [{"key": key, "ts": at_us} for key, at_us in key_times]


def seen(*counts):
    return pa.RecordBatch.from_pylist([{"seen": count} for count in counts], schema=Scripted.state_schema)


def output(*key_times):
    return pa.RecordBatch.from_pylist(rows(*key_times), schema=ROWS)


class HarnessTests(unittest.TestCase):
    def test_a_call_holds_the_state_of_each_key_once(self):
        function = Scripted(on_rows=lambda call: Changes(
            state=ActivationRows(seen(*range(1, call.rows.num_rows + 1)))))
        harness = ProcessHarness(function)
        harness.process_rows(rows(("a", 5), ("b", 6), ("a", 7)))
        harness.process_rows(rows(("c", 8), ("a", 9)))
        first, second = function.calls
        self.assertEqual(first.key_indices.to_pylist(), [0, 1, 0])
        self.assertEqual(first.state, seen(None, None))
        self.assertEqual(second.state, seen(None, 3))
        self.assertEqual([harness.state(key) for key in "abcd"], [{"seen": 2}, {"seen": 2}, {"seen": 1}, None])

    def test_a_row_of_nulls_clears_the_state(self):
        harness = ProcessHarness(Scripted(on_rows=lambda call: Changes(
            state=ActivationRows(seen(1 if call.state.column("seen")[0].as_py() is None else None)))))
        harness.process_rows(rows(("a", 1)))
        self.assertEqual(harness.state("a"), {"seen": 1})
        harness.process_rows(rows(("a", 2)))
        self.assertIsNone(harness.state("a"))

    def test_a_column_that_a_later_version_added_is_part_of_the_state(self):
        class Later(Scripted):
            state_schema = Scripted.state_schema.append(pa.field("largest", pa.int64()))
            added_state_columns = ("largest",)

        function = Later(on_rows=lambda call: Changes(state=ActivationRows(
            pa.RecordBatch.from_pylist([{"seen": 1, "largest": None}], schema=Later.state_schema))))
        harness = ProcessHarness(function)
        harness.process_rows(rows(("a", 1)))
        self.assertEqual(harness.state("a"), {"seen": 1, "largest": None})
        harness.process_rows(rows(("a", 2)))
        self.assertEqual(function.calls[1].state.to_pylist(), [{"seen": 1, "largest": None}])

    def test_large_input_takes_several_calls(self):
        class SmallCalls(Scripted):
            limits = Limits(max_batch_rows=2, max_input_rows=3)

        function = SmallCalls()
        ProcessHarness(function).process_rows(rows(*(("a", at_us) for at_us in range(5))))
        self.assertEqual([call.rows.num_rows for call in function.calls], [2, 1, 2])

    def test_rows_behind_the_watermark_are_late(self):
        function = Scripted()
        harness = ProcessHarness(function)
        harness.advance_watermark(10)
        harness.advance_watermark(4)
        harness.process_rows(rows(("a", 9), ("a", 10)))
        self.assertEqual(harness.late_rows, 1)
        self.assertEqual([call.rows.num_rows for call in function.calls], [1])

    def test_timers_fire_in_time_order_and_once_for_each_key_of_a_call(self):
        function = Scripted(
            on_rows=Changes(timers=[
                TimerChange(0, "flush", 30), TimerChange(0, "expire", 20), TimerChange(1, "flush", 25)]),
            on_timers=lambda call: Changes(output=ActivationRows(
                pa.record_batch([call.keys, call.times], schema=ROWS))))
        harness = ProcessHarness(function)
        harness.process_rows(rows(("a", 1), ("b", 2)))
        self.assertEqual(harness.timers("a"), {"flush": 30, "expire": 20})
        self.assertEqual(harness.advance_watermark(19).num_rows, 0)
        fired = harness.advance_watermark(30)
        self.assertEqual(fired.column("key").to_pylist(), ["a", "b", "a"])
        self.assertEqual([call.names.to_pylist() for call in function.calls[1:]], [["expire", "flush"], ["flush"]])
        self.assertEqual(harness.timers("a"), {})

    def test_a_step_limit_on_timers_bounds_a_call(self):
        class OneTimer(Scripted):
            limits = Limits(max_timer_callbacks_per_step=1)

        function = OneTimer(on_rows=Changes(timers=[TimerChange(0, "flush", 5), TimerChange(1, "flush", 5)]))
        harness = ProcessHarness(function)
        harness.process_rows(rows(("a", 1), ("b", 2)))
        harness.advance_watermark(5)
        self.assertEqual([call.keys.to_pylist() for call in function.calls[1:]], [["a"], ["b"]])

    def test_a_timer_behind_the_watermark_fires_after_the_rows(self):
        function = Scripted(on_rows=Changes(timers=[TimerChange(0, "flush", 3)]))
        harness = ProcessHarness(function)
        harness.advance_watermark(10)
        harness.process_rows(rows(("a", 12)))
        self.assertEqual(function.calls[1].times.cast(pa.int64()).to_pylist(), [10])

    def test_a_periodic_timer_catches_up(self):
        function = Scripted(
            on_rows=Changes(timers=[TimerChange(0, "flush", 10)]),
            on_timers=lambda call: Changes(timers=[
                TimerChange(0, "flush", call.times.cast(pa.int64())[0].as_py() + 10)]))
        harness = ProcessHarness(function)
        harness.process_rows(rows(("a", 1)))
        harness.advance_watermark(35)
        self.assertEqual(len(function.calls), 4)
        self.assertEqual(harness.timers("a"), {"flush": 40})

    def test_a_skipped_record_is_counted(self):
        class Skipping(Scripted):
            record_error_policy = "skip"

        changes = Changes(output=ActivationRows(output(("b", 2)), [1]), errors=[RecordError(0, "bad amount")])
        with self.assertRaisesRegex(ValueError, "could not process a record: bad amount"):
            ProcessHarness(Scripted(on_rows=changes)).process_rows(rows(("a", 1), ("b", 2)))
        harness = ProcessHarness(Skipping(on_rows=changes))
        self.assertEqual(harness.process_rows(rows(("a", 1), ("b", 2))).num_rows, 1)
        self.assertEqual(harness.skipped_records, 1)

    def test_named_outputs_and_dead_letters_are_taken_once(self):
        function = Sorted(
            on_rows=lambda call: Changes(
                named_outputs={"alerts": ActivationRows(output(("a", 11)), [0])},
                timers=[TimerChange(0, "flush", 12)],
                errors=[RecordError(1, "bad amount")]),
            on_timers=Changes(errors=[RecordError(0, "x" + "é" * 300)]))
        harness = ProcessHarness(function)
        harness.advance_watermark(10)
        amounts = [{**row, "amount": amount} for amount, row in enumerate(rows(("a", 9), ("a", 11), ("b", 12)))]
        self.assertEqual(harness.process_rows(amounts).num_rows, 0)
        harness.advance_watermark(12)
        self.assertEqual(harness.take_output("alerts").to_batches(), [output(("a", 11))])
        self.assertEqual(harness.take_output("alerts").num_rows, 0)
        letters = harness.take_output("dead_letter")
        self.assertEqual(letters.column("ts").cast(pa.int64()).to_pylist(), [9, 12, 12])
        self.assertEqual(letters.drop_columns("ts").to_pylist(), [
            {"key": key, "amount": amount, "dead_letter_reason": reason, "dead_letter_error": error,
             "dead_letter_timer": timer}
            for key, amount, reason, error, timer in (
                ("a", 0, "late_row", None, None),
                ("b", 2, "row_error", "bad amount", None),
                ("a", None, "timer_error", "x" + "é" * 255, "flush"))
        ])
        self.assertEqual((harness.late_rows, harness.skipped_records), (1, 2))

    def test_changes_that_the_engine_refuses_are_errors_and_change_nothing(self):
        class Tight(Scripted):
            named_outputs = {"alerts": NamedOutput(Scripted.state_schema.append(ROWS.field("ts")), "ts")}
            limits = Limits(max_keys=1, max_timers=1, max_output_rows=2)

        def alert(at_us):
            return pa.RecordBatch.from_pylist(
                [{"seen": 1, "ts": at_us}], schema=Tight.named_outputs["alerts"].schema)

        error = RecordError(1, "bad amount")
        for changes, reason in (
            (Changes(output=ActivationRows(output(("a", 5)))), "1 output rows for 2 activations"),
            (Changes(output=ActivationRows(output(("a", 5), ("a", 5)), [1, 0])), "out of order"),
            (Changes(state=ActivationRows(seen(1, 2), [0, 0])), "repeated"),
            (Changes(timers=[TimerChange(2, "flush", 9)]), "not one of the call's 2"),
            (Changes(output=ActivationRows(seen(1), [0])), "output rows have the schema"),
            (Changes(state=ActivationRows(output(("a", 5)), [0])), "state rows have the schema"),
            (Changes(output=ActivationRows(pa.record_batch([pa.nulls(1, pa.utf8()), output(("a", 5)).column("ts")],
                                                           schema=ROWS), [0])), "'key' has a null"),
            (Changes(output=ActivationRows(output(("a", 4)), [0])), "older than its activation"),
            (Changes(timers=[TimerChange(0, "wake", 9)]), "timer 'wake' is not declared"),
            (Changes(state=ActivationRows(seen(1), [1]), errors=[error]), "comes together with"),
            (Changes(timers=[TimerChange(1, "flush", 9)], errors=[error]), "comes together with"),
            (Changes(state=ActivationRows(seen(1, 1))), "max_keys"),
            (Changes(timers=[TimerChange(0, "flush", 9), TimerChange(0, "expire", 9)]), "max_timers"),
            (Changes(output=ActivationRows(output(("a", 5), ("a", 5), ("a", 5)), [0, 0, 0])), "max_output_rows"),
            (Changes(named_outputs={"other": ActivationRows(output(("a", 5)), [0])}), "'other' is not one of named"),
            (Changes(named_outputs={"alerts": ActivationRows(output(("a", 5)), [0])}), "output 'alerts' rows have the"),
            (Changes(named_outputs={"alerts": ActivationRows(alert(5), [1])}), "output 'alerts' is older"),
            (Changes(named_outputs={"alerts": ActivationRows(alert(6), [1])}, errors=[error]), "comes together with"),
            (Changes(output=ActivationRows(output(("a", 5), ("b", 6))),
                     named_outputs={"alerts": ActivationRows(alert(6), [1])}), "max_output_rows"),
        ):
            harness = ProcessHarness(Tight(on_rows=changes))
            with self.subTest(reason=reason), self.assertRaisesRegex(ValueError, reason):
                harness.process_rows(rows(("a", 5), ("b", 6)))
            self.assertIsNone(harness.state("a"))
            self.assertEqual(harness.timers("a"), {})

    def test_a_timer_that_fired_cannot_set_an_earlier_one(self):
        harness = ProcessHarness(Scripted(
            on_rows=Changes(timers=[TimerChange(0, "flush", 10)]),
            on_timers=Changes(timers=[TimerChange(0, "expire", 10)])))
        harness.process_rows(rows(("a", 1)))
        with self.assertRaisesRegex(ValueError, "not later than the timer that set it"):
            harness.advance_watermark(10)

    def test_a_timer_of_the_wall_clock_fires_while_no_row_arrives(self):
        function = ByClock(
            on_rows=Changes(timers=[TimerChange(0, "retry", 50)]),
            on_timers=lambda call: Changes(output=ActivationRows(
                pa.record_batch([call.keys, call.event_times], schema=ROWS))))
        harness = ProcessHarness(function)
        harness.process_rows(rows(("a", 7)))
        self.assertEqual(harness.advance_clock(60).num_rows, 0)
        fired = harness.advance_watermark(7)
        self.assertEqual(fired.to_batches(), [output(("a", 7))])
        of_rows, of_timers = function.calls
        self.assertEqual((of_rows.processing_time_us, of_timers.processing_time_us), (0, 60))
        self.assertEqual(of_timers.times.cast(pa.int64()).to_pylist(), [50])
        self.assertEqual(of_timers.watermark_us, 7)

    def test_a_timer_may_be_earlier_than_the_one_of_the_other_clock_that_set_it(self):
        function = ByClock(on_rows=Changes(timers=[TimerChange(0, "flush", 10)]))
        function.answers[DueTimers] = lambda call: Changes(timers={
            "flush": [TimerChange(0, "retry", 3)],
            "retry": [TimerChange(0, "expire", 4)],
        }.get(call.names[0].as_py(), []))
        harness = ProcessHarness(function)
        harness.process_rows(rows(("a", 1)))
        harness.advance_watermark(20)
        self.assertEqual(harness.timers("a"), {"retry": 3})
        harness.advance_clock(3)
        fired = [(call.names[0].as_py(), call.times.cast(pa.int64())[0].as_py()) for call in function.calls[1:]]
        self.assertEqual(fired, [("flush", 10), ("retry", 3), ("expire", 20)])

    def test_no_row_puts_off_a_due_timer_of_the_wall_clock(self):
        class OneRowACall(Expiring):
            limits = Limits(max_batch_rows=1)

        # Each row sets the timer again: the first to a time that has come, the others to a later one.
        # The last row also expires the key.
        function = OneRowACall(on_rows=lambda call: Changes(timers=[
            TimerChange(0, "retry", 0 if len(function.calls) == 1 else 10)]))
        harness = ProcessHarness(function)
        harness.advance_watermark(0)
        harness.process_rows(rows(("a", 1), ("b", 2), ("a", 30)))
        self.assertEqual([type(call) for call in function.calls], [KeyedRows, KeyedRows, DueTimers, KeyedRows])
        self.assertEqual(function.calls[2].keys.to_pylist(), ["a"])
        self.assertEqual((harness.timers("a"), harness.expired_keys), ({"retry": 10}, 1))

    def test_a_row_decides_whether_the_state_of_its_key_has_expired(self):
        for watermark_us in (5, 12):
            with self.subTest(watermark_us=watermark_us):
                harness = ProcessHarness(Expiring())
                harness.process_rows(rows(("a", 1), ("b", 3)))
                harness.advance_watermark(watermark_us)
                harness.process_rows(rows(("a", 12), ("b", 12), ("b", 14)))
                self.assertEqual((harness.state("a"), harness.state("b")), ({"seen": 1}, {"seen": 3}))

    def test_a_key_expires_between_the_rows_of_one_batch(self):
        function = Expiring()
        harness = ProcessHarness(function)
        harness.process_rows(rows(("a", 1), ("a", 5), ("a", 3), ("a", 14), ("a", 24), ("b", 1)))
        self.assertEqual([call.rows.num_rows for call in function.calls], [4, 2])
        self.assertEqual((harness.state("a"), harness.expired_keys), ({"seen": 1}, 1))

    def test_an_event_timer_until_the_expiry_still_finds_the_state(self):
        function = Expiring(
            on_rows=Changes(timers=[TimerChange(0, "flush", 11), TimerChange(0, "expire", 12)]))
        harness = ProcessHarness(function)
        harness.process_rows(rows(("a", 1)))
        harness.advance_watermark(30)
        self.assertEqual([(call.names.to_pylist(), call.state) for call in function.calls[1:]], [(["flush"], seen(1))])
        self.assertIsNone(harness.state("a"))
        self.assertEqual((harness.timers("a"), harness.expired_keys), ({}, 1))


if __name__ == "__main__":
    unittest.main()
