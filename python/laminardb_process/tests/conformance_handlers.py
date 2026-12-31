"""Handler fixtures used by the Rust/Python wire tests."""

from __future__ import annotations

import os
import time
from datetime import timedelta
from pathlib import Path

import pyarrow as pa
from laminardb_process import (
    ActivationRows,
    Changes,
    DueTimers,
    KeyedRows,
    NamedOutput,
    ProcessFunction,
    RecordError,
    TimerChange,
)
from laminardb_process.function import dead_letter_schema

OUTPUT_SCHEMA = pa.schema([
    pa.field("key", pa.utf8(), nullable=False),
    pa.field("total", pa.int64(), nullable=False),
    pa.field("ts", pa.timestamp("us"), nullable=False),
])


def accumulate(call: KeyedRows | DueTimers) -> Changes:
    """Two output rows for each amount but zero, a row of another output for zero, and an error for a
    negative amount."""
    if isinstance(call, DueTimers):
        cleared = pa.nulls(len(call.keys), pa.int64())
        return Changes(
            state=ActivationRows(pa.record_batch([cleared], schema=call.state.schema)),
            timers=[TimerChange(timer, name, None) for timer, name in enumerate(call.names.to_pylist())],
        )
    totals_by_key = call.state.column("total").to_pylist()
    output, output_of, unchanged, unchanged_of = [], [], [], []
    totals, applied, timers, errors = [], [], [], []
    for row, (key, amount) in enumerate(zip(call.key_indices.to_pylist(), call.rows.column("amount").to_pylist())):
        if amount < 0:
            errors.append(RecordError(row, "negative amount"))
            continue
        total = totals_by_key[key] = (totals_by_key[key] or 0) + amount
        totals.append(total)
        applied.append(row)
        time_us = call.rows.column("ts")[row].value
        timers.append(TimerChange(row, "flush", time_us + 100))
        published = {"key": call.rows.column("key")[row].as_py(), "total": total, "ts": time_us}
        if amount == 0:
            unchanged.append(published)
            unchanged_of.append(row)
        else:
            output += [published, published]
            output_of += [row, row]
    return Changes(
        output=ActivationRows(pa.RecordBatch.from_pylist(output, schema=OUTPUT_SCHEMA), output_of),
        state=ActivationRows(pa.record_batch([pa.array(totals, pa.int64())], schema=call.state.schema), applied),
        timers=timers,
        errors=errors,
        named_outputs={"unchanged": ActivationRows(
            pa.RecordBatch.from_pylist(unchanged, schema=OUTPUT_SCHEMA), unchanged_of)},
    )


def echo(call: KeyedRows) -> Changes:
    """Return the rows as output, and the state of each row's key."""
    return Changes(output=ActivationRows(call.rows), state=ActivationRows(call.state.take(call.key_indices)))


def tell_times(call: KeyedRows | DueTimers) -> Changes:
    """Return the wall clock of the call as the total of each activation, at the activation's event time."""
    if isinstance(call, DueTimers):
        keys, event_times = call.keys, call.event_times
    else:
        keys, event_times = call.rows.column("key"), call.rows.column("ts")
    now = pa.array([call.processing_time_us] * len(keys), pa.int64())
    return Changes(output=ActivationRows(pa.record_batch([keys, now, event_times], schema=OUTPUT_SCHEMA)))


def null_total(call: KeyedRows) -> Changes:
    """Return a null in a column that takes none, which only the engine notices."""
    totals = pa.nulls(call.rows.num_rows, pa.int64())
    columns = [call.rows.column("key"), totals, call.rows.column("ts")]
    return Changes(output=ActivationRows(pa.record_batch(columns, schema=OUTPUT_SCHEMA)))


def blocking(call: KeyedRows) -> Changes:
    with Path(os.environ["LAMINAR_PROCESS_TEST_BLOCK_MARKER"]).open("a", encoding="utf-8") as calls:
        calls.write(f"{call.rows.column('key')[0]}\n")
    time.sleep(1.0)
    return Changes()


class DeadLetters(ProcessFunction):
    """Declares the schema that this package gives its dead letters as a named output, so that a test
    can compare it with the engine's, and has every field that a manifest can leave out."""

    function_id = "dead_letters"
    pipeline_state_id = "conformance"
    input_schema = OUTPUT_SCHEMA.append(pa.field("price", pa.decimal128(20, 4), nullable=False))
    output_schema = OUTPUT_SCHEMA
    state_schema = pa.schema([pa.field("total", pa.int64()), pa.field("largest", pa.int64())])
    added_state_columns = ("largest",)
    key_columns = ("key",)
    event_time_column = output_event_time_column = "ts"
    record_error_policy = "skip"
    late_row_policy = "dead_letter"
    timer_names = ("close",)
    processing_time_timer_names = ("retry",)
    state_ttl = timedelta(minutes=5)

    def process_rows(self, call: KeyedRows) -> Changes:
        return Changes()

    def on_timers(self, call: DueTimers) -> Changes:
        return Changes()


DeadLetters.named_outputs = {"letters": NamedOutput(dead_letter_schema(DeadLetters), "ts")}
