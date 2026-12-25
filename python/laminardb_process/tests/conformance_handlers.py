"""Handler fixtures used by the Rust/Python wire tests."""

from __future__ import annotations

import os
from pathlib import Path
import time

import pyarrow as pa

from laminardb_process import ActivationRows, Changes, DueTimers, KeyedRows, RecordError, TimerChange


OUTPUT_SCHEMA = pa.schema([
    pa.field("key", pa.utf8(), nullable=False),
    pa.field("total", pa.int64(), nullable=False),
    pa.field("ts", pa.timestamp("us"), nullable=False),
])


def accumulate(call: KeyedRows | DueTimers) -> Changes:
    """Two output rows for each amount but zero, and an error for a negative one."""
    if isinstance(call, DueTimers):
        cleared = pa.nulls(len(call.keys), pa.int64())
        return Changes(
            state=ActivationRows(pa.record_batch([cleared], schema=call.state.schema)),
            timers=[TimerChange(timer, name, None) for timer, name in enumerate(call.names.to_pylist())],
        )
    totals_by_key = call.state.column("total").to_pylist()
    output, output_of, totals, applied, timers, errors = [], [], [], [], [], []
    for row, (key, amount) in enumerate(zip(call.key_indices.to_pylist(), call.rows.column("amount").to_pylist())):
        if amount < 0:
            errors.append(RecordError(row, "negative amount"))
            continue
        total = totals_by_key[key] = (totals_by_key[key] or 0) + amount
        totals.append(total)
        applied.append(row)
        time_us = call.rows.column("ts")[row].value
        timers.append(TimerChange(row, "flush", time_us + 100))
        if amount != 0:
            output += [{"key": call.rows.column("key")[row].as_py(), "total": total, "ts": time_us}] * 2
            output_of += [row, row]
    return Changes(
        output=ActivationRows(pa.RecordBatch.from_pylist(output, schema=OUTPUT_SCHEMA), output_of),
        state=ActivationRows(pa.record_batch([pa.array(totals, pa.int64())], schema=call.state.schema), applied),
        timers=timers,
        errors=errors,
    )


def echo(call: KeyedRows) -> Changes:
    """Return the rows as output, and the state of each row's key."""
    return Changes(output=ActivationRows(call.rows), state=ActivationRows(call.state.take(call.key_indices)))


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
