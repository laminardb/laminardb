"""Running total of each key; LaminarDB owns the total and the timer that clears it."""

import pyarrow as pa

from laminardb_process import ActivationRows, Changes, DueTimers, KeyedRows, TimerChange


FLUSH_AFTER_US = 100
OUTPUT_SCHEMA = pa.schema([
    pa.field("key", pa.utf8(), nullable=False),
    pa.field("total", pa.int64(), nullable=False),
    pa.field("ts", pa.timestamp("us"), nullable=False),
])


def handle(call: KeyedRows | DueTimers) -> Changes:
    if isinstance(call, DueTimers):
        cleared = pa.record_batch([pa.nulls(len(call.keys), pa.int64())], schema=call.state.schema)
        return Changes(state=ActivationRows(cleared))

    amounts = call.rows.column("amount").to_pylist()
    totals_by_key = call.state.column("total").to_pylist()
    totals = []
    for key, amount in zip(call.key_indices.to_pylist(), amounts):
        totals_by_key[key] = (totals_by_key[key] or 0) + amount
        totals.append(totals_by_key[key])

    totals = pa.array(totals, pa.int64())
    times = call.rows.column("ts")
    output = pa.record_batch([call.rows.column("key"), totals, times], schema=OUTPUT_SCHEMA)
    changed = [row for row, amount in enumerate(amounts) if amount != 0]
    return Changes(
        output=ActivationRows(output.take(pa.array(changed, pa.uint32())), changed),
        state=ActivationRows(pa.record_batch([totals], schema=call.state.schema)),
        timers=[TimerChange(row, "flush", time + FLUSH_AFTER_US)
                for row, time in enumerate(times.cast(pa.int64()).to_pylist())],
    )
