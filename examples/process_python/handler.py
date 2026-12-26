"""Running total of each key; LaminarDB owns the total and the timer that clears it."""

import pyarrow as pa
from laminardb_process import ActivationRows, Changes, DueTimers, KeyedRows, ProcessFunction, TimerChange

FLUSH_AFTER_US = 100


class RunningTotal(ProcessFunction):
    function_id = "running_total"
    pipeline_state_id = "python_quickstart"
    input_schema = pa.schema([
        pa.field("key", pa.utf8(), nullable=False),
        pa.field("amount", pa.int64(), nullable=False),
        pa.field("ts", pa.timestamp("us"), nullable=False),
    ])
    output_schema = pa.schema([
        pa.field("key", pa.utf8(), nullable=False),
        pa.field("total", pa.int64(), nullable=False),
        pa.field("ts", pa.timestamp("us"), nullable=False),
    ])
    state_schema = pa.schema([pa.field("total", pa.int64())])
    key_columns = ("key",)
    event_time_column = "ts"
    output_event_time_column = "ts"
    timer_names = ("flush",)

    def process_rows(self, call: KeyedRows) -> Changes:
        amounts = call.rows.column("amount").to_pylist()
        totals_by_key = call.state.column("total").to_pylist()
        totals = []
        for key, amount in zip(call.key_indices.to_pylist(), amounts):
            totals_by_key[key] = (totals_by_key[key] or 0) + amount
            totals.append(totals_by_key[key])

        totals = pa.array(totals, pa.int64())
        times = call.rows.column("ts")
        output = pa.record_batch([call.rows.column("key"), totals, times], schema=self.output_schema)
        changed = [row for row, amount in enumerate(amounts) if amount != 0]
        return Changes(
            output=ActivationRows(output.take(pa.array(changed, pa.uint32())), changed),
            state=ActivationRows(pa.record_batch([totals], schema=self.state_schema)),
            timers=[TimerChange(row, "flush", time + FLUSH_AFTER_US)
                    for row, time in enumerate(times.cast(pa.int64()).to_pylist())],
        )

    def on_timers(self, call: DueTimers) -> Changes:
        cleared = pa.record_batch([pa.nulls(len(call.keys), pa.int64())], schema=self.state_schema)
        return Changes(state=ActivationRows(cleared))
