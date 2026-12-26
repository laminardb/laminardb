"""Account monitor; all authoritative state and timers stay in LaminarDB."""

import pyarrow as pa
from laminardb_process import ActivationRows, Changes, DueTimers, KeyedRows, ProcessFunction, TimerChange

THRESHOLD = 100
INACTIVITY_US = 10_000


class AccountActivity(ProcessFunction):
    function_id = "account_activity"
    pipeline_state_id = "account_monitor_v1"
    input_schema = pa.schema([
        pa.field("account", pa.utf8(), nullable=False),
        pa.field("amount", pa.int64(), nullable=False),
        pa.field("ts", pa.timestamp("us"), nullable=False),
    ])
    output_schema = pa.schema([
        pa.field("account", pa.utf8(), nullable=False),
        pa.field("kind", pa.utf8(), nullable=False),
        pa.field("total", pa.int64(), nullable=False),
        pa.field("ts", pa.timestamp("us"), nullable=False),
    ])
    state_schema = pa.schema([pa.field("total", pa.int64())])
    key_columns = ("account",)
    event_time_column = "ts"
    output_event_time_column = "ts"
    timer_names = ("inactive",)

    def process_rows(self, call: KeyedRows) -> Changes:
        totals_by_account = [total or 0 for total in call.state.column("total").to_pylist()]
        kinds = []
        totals = []
        for account, amount in zip(call.key_indices.to_pylist(), call.rows.column("amount").to_pylist()):
            before = totals_by_account[account]
            total = before + amount
            totals_by_account[account] = total
            kinds.append("threshold" if before < THRESHOLD <= total else "running")
            totals.append(total)

        totals = pa.array(totals, pa.int64())
        times = call.rows.column("ts")
        output = pa.record_batch(
            [call.rows.column("account"), pa.array(kinds), totals, times], schema=self.output_schema)
        return Changes(
            output=ActivationRows(output),
            state=ActivationRows(pa.record_batch([totals], schema=self.state_schema)),
            timers=[TimerChange(row, "inactive", time + INACTIVITY_US)
                    for row, time in enumerate(times.cast(pa.int64()).to_pylist())],
        )

    def on_timers(self, call: DueTimers) -> Changes:
        kinds = pa.array(["inactive"] * len(call.keys))
        totals = call.state.column("total").fill_null(0)
        output = pa.record_batch([call.keys, kinds, totals, call.times], schema=self.output_schema)
        return Changes(output=ActivationRows(output))
