"""Runs a process function in a test, without an engine."""

from __future__ import annotations

from collections.abc import Iterator, Mapping, Sequence
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc

from .calls import ActivationRows, Changes, DueTimers, KeyedRows
from .function import (
    DEAD_LETTER_OUTPUT,
    NamedOutput,
    ProcessFunction,
    check_contract,
    dead_letter_schema,
    writes_dead_letters,
)

_MAX_MESSAGE_BYTES = 512


class ProcessHarness:
    """Holds the state and the timers of a function, and applies its changes by the engine's rules.

    Changes that the engine would refuse raise ``ValueError``. The byte limits are not checked. Times
    are UTC microseconds.
    """

    def __init__(self, function: ProcessFunction) -> None:
        self._contract = type(function)
        check_contract(self._contract)
        self._function = function
        self.watermark_us: int | None = None
        self.late_rows = 0
        self.skipped_records = 0
        self._state: dict[str, pa.RecordBatch] = {}
        self._timers: dict[str, dict[str, int]] = {}
        self._schemas = {name: output.schema for name, output in self._contract.named_outputs.items()}
        if writes_dead_letters(self._contract):
            self._schemas[DEAD_LETTER_OUTPUT] = dead_letter_schema(self._contract)
        self._side_output: dict[str, list[pa.RecordBatch]] = {name: [] for name in self._schemas}

    def process_rows(self, rows: pa.RecordBatch | Sequence[Mapping[str, Any]]) -> pa.Table:
        """Apply input rows, and the timers that they set at or before the watermark. Returns the main output."""
        contract, limits = self._contract, self._contract.limits
        if not isinstance(rows, pa.RecordBatch):
            rows = pa.RecordBatch.from_pylist(list(rows), schema=contract.input_schema)
        _check_rows("input", rows, contract.input_schema)
        output: list[pa.RecordBatch] = []
        for step in _slices(self._on_time(rows), limits.max_input_rows):
            for batch in _slices(step, limits.max_batch_rows):
                output += self._call_rows(batch)
            output += self._fire_due_timers()
        return pa.Table.from_batches(output, contract.output_schema)

    def advance_watermark(self, to_us: int) -> pa.Table:
        """Move the watermark, which never goes back, and fire the timers that it reaches. Returns the main output."""
        if self.watermark_us is None or to_us > self.watermark_us:
            self.watermark_us = to_us
        return pa.Table.from_batches(list(self._fire_due_timers()), self._contract.output_schema)

    def take_output(self, name: str) -> pa.Table:
        """The rows of a named output, or of ``dead_letter``, since this was last called for it."""
        rows, self._side_output[name] = self._side_output[name], []
        return pa.Table.from_batches(rows, self._schemas[name])

    def state(self, key: str) -> dict[str, Any] | None:
        """The state of a key, or ``None`` when it has none."""
        state = self._state.get(key)
        return None if state is None else state.to_pylist()[0]

    def timers(self, key: str) -> dict[str, int]:
        """The time of each timer that a key has set."""
        return dict(self._timers.get(key, {}))

    def _on_time(self, rows: pa.RecordBatch) -> pa.RecordBatch:
        if self.watermark_us is None:
            return rows
        watermark = pa.scalar(self.watermark_us, pa.timestamp("us"))
        is_late = pc.less(rows.column(self._contract.event_time_column), watermark)
        late_rows = rows.filter(is_late)
        self.late_rows += late_rows.num_rows
        if self._contract.late_row_policy == "dead_letter":
            absent = [None] * late_rows.num_rows
            self._write_dead_letters("late_row", late_rows, messages=absent, timers=absent)
        return rows.filter(pc.invert(is_late))

    def _call_rows(self, rows: pa.RecordBatch) -> list[pa.RecordBatch]:
        row_keys = rows.column(self._contract.key_columns[0]).to_pylist()
        keys = list(dict.fromkeys(row_keys))
        positions = {key: position for position, key in enumerate(keys)}
        key_indices = pa.array([positions[key] for key in row_keys], pa.uint32())
        changes = self._function(KeyedRows(rows, key_indices, self._state_of(keys)))
        return self._apply(changes, rows, fired=None)

    def _fire_due_timers(self) -> Iterator[pa.RecordBatch]:
        while due := self._next_timers():
            keys = [key for _, key, _ in due]
            times = [at_us for at_us, _, _ in due]
            names = [name for _, _, name in due]
            changes = self._function(DueTimers(
                pa.array(keys, pa.utf8()), pa.array(names, pa.utf8()), pa.array(times, pa.timestamp("us")),
                self._state_of(keys)))
            yield from self._apply(changes, self._timer_records(keys, times), fired=names)

    def _timer_records(self, keys: list[str], times: list[int]) -> pa.RecordBatch:
        """Timers as input rows, of which only the key and the time are set."""
        key, event_time = self._contract.key_columns[0], self._contract.event_time_column
        schema = pa.schema([field.with_nullable(True) for field in self._contract.input_schema])
        return pa.RecordBatch.from_pylist([{key: of, event_time: at_us} for of, at_us in zip(keys, times)], schema)

    def _next_timers(self) -> list[tuple[int, str, str]]:
        """The time, key and name of the timers to fire next, at most one of each key."""
        if self.watermark_us is None:
            return []
        first_of_keys = (
            min((at_us, key, name) for name, at_us in timers.items()) for key, timers in self._timers.items())
        due = sorted(timer for timer in first_of_keys if timer[0] <= self.watermark_us)
        limits = self._contract.limits
        return due[:min(limits.max_batch_rows, limits.max_timer_callbacks_per_step)]

    def _state_of(self, keys: list[str]) -> pa.RecordBatch:
        schema = self._contract.state_schema
        absent = pa.record_batch([pa.nulls(1, field.type) for field in schema], schema=schema)
        states = pa.Table.from_batches([self._state.get(key, absent) for key in keys], schema)
        return states.combine_chunks().to_batches()[0]

    def _apply(self, changes: Changes, records: pa.RecordBatch, fired: list[str] | None) -> list[pa.RecordBatch]:
        """Check a call's changes, then apply all of them. ``fired`` names the timers of a timer call."""
        contract = self._contract
        keys = records.column(contract.key_columns[0]).to_pylist()
        times = _times(records, contract.event_time_column)
        output_of = self._activations_of_outputs(changes, times)
        state_of = _activations("state", changes.state, len(keys), repeatable=False)
        timers_of = _ascending("timers", [change.activation for change in changes.timers], len(keys), repeatable=True)
        failed = _ascending("errors", [error.activation for error in changes.errors], len(keys), repeatable=False)
        if set(failed).intersection([*output_of, *state_of, *timers_of]):
            raise ValueError("a record error comes together with output, state or a timer of its activation")
        if failed and contract.record_error_policy == "fail":
            raise ValueError(f"the function could not process a record: {changes.errors[0].message}")
        states = self._changed_states(changes.state, [keys[activation] for activation in state_of])
        timers = self._changed_timers(changes, keys, times, fired)
        self._check_limits(states, timers)
        self._state, self._timers = states, timers
        self.skipped_records += len(failed)
        for name, output in changes.named_outputs.items():
            self._side_output[name].append(output.rows)
        if failed and contract.record_error_policy == "dead_letter":
            self._write_dead_letters(
                "row_error" if fired is None else "timer_error",
                records.take(pa.array(failed)),
                messages=[_bounded(error.message) for error in changes.errors],
                timers=[None if fired is None else fired[activation] for activation in failed])
        return [] if changes.output is None else [changes.output.rows]

    def _activations_of_outputs(self, changes: Changes, times: list[int]) -> list[int]:
        """Check the rows of every output, and return the activation of each."""
        contract = self._contract
        main = NamedOutput(contract.output_schema, contract.output_event_time_column)
        activations = _checked_output("output", main, changes.output, times)
        for name, rows in changes.named_outputs.items():
            if name not in contract.named_outputs:
                raise ValueError(f"output '{name}' is not one of named_outputs")
            activations += _checked_output(f"output '{name}'", contract.named_outputs[name], rows, times)
        if len(activations) > contract.limits.max_output_rows:
            raise ValueError("the output of a call has more than max_output_rows rows")
        return activations

    def _write_dead_letters(
        self, reason: str, records: pa.RecordBatch, messages: Sequence[str | None], timers: Sequence[str | None],
    ) -> None:
        letters = [
            *records.columns,
            pa.array([reason] * records.num_rows, pa.utf8()),
            pa.array(messages, pa.utf8()),
            pa.array(timers, pa.utf8()),
        ]
        self._side_output[DEAD_LETTER_OUTPUT].append(
            pa.record_batch(letters, schema=self._schemas[DEAD_LETTER_OUTPUT]))

    def _changed_states(self, state: ActivationRows | None, keys: list[str]) -> dict[str, pa.RecordBatch]:
        states = dict(self._state)
        if state is None:
            return states
        _check_rows("state", state.rows, self._contract.state_schema)
        for row, key in enumerate(keys):
            values = state.rows.slice(row, 1)
            if all(column.null_count for column in values.columns):
                states.pop(key, None)
            else:
                states[key] = values
        return states

    def _changed_timers(
        self, changes: Changes, keys: list[str], times: list[int], fired: list[str] | None,
    ) -> dict[str, dict[str, int]]:
        timers = self._timers | {key: dict(self._timers.get(key, {})) for key in keys}
        for key, name in zip(keys, fired or ()):
            del timers[key][name]
        for change in changes.timers:
            if change.name not in self._contract.timer_names:
                raise ValueError(f"timer '{change.name}' is not one of timer_names")
            of_key = timers[keys[change.activation]]
            if change.at_us is None:
                of_key.pop(change.name, None)
            elif fired is None:
                of_key[change.name] = change.at_us if self.watermark_us is None else max(
                    change.at_us, self.watermark_us)
            elif change.at_us > times[change.activation]:
                of_key[change.name] = change.at_us
            else:
                raise ValueError(f"timer '{change.name}' is not later than the timer that set it")
        return {key: of_key for key, of_key in timers.items() if of_key}

    def _check_limits(self, states: dict[str, pa.RecordBatch], timers: dict[str, dict[str, int]]) -> None:
        limits = self._contract.limits
        if len(states.keys() | timers.keys()) > limits.max_keys:
            raise ValueError("more than max_keys keys have state or timers")
        if sum(map(len, timers.values())) > limits.max_timers:
            raise ValueError("more than max_timers timers are set")


def _bounded(message: str) -> str:
    """A dead letter's message, cut to whole characters."""
    return message.encode()[:_MAX_MESSAGE_BYTES].decode(errors="ignore")


def _slices(rows: pa.RecordBatch, size: int) -> Iterator[pa.RecordBatch]:
    return (rows.slice(start, size) for start in range(0, rows.num_rows, size))


def _times(rows: pa.RecordBatch, column: str) -> list[int]:
    return rows.column(column).cast(pa.int64()).to_pylist()


def _checked_output(what: str, output: NamedOutput, rows: ActivationRows | None, times: list[int]) -> list[int]:
    """Check the rows of one output, and return the activation of each."""
    if rows is None:
        return []
    activations = _activations(what, rows, len(times), repeatable=True)
    _check_rows(what, rows.rows, output.schema)
    if any(at_us < times[activation]
           for at_us, activation in zip(_times(rows.rows, output.event_time_column), activations)):
        raise ValueError(f"a row of the {what} is older than its activation")
    return activations


def _check_rows(what: str, rows: pa.RecordBatch, schema: pa.Schema) -> None:
    if not rows.schema.equals(schema, check_metadata=True):
        raise ValueError(f"the {what} rows have the schema\n{rows.schema}\ninstead of\n{schema}")
    for field, column in zip(schema, rows.columns):
        if column.null_count and not field.nullable:
            raise ValueError(f"{what} column '{field.name}' has a null and is not nullable")


def _activations(what: str, rows: ActivationRows | None, count: int, repeatable: bool) -> list[int]:
    """The activation of each row."""
    if rows is None:
        return []
    if rows.activations is None:
        activations: list[int] = list(range(count))
    elif isinstance(rows.activations, pa.Array):
        activations = rows.activations.to_pylist()
    else:
        activations = list(rows.activations)
    if len(activations) != rows.rows.num_rows:
        raise ValueError(f"{rows.rows.num_rows} {what} rows for {len(activations)} activations")
    return _ascending(what, activations, count, repeatable)


def _ascending(what: str, activations: list[int], count: int, repeatable: bool) -> list[int]:
    lowest = 0
    for activation in activations:
        if not lowest <= activation < count:
            raise ValueError(
                f"{what} for activation {activation}, which is out of order, repeated or not one of the "
                f"call's {count}")
        lowest = activation if repeatable else activation + 1
    return activations
