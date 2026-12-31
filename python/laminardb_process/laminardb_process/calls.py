"""What a handler gets for one call, and what it returns."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field

import pyarrow as pa


@dataclass(frozen=True)
class KeyedRows:
    """Input rows of many keys, and of one key more than once. The rows of a key are in arrival order."""

    rows: pa.RecordBatch
    key_indices: pa.UInt32Array
    """For each input row, the row of its key in ``state``."""
    state: pa.RecordBatch
    """The state of each key before the call. All columns are null for a key without state."""
    processing_time_us: int | None = None
    """The engine's wall clock, in UTC microseconds. Set only for a function with
    ``processing_time_timer_names``. A replay has another one."""


@dataclass(frozen=True)
class DueTimers:
    """Timers that fired, at most one of each key. Row ``i`` of ``state`` belongs to timer ``i``."""

    keys: pa.StringArray
    names: pa.StringArray
    times: pa.TimestampArray
    """The time that each timer was set to, on its own clock."""
    state: pa.RecordBatch
    processing_time_us: int | None = None
    """As in :class:`KeyedRows`."""
    watermark_us: int | None = None
    """The watermark, when these are processing-time timers. ``None`` for event-time timers. One call has
    timers of one clock."""

    @property
    def event_times(self) -> pa.TimestampArray:
        """The event time of each timer, before which its output may not be: its own time, or the
        watermark for a processing-time timer."""
        if self.watermark_us is None:
            return self.times
        return pa.array([self.watermark_us] * len(self.times), pa.timestamp("us"))


@dataclass(frozen=True)
class ActivationRows:
    """Rows that belong to activations. An activation is one input row or one timer of the call, named
    by its position."""

    rows: pa.RecordBatch
    activations: Sequence[int] | pa.Array | None = None
    """The activation of each row, in ascending order. ``None`` when row ``i`` belongs to activation
    ``i``."""


@dataclass(frozen=True)
class TimerChange:
    """Set a timer of the activation's key to ``at_us``, UTC microseconds, or cancel it with ``None``."""

    activation: int
    name: str
    at_us: int | None


@dataclass(frozen=True)
class RecordError:
    """An activation that cannot be processed. The manifest's ``record_error_policy`` decides whether
    the engine skips it or stops the pipeline."""

    activation: int
    message: str


@dataclass(frozen=True)
class Changes:
    """What a handler proposes for one call. The engine applies all of it, or nothing when any part is
    invalid. Every list is in ascending order of activations."""

    output: ActivationRows | None = None
    state: ActivationRows | None = None
    """The new state of an activation's key, at most one row for each activation. A row of nulls clears
    it. The handler carries the state from one row of a key to the next itself, so only the last row of
    a key counts."""
    timers: Sequence[TimerChange] = ()
    errors: Sequence[RecordError] = ()
    named_outputs: Mapping[str, ActivationRows] = field(default_factory=dict)
    """Rows for the outputs that the function declares in ``named_outputs``, by their names."""
