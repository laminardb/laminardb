"""A process function as a class: its contract and its handler in one file."""

from __future__ import annotations

import re
from abc import ABC, abstractmethod
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass
from datetime import timedelta
from typing import ClassVar, Literal

import pyarrow as pa

from .calls import Changes, DueTimers, KeyedRows

COLUMN_TYPES = {
    "boolean": pa.bool_(),
    "int8": pa.int8(),
    "int16": pa.int16(),
    "int32": pa.int32(),
    "int64": pa.int64(),
    "float32": pa.float32(),
    "float64": pa.float64(),
    "utf8": pa.utf8(),
    "binary": pa.binary(),
    "timestamp_microsecond_utc": pa.timestamp("us"),
}
"""The types that a column can have besides ``decimal128``, by their names in a manifest."""
_MAX_COLUMNS = 256
_CHANGELOG_COLUMNS = {"_op", "__op", "__weight"}
_MAX_NAMED_OUTPUTS = 16
DEAD_LETTER_OUTPUT = "dead_letter"
"""The output that takes the records which a function did not apply."""


@dataclass(frozen=True)
class Limits:
    """Bounds that the engine enforces. The defaults are the engine's own."""

    max_keys: int = 100_000
    """Keys with state or timers."""
    max_timers: int = 100_000
    max_state_bytes: int = 64 * 1024 * 1024
    max_batch_rows: int = 256
    """Rows or timers of one call."""
    max_input_rows: int = 4096
    """Rows of one engine step. A larger delivery takes several."""
    max_input_bytes: int = 16 * 1024 * 1024
    max_output_rows: int = 4096
    """Rows of one call over all outputs, so size it for ``max_batch_rows`` activations."""
    max_output_bytes: int = 16 * 1024 * 1024
    max_timer_callbacks_per_step: int = 256


@dataclass(frozen=True)
class NamedOutput:
    """An output besides the main one, which the engine publishes as the stream ``<main output>_<name>``."""

    schema: pa.Schema
    event_time_column: str


class ProcessFunction(ABC):
    """A keyed function whose state and timers the engine owns.

    A subclass sets the attributes and implements :meth:`process_rows`, and :meth:`on_timers` when it
    has timers. A worker creates one instance without arguments and calls it from up to
    ``max_in_flight`` threads at once. What the instance keeps is not managed state: it is lost with
    the worker, so keep only what ``__init__`` can load again.
    """

    function_id: ClassVar[str]
    """Identity of the function. A new version continues the state only under the same one."""
    pipeline_state_id: ClassVar[str]
    """Identity of the pipeline's state. Two pipelines need different ones."""
    input_schema: ClassVar[pa.Schema]
    """The source's columns, with their exact types and nullability."""
    output_schema: ClassVar[pa.Schema]
    state_schema: ClassVar[pa.Schema]
    """What the engine keeps for each key. Every column is nullable."""
    added_state_columns: ClassVar[Sequence[str]] = ()
    """The columns at the end of ``state_schema`` that a later version of the function added. They are
    null in state from before them. Keep them here for as long as the state lives."""
    key_columns: ClassVar[Sequence[str]]
    """The input column that rows are keyed by. The engine takes one, of type ``utf8``."""
    event_time_column: ClassVar[str]
    output_event_time_column: ClassVar[str]
    named_outputs: ClassVar[Mapping[str, NamedOutput]] = {}
    """Further outputs by their names, which are lowercase SQL identifiers."""
    timer_names: ClassVar[Sequence[str]] = ()
    """Timers that fire once the watermark reaches their time."""
    processing_time_timer_names: ClassVar[Sequence[str]] = ()
    """Timers that fire once the engine's wall clock reaches their time, also while no row arrives."""
    state_ttl: ClassVar[timedelta | None] = None
    """How long a key keeps its state and its timers after its latest row, by event time. ``None`` keeps
    them until the handler clears them."""
    record_error_policy: ClassVar[Literal["fail", "skip", "dead_letter"]] = "fail"
    """Whether a :class:`RecordError` stops the pipeline, or the engine counts and skips the record.
    With ``"dead_letter"`` it also writes the record to the output ``dead_letter``."""
    late_row_policy: ClassVar[Literal["drop", "dead_letter"]] = "drop"
    """Whether the engine also writes a late row to the output ``dead_letter`` when it drops it."""
    limits: ClassVar[Limits] = Limits()

    @abstractmethod
    def process_rows(self, call: KeyedRows) -> Changes:
        """Propose the changes that new input rows make."""

    def on_timers(self, call: DueTimers) -> Changes:
        """Propose the changes that timers make when they fire."""
        raise NotImplementedError(f"{type(self).__name__} has no on_timers")

    def __call__(self, call: KeyedRows | DueTimers) -> Changes:
        return self.on_timers(call) if isinstance(call, DueTimers) else self.process_rows(call)


def check_contract(function: type[ProcessFunction]) -> None:
    """Raise ``ValueError`` for a contract that breaks the engine's rules, which it checks again."""
    if not function.__name__.isascii():
        raise ValueError(f"the class name {function.__name__} has characters that are not ASCII")
    missing = [name for name in ProcessFunction.__annotations__ if not hasattr(function, name)]
    if missing:
        raise ValueError(f"{function.__name__} does not set {', '.join(missing)}")
    if not function.function_id or not function.pipeline_state_id:
        raise ValueError("function_id and pipeline_state_id must not be empty")
    _check_stream_columns("input_schema", function.input_schema)
    _check_stream_columns("output_schema", function.output_schema)
    _check_columns("state_schema", function.state_schema)
    if isinstance(function.key_columns, str) or len(function.key_columns) != 1:
        raise ValueError("key_columns must be a sequence of one column name")
    _require_column(function.input_schema, "key_columns", function.key_columns[0], pa.utf8())
    _require_column(function.input_schema, "event_time_column", function.event_time_column, pa.timestamp("us"))
    _require_column(function.output_schema, "output_event_time_column", function.output_event_time_column,
                    pa.timestamp("us"))
    if len(function.state_schema) == 0 or not all(field.nullable for field in function.state_schema):
        raise ValueError("state_schema needs at least one column, and all of them nullable")
    added = list(function.added_state_columns)
    if isinstance(function.added_state_columns, str) or len(added) >= len(function.state_schema) \
            or function.state_schema.names[len(function.state_schema) - len(added):] != added:
        raise ValueError("added_state_columns must name the last columns of state_schema in their order, "
                         "and not all of them")
    _check_timers(function)
    if function.state_ttl is not None and not 0 < function.state_ttl // timedelta(microseconds=1) < 2**63:
        raise ValueError("state_ttl must be positive and fit into 64 bits of microseconds")
    if function.record_error_policy not in ("fail", "skip", "dead_letter"):
        raise ValueError("record_error_policy must be 'fail', 'skip' or 'dead_letter'")
    if function.late_row_policy not in ("drop", "dead_letter"):
        raise ValueError("late_row_policy must be 'drop' or 'dead_letter'")
    _check_side_outputs(function)
    not_positive = [name for name, limit in asdict(function.limits).items() if limit < 1 and name != "max_timers"]
    if not_positive:
        raise ValueError(f"limits must be positive: {', '.join(not_positive)}")
    if function.limits.max_timers < 0:
        raise ValueError("max_timers must not be negative")
    if function.limits.max_batch_rows >= 2**32:
        raise ValueError("max_batch_rows must be less than 2**32")


def _check_timers(function: type[ProcessFunction]) -> None:
    declared = (function.timer_names, function.processing_time_timer_names)
    names = [name for names in declared for name in names]
    if any(isinstance(names, str) for names in declared) or len(set(names)) != len(names) or not all(names):
        raise ValueError("timer_names and processing_time_timer_names must be sequences of names, all different")
    if names and function.on_timers is ProcessFunction.on_timers:
        raise ValueError(f"{function.__name__} has timers but no on_timers")


def writes_dead_letters(function: type[ProcessFunction]) -> bool:
    return "dead_letter" in (function.record_error_policy, function.late_row_policy)


def dead_letter_schema(function: type[ProcessFunction]) -> pa.Schema:
    """The input columns and the reason. A timer that failed has only the key and the time."""
    of_timers = {*function.key_columns, function.event_time_column}
    return pa.schema([
        *(field.with_nullable(field.name not in of_timers) for field in function.input_schema),
        pa.field("dead_letter_reason", pa.utf8(), nullable=False),
        pa.field("dead_letter_error", pa.utf8()),
        pa.field("dead_letter_timer", pa.utf8()),
    ])


def _check_side_outputs(function: type[ProcessFunction]) -> None:
    if len(function.named_outputs) > _MAX_NAMED_OUTPUTS:
        raise ValueError(f"named_outputs has more than {_MAX_NAMED_OUTPUTS} outputs")
    for name, output in function.named_outputs.items():
        if name == DEAD_LETTER_OUTPUT or not re.fullmatch("[a-z_][a-z0-9_]{0,127}", name):
            raise ValueError(f"named_outputs: '{name}' is not a lowercase SQL identifier, or is reserved")
        _check_stream_columns(f"output '{name}'", output.schema)
        _require_column(output.schema, f"output '{name}'", output.event_time_column, pa.timestamp("us"))
    if writes_dead_letters(function):
        _check_columns("dead letters", dead_letter_schema(function))


def _check_stream_columns(attribute: str, schema: pa.Schema) -> None:
    _check_columns(attribute, schema)
    reserved = [name for name in schema.names if name.lower() in _CHANGELOG_COLUMNS]
    if reserved:
        raise ValueError(f"{attribute}: {', '.join(reserved)} is reserved for changelogs")


def _check_columns(attribute: str, schema: pa.Schema) -> None:
    if len(schema) > _MAX_COLUMNS:
        raise ValueError(f"{attribute} has more than {_MAX_COLUMNS} columns")
    if len({name for name in schema.names if name}) != len(schema):
        raise ValueError(f"{attribute}: column names must be different and not empty")
    if schema.metadata or any(field.metadata for field in schema):
        raise ValueError(f"{attribute} must not have metadata")
    for field in schema:
        if field.type not in COLUMN_TYPES.values() and not pa.types.is_decimal128(field.type):
            raise ValueError(
                f"{attribute}: column '{field.name}' has type {field.type}; a process function takes "
                f"decimal128, {', '.join(str(data_type) for data_type in COLUMN_TYPES.values())}")


def _require_column(schema: pa.Schema, attribute: str, name: str, data_type: pa.DataType) -> None:
    index = schema.get_field_index(name)
    if index < 0:
        raise ValueError(f"{attribute}: there is no column '{name}'")
    field = schema.field(index)
    if field.type != data_type or field.nullable:
        raise ValueError(f"{attribute}: column '{name}' must be {data_type} and not nullable")
