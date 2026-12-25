"""Handler types and the manifest that binds them."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from hashlib import sha256
import json

import pyarrow as pa


@dataclass(frozen=True)
class KeyedRows:
    """Input rows of many keys, and of one key more than once. The rows of a key are in arrival order."""

    rows: pa.RecordBatch
    key_indices: pa.UInt32Array
    """For each input row, the row of its key in ``state``."""
    state: pa.RecordBatch
    """The state of each key before the call. All columns are null for a key without state."""


@dataclass(frozen=True)
class DueTimers:
    """Timers that fired, at most one of each key. Row ``i`` of ``state`` belongs to timer ``i``."""

    keys: pa.StringArray
    names: pa.StringArray
    times: pa.TimestampArray
    state: pa.RecordBatch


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


_DATA_TYPES = {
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


def _data_type(spec: dict) -> pa.DataType:
    if spec["type"] == "decimal128":
        return pa.decimal128(spec["precision"], spec["scale"])
    return _DATA_TYPES[spec["type"]]


def _schema(fields: list[dict]) -> pa.Schema:
    return pa.schema([
        pa.field(field["name"], _data_type(field["data_type"]), nullable=field["nullable"])
        for field in fields
    ])


@dataclass(frozen=True)
class Manifest:
    """What the worker needs of a manifest. The engine validates the whole document, and every call
    carries the digest that both sides must agree on."""

    digest: bytes
    implementation_digest: bytes
    handler_function: str
    input_schema: pa.Schema
    output_schema: pa.Schema
    state_schema: pa.Schema

    @classmethod
    def from_bytes(cls, raw: bytes) -> Manifest:
        # A checked-in manifest may have one platform line ending. The host binds the
        # canonical JSON bytes, which do not include that terminator.
        raw = raw.removesuffix(b"\r\n").removesuffix(b"\n")
        data = json.loads(raw)
        if not isinstance(data, dict):
            raise ValueError("process manifest is not an object")
        if data.get("version") != 2:
            raise ValueError(
                f"process manifest version {data.get('version')} is not supported; this worker reads version 2")
        if data["protocol_version"] != 2 or data["runtime"] != "remote_python":
            raise ValueError("worker requires a remote_python manifest with protocol version 2")
        return cls(
            digest=sha256(raw).digest(),
            implementation_digest=bytes.fromhex(data["implementation_digest"]),
            handler_function=data["handler_function"],
            input_schema=_schema(data["input_schema"]),
            output_schema=_schema(data["output_schema"]),
            state_schema=_schema(data["state_schema"]),
        )
