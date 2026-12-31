"""The manifest that binds a handler file to the engine."""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass
from datetime import timedelta
from hashlib import sha256
from typing import Any

import pyarrow as pa

from .function import COLUMN_TYPES, ProcessFunction, check_contract, writes_dead_letters

_VERSION = 3
# A function without named outputs, dead letters, added state columns, processing-time timers and a
# state_ttl, which the engine and the workers of release 0.47 can read.
_OLDEST_VERSION = 2
_PROTOCOL_VERSION = 2
# How the engine spreads keys over a cluster.
_PARTITIONING_ABI = 2
_RUNTIME = "remote_python"
_MAX_BYTES = 64 * 1024
_TYPE_NAMES = {data_type: name for name, data_type in COLUMN_TYPES.items()}


def _data_type(spec: dict[str, Any]) -> pa.DataType:
    if spec["type"] == "decimal128":
        return pa.decimal128(spec["precision"], spec["scale"])
    return COLUMN_TYPES[spec["type"]]


def _schema(fields: list[dict[str, Any]]) -> pa.Schema:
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
        if data.get("version") not in (_OLDEST_VERSION, _VERSION):
            raise ValueError(
                f"process manifest version {data.get('version')} is not supported; this worker reads "
                f"versions {_OLDEST_VERSION} and {_VERSION}")
        if data["protocol_version"] != _PROTOCOL_VERSION or data["runtime"] != _RUNTIME:
            raise ValueError(
                f"worker requires a {_RUNTIME} manifest with protocol version {_PROTOCOL_VERSION}")
        return cls(
            digest=sha256(raw).digest(),
            implementation_digest=bytes.fromhex(data["implementation_digest"]),
            handler_function=data["handler_function"],
            input_schema=_schema(data["input_schema"]),
            output_schema=_schema(data["output_schema"]),
            state_schema=_schema(data["state_schema"]),
        )


def build_manifest(function: type[ProcessFunction], implementation_digest: bytes) -> bytes:
    """The canonical manifest of a function. The engine compares it byte for byte with its own form."""
    check_contract(function)
    named_outputs = [
        {"name": name, "schema": _canonical_fields(output.schema), "event_time_column": output.event_time_column}
        for name, output in function.named_outputs.items()
    ]
    added_state_columns = list(function.added_state_columns)
    processing_time_timer_names = list(function.processing_time_timer_names)
    ttl = function.state_ttl
    state_ttl = {} if ttl is None else {"state_ttl_us": ttl // timedelta(microseconds=1)}
    needs_latest_version = (
        named_outputs or writes_dead_letters(function) or added_state_columns or processing_time_timer_names
        or state_ttl)
    manifest = json.dumps({
        "version": _VERSION if needs_latest_version else _OLDEST_VERSION,
        "protocol_version": _PROTOCOL_VERSION,
        "runtime": _RUNTIME,
        "function_id": function.function_id,
        "pipeline_state_id": function.pipeline_state_id,
        "implementation_digest": implementation_digest.hex(),
        "handler_function": function.__name__,
        "input_schema": _canonical_fields(function.input_schema),
        "output_schema": _canonical_fields(function.output_schema),
        "key_columns": list(function.key_columns),
        "partitioning_abi": _PARTITIONING_ABI,
        "event_time_column": function.event_time_column,
        "output_event_time_column": function.output_event_time_column,
        **({"named_outputs": named_outputs} if named_outputs else {}),
        "record_error_policy": function.record_error_policy,
        **({} if function.late_row_policy == "drop" else {"late_row_policy": function.late_row_policy}),
        "state_schema": _canonical_fields(function.state_schema),
        **({"added_state_columns": added_state_columns} if added_state_columns else {}),
        **state_ttl,
        "timer_names": list(function.timer_names),
        **({"processing_time_timer_names": processing_time_timer_names} if processing_time_timer_names else {}),
        "limits": asdict(function.limits),
    }, ensure_ascii=False, separators=(",", ":")).encode()
    if len(manifest) > _MAX_BYTES:
        raise ValueError(f"the manifest has {len(manifest)} bytes, and the engine takes at most {_MAX_BYTES}")
    return manifest


def _canonical_fields(schema: pa.Schema) -> list[dict[str, Any]]:
    return [
        {"name": field.name, "nullable": field.nullable, "data_type": _canonical_type(field)}
        for field in schema
    ]


def _canonical_type(field: pa.Field) -> dict[str, Any]:
    if pa.types.is_decimal128(field.type):
        return {"type": "decimal128", "precision": field.type.precision, "scale": field.type.scale}
    return {"type": _TYPE_NAMES[field.type]}
