"""The manifest that binds a handler file to the engine."""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass
from hashlib import sha256
from typing import Any

import pyarrow as pa

from .function import COLUMN_TYPES, ProcessFunction, check_contract, writes_dead_letters

_VERSION = 3
# A function without named outputs, dead letters and added state columns, which the engine and the
# workers of release 0.47 can read.
_FIRST_VERSION = 2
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
        if data.get("version") not in (_FIRST_VERSION, _VERSION):
            raise ValueError(
                f"process manifest version {data.get('version')} is not supported; this worker reads "
                f"versions {_FIRST_VERSION} and {_VERSION}")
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
    is_first_version = not named_outputs and not writes_dead_letters(function) and not added_state_columns
    manifest = json.dumps({
        "version": _FIRST_VERSION if is_first_version else _VERSION,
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
        "timer_names": list(function.timer_names),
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
