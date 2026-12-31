from google.protobuf.internal import containers as _containers
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class CheckRequest(_message.Message):
    __slots__ = ("manifest_sha256",)
    MANIFEST_SHA256_FIELD_NUMBER: _ClassVar[int]
    manifest_sha256: bytes
    def __init__(self, manifest_sha256: _Optional[bytes] = ...) -> None: ...

class CheckReply(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class Call(_message.Message):
    __slots__ = ("manifest_sha256", "rows", "timers_ipc", "state_ipc", "processing_time_us", "watermark_us")
    MANIFEST_SHA256_FIELD_NUMBER: _ClassVar[int]
    ROWS_FIELD_NUMBER: _ClassVar[int]
    TIMERS_IPC_FIELD_NUMBER: _ClassVar[int]
    STATE_IPC_FIELD_NUMBER: _ClassVar[int]
    PROCESSING_TIME_US_FIELD_NUMBER: _ClassVar[int]
    WATERMARK_US_FIELD_NUMBER: _ClassVar[int]
    manifest_sha256: bytes
    rows: KeyedRows
    timers_ipc: bytes
    state_ipc: bytes
    processing_time_us: int
    watermark_us: int
    def __init__(self, manifest_sha256: _Optional[bytes] = ..., rows: _Optional[_Union[KeyedRows, _Mapping]] = ..., timers_ipc: _Optional[bytes] = ..., state_ipc: _Optional[bytes] = ..., processing_time_us: _Optional[int] = ..., watermark_us: _Optional[int] = ...) -> None: ...

class KeyedRows(_message.Message):
    __slots__ = ("input_ipc", "key_indices")
    INPUT_IPC_FIELD_NUMBER: _ClassVar[int]
    KEY_INDICES_FIELD_NUMBER: _ClassVar[int]
    input_ipc: bytes
    key_indices: _containers.RepeatedScalarFieldContainer[int]
    def __init__(self, input_ipc: _Optional[bytes] = ..., key_indices: _Optional[_Iterable[int]] = ...) -> None: ...

class Reply(_message.Message):
    __slots__ = ("changes", "failure")
    CHANGES_FIELD_NUMBER: _ClassVar[int]
    FAILURE_FIELD_NUMBER: _ClassVar[int]
    changes: Changes
    failure: str
    def __init__(self, changes: _Optional[_Union[Changes, _Mapping]] = ..., failure: _Optional[str] = ...) -> None: ...

class Changes(_message.Message):
    __slots__ = ("output", "state", "timers", "errors", "named_outputs")
    OUTPUT_FIELD_NUMBER: _ClassVar[int]
    STATE_FIELD_NUMBER: _ClassVar[int]
    TIMERS_FIELD_NUMBER: _ClassVar[int]
    ERRORS_FIELD_NUMBER: _ClassVar[int]
    NAMED_OUTPUTS_FIELD_NUMBER: _ClassVar[int]
    output: ActivationRows
    state: ActivationRows
    timers: _containers.RepeatedCompositeFieldContainer[TimerChange]
    errors: _containers.RepeatedCompositeFieldContainer[RecordError]
    named_outputs: _containers.RepeatedCompositeFieldContainer[NamedOutput]
    def __init__(self, output: _Optional[_Union[ActivationRows, _Mapping]] = ..., state: _Optional[_Union[ActivationRows, _Mapping]] = ..., timers: _Optional[_Iterable[_Union[TimerChange, _Mapping]]] = ..., errors: _Optional[_Iterable[_Union[RecordError, _Mapping]]] = ..., named_outputs: _Optional[_Iterable[_Union[NamedOutput, _Mapping]]] = ...) -> None: ...

class NamedOutput(_message.Message):
    __slots__ = ("name", "rows")
    NAME_FIELD_NUMBER: _ClassVar[int]
    ROWS_FIELD_NUMBER: _ClassVar[int]
    name: str
    rows: ActivationRows
    def __init__(self, name: _Optional[str] = ..., rows: _Optional[_Union[ActivationRows, _Mapping]] = ...) -> None: ...

class ActivationRows(_message.Message):
    __slots__ = ("arrow_ipc", "activations")
    ARROW_IPC_FIELD_NUMBER: _ClassVar[int]
    ACTIVATIONS_FIELD_NUMBER: _ClassVar[int]
    arrow_ipc: bytes
    activations: Activations
    def __init__(self, arrow_ipc: _Optional[bytes] = ..., activations: _Optional[_Union[Activations, _Mapping]] = ...) -> None: ...

class Activations(_message.Message):
    __slots__ = ("positions",)
    POSITIONS_FIELD_NUMBER: _ClassVar[int]
    positions: _containers.RepeatedScalarFieldContainer[int]
    def __init__(self, positions: _Optional[_Iterable[int]] = ...) -> None: ...

class TimerChange(_message.Message):
    __slots__ = ("activation", "name", "at_us")
    ACTIVATION_FIELD_NUMBER: _ClassVar[int]
    NAME_FIELD_NUMBER: _ClassVar[int]
    AT_US_FIELD_NUMBER: _ClassVar[int]
    activation: int
    name: str
    at_us: int
    def __init__(self, activation: _Optional[int] = ..., name: _Optional[str] = ..., at_us: _Optional[int] = ...) -> None: ...

class RecordError(_message.Message):
    __slots__ = ("activation", "message")
    ACTIVATION_FIELD_NUMBER: _ClassVar[int]
    MESSAGE_FIELD_NUMBER: _ClassVar[int]
    activation: int
    message: str
    def __init__(self, activation: _Optional[int] = ..., message: _Optional[str] = ...) -> None: ...
