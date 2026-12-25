"""Bounded, loopback-only gRPC worker for Python process functions."""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
import importlib.util
from hashlib import sha256
import ipaddress
import os
from pathlib import Path
import signal
import sys
import threading
import traceback
from types import ModuleType
from typing import Callable

import grpc
import pyarrow as pa

from . import process_worker_pb2 as wire
from .contract import ActivationRows, Changes, DueTimers, KeyedRows, Manifest


Handler = Callable[[KeyedRows | DueTimers], Changes]
_IPC_OPTIONS = pa.ipc.IpcWriteOptions(compression=None)
_TIMER_SCHEMA = pa.schema([
    pa.field("key", pa.utf8(), nullable=False),
    pa.field("name", pa.utf8(), nullable=False),
    pa.field("at", pa.timestamp("us"), nullable=False),
])


def _decode_batch(raw: bytes, schema: pa.Schema) -> pa.RecordBatch:
    with pa.ipc.open_stream(raw) as reader:
        if not reader.schema.equals(schema, check_metadata=True):
            raise ValueError("a batch of the call has another schema than the manifest")
        return reader.read_next_batch()


def _encode_batch(batch: pa.RecordBatch) -> bytes:
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, batch.schema, options=_IPC_OPTIONS) as writer:
        writer.write_batch(batch)
    return sink.getvalue().to_pybytes()


def _decode_call(call: wire.Call, manifest: Manifest) -> KeyedRows | DueTimers:
    state = _decode_batch(call.state_ipc, manifest.state_schema)
    if call.HasField("rows"):
        rows = _decode_batch(call.rows.input_ipc, manifest.input_schema)
        return KeyedRows(rows, pa.array(call.rows.key_indices, pa.uint32()), state)
    timers = _decode_batch(call.timers_ipc, _TIMER_SCHEMA)
    return DueTimers(*timers.columns, state)


def _encode_rows(rows: ActivationRows | None) -> wire.ActivationRows | None:
    if rows is None:
        return None
    positions = rows.activations
    if isinstance(positions, pa.Array):
        positions = positions.to_pylist()
    return wire.ActivationRows(
        arrow_ipc=_encode_batch(rows.rows),
        activations=None if positions is None else wire.Activations(positions=positions),
    )


def _encode_changes(changes: Changes) -> wire.Changes:
    return wire.Changes(
        output=_encode_rows(changes.output),
        state=_encode_rows(changes.state),
        timers=[wire.TimerChange(activation=change.activation, name=change.name, at_us=change.at_us)
                for change in changes.timers],
        errors=[wire.RecordError(activation=error.activation, message=error.message)
                for error in changes.errors],
    )


class ProcessWorker:
    def __init__(self, manifest: Manifest, handler: Handler):
        self.manifest = manifest
        self.handler = handler

    def invoke(self, call: wire.Call, context: grpc.ServicerContext) -> wire.Reply:
        if call.manifest_sha256 != self.manifest.digest:
            context.abort(grpc.StatusCode.FAILED_PRECONDITION, "the host and the worker have different manifests")
        try:
            activations = _decode_call(call, self.manifest)
        except Exception as exc:
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, f"{type(exc).__name__}: {exc}")
        try:
            return wire.Reply(changes=_encode_changes(self.handler(activations)))
        except Exception as exc:
            traceback.print_exc()
            return wire.Reply(failure=f"{type(exc).__name__}: {exc}"[:512])


def serve(manifest: Manifest, handler: Handler, bind: str, max_in_flight: int = 2) -> None:
    """Serve one immutable package on an explicit loopback IP address."""
    host, separator, port_text = bind.rpartition(":")
    if not separator:
        raise ValueError("bind must be an explicit loopback IP and port")
    address = ipaddress.ip_address(host.strip("[]"))
    if not address.is_loopback:
        raise ValueError("plaintext process worker must bind to loopback")
    port = int(port_text)
    if not 0 <= port <= 65535 or not 1 <= max_in_flight <= 32:
        raise ValueError("invalid worker port or concurrency")
    pa.set_cpu_count(max_in_flight)
    pa.set_io_thread_count(max_in_flight)
    worker = ProcessWorker(manifest, handler)
    # No maximum_concurrent_rpcs, which refuses calls: the host can send one before the thread of its
    # last one is free, and a call that it gave up keeps its thread until the handler returns.
    with ThreadPoolExecutor(max_workers=max_in_flight) as pool:
        server = grpc.server(
            pool,
            # The host bounds the messages in both directions.
            options=(("grpc.max_receive_message_length", -1),
                     ("grpc.max_send_message_length", -1),
                     ("grpc.so_reuseport", 0)),
        )
        service = wire.DESCRIPTOR.services_by_name["ProcessWorker"].full_name
        method = grpc.unary_unary_rpc_method_handler(
            worker.invoke,
            request_deserializer=wire.Call.FromString,
            response_serializer=wire.Reply.SerializeToString,
        )
        server.add_generic_rpc_handlers((grpc.method_handlers_generic_handler(service, {"Invoke": method}),))
        bound_port = server.add_insecure_port(f"{host}:{port}")
        if bound_port == 0:
            raise OSError("failed to bind process worker listener")
        server.start()
        previous_sigterm = None
        if threading.current_thread() is threading.main_thread():
            previous_sigterm = signal.signal(signal.SIGTERM, lambda _signal, _frame: server.stop(5))
        try:
            print(f"READY {bound_port}", flush=True)
            server.wait_for_termination()
        finally:
            if previous_sigterm is not None:
                signal.signal(signal.SIGTERM, previous_sigterm)
            if not server.stop(0).wait(timeout=5):
                raise TimeoutError("process worker failed to stop")


def _load_bound_module(handler_file: Path, digest: bytes) -> ModuleType:
    module_name = handler_file.stem
    if handler_file.suffix != ".py":
        raise ValueError("handler file is not a .py file")
    if module_name in sys.modules:
        raise ValueError("handler module was loaded before verification")
    source = handler_file.read_bytes()
    if sha256(source).digest() != digest:
        raise ValueError("handler file digest differs from process manifest")
    spec = importlib.util.spec_from_file_location(module_name, handler_file)
    if spec is None or spec.loader is None:
        raise ValueError("handler file is not a Python source module")
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    try:
        # Execute the exact bytes just hashed; importlib may otherwise reuse stale .pyc code.
        exec(compile(source, str(handler_file), "exec"), module.__dict__)
    except BaseException:
        if sys.modules.get(module_name) is module:
            del sys.modules[module_name]
        raise
    return module


def _exit_on_stdin_close() -> None:
    # Read the descriptor itself: a thread that waits in sys.stdin would break a normal exit.
    while os.read(sys.stdin.fileno(), 4096):
        pass
    # The host is gone, so no call has a reader. A blocked handler must not hold up the exit.
    os._exit(0)


def main() -> None:
    parser = argparse.ArgumentParser(description="LaminarDB loopback Python process worker")
    parser.add_argument("--manifest", required=True, type=Path)
    parser.add_argument("--handler-file", required=True, type=Path,
                        help="module file with the manifest's handler function and digest")
    parser.add_argument("--bind", default="127.0.0.1:0")
    parser.add_argument("--max-in-flight", type=int, default=2)
    parser.add_argument("--exit-on-stdin-close", action="store_true",
                        help="stop when the host's end of stdin closes, as when the host dies")
    args = parser.parse_args()
    if args.exit_on_stdin_close:
        # Before the handler loads, because an import can take long.
        threading.Thread(target=_exit_on_stdin_close, daemon=True).start()
    manifest = Manifest.from_bytes(args.manifest.read_bytes())
    try:
        module = _load_bound_module(args.handler_file, manifest.implementation_digest)
    except (OSError, ValueError) as exc:
        parser.error(str(exc))
    handler = getattr(module, manifest.handler_function, None)
    if not callable(handler):
        parser.error(f"handler module has no function '{manifest.handler_function}'")
    serve(manifest, handler, args.bind, args.max_in_flight)


if __name__ == "__main__":
    main()
