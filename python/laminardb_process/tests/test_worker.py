"""Local validation of manifest and IPC boundaries without a database process."""

from __future__ import annotations

import json
import os
import py_compile
import signal
import subprocess
import sys
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from hashlib import sha256
from pathlib import Path

import grpc
import pyarrow as pa
from laminardb_process import ActivationRows, Changes, TimerChange
from laminardb_process import process_worker_pb2 as wire
from laminardb_process.handler_file import load_handler_module
from laminardb_process.manifest import Manifest
from laminardb_process.worker import _TIMER_SCHEMA, _check, _decode_batch, _encode_batch, _encode_changes, serve


def manifest_bytes() -> bytes:
    def field(name: str, type_name: str, nullable: bool = False) -> dict:
        return {"name": name, "nullable": nullable, "data_type": {"type": type_name}}

    return json.dumps({
        "version": 2,
        "protocol_version": 2,
        "runtime": "remote_python",
        "function_id": "unit_test",
        "pipeline_state_id": "unit_test_pipeline",
        "implementation_digest": "a" * 64,
        "handler_function": "handle",
        "partitioning_abi": 2,
        "record_error_policy": "fail",
        "state_schema": [field("value", "int64", nullable=True)],
        "key_columns": ["key"],
        "event_time_column": "ts",
        "output_event_time_column": "ts",
        "input_schema": [field("key", "utf8"), field("ts", "timestamp_microsecond_utc")],
        "output_schema": [field("key", "utf8"), field("ts", "timestamp_microsecond_utc")],
        "timer_names": ["flush"],
        "limits": {"max_keys": 2, "max_timers": 1, "max_state_bytes": 1024,
                   "max_batch_rows": 2, "max_input_rows": 2, "max_input_bytes": 1024,
                   "max_output_rows": 2, "max_output_bytes": 1024,
                   "max_timer_callbacks_per_step": 2},
    }).encode()


def write_handler(directory: str, source: str, digest: str | None = None) -> tuple[Path, Path]:
    """Write a handler file and a manifest with its digest, or with ``digest``. Return both paths."""
    handler = Path(directory) / "handler.py"
    handler.write_text(source, encoding="utf-8")
    data = json.loads(manifest_bytes())
    data["implementation_digest"] = digest or sha256(handler.read_bytes()).hexdigest()
    manifest = Path(directory) / "manifest.json"
    manifest.write_text(json.dumps(data), encoding="utf-8")
    return handler, manifest


def one_timer_call(manifest: Manifest) -> wire.Call:
    timer = pa.RecordBatch.from_pylist([{"key": "key", "name": "flush", "at": 1}], schema=_TIMER_SCHEMA)
    state = pa.RecordBatch.from_pylist([{"value": None}], schema=manifest.state_schema)
    return wire.Call(
        manifest_sha256=manifest.digest,
        timers_ipc=_encode_batch(timer),
        state_ipc=_encode_batch(state),
    )


@contextmanager
def held_worker():
    """A worker with one call slot, whose handler prints ENTERED and returns after a byte on stdin.

    Yields the process, a function that reads its next output line, and one that calls it.
    """
    with tempfile.TemporaryDirectory() as directory, ThreadPoolExecutor(max_workers=1) as reader:
        handler, manifest_file = write_handler(
            directory,
            "import sys\nfrom laminardb_process import Changes\n"
            "def handle(call):\n"
            "    print('ENTERED', flush=True)\n"
            "    if sys.stdin.buffer.read(1) != b'x':\n"
            "        raise RuntimeError('missing release')\n"
            "    return Changes()\n",
        )
        manifest = Manifest.from_bytes(manifest_file.read_bytes())
        process = subprocess.Popen(
            [sys.executable, "-m", "laminardb_process.worker", "--manifest", str(manifest_file),
             "--handler-file", str(handler), "--max-in-flight", "1"],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, bufsize=0,
        )

        def next_line() -> bytes:
            return reader.submit(process.stdout.readline).result(timeout=5).rstrip()

        try:
            ready = next_line()
            if not ready.startswith(b"READY "):
                raise AssertionError(ready)
            with grpc.insecure_channel(f"127.0.0.1:{int(ready.split()[1])}") as channel:
                grpc.channel_ready_future(channel).result(timeout=5)
                invoke = channel.unary_unary(
                    "/laminar.process.v2.ProcessWorker/Invoke",
                    request_serializer=wire.Call.SerializeToString,
                    response_deserializer=wire.Reply.FromString,
                )
                request = one_timer_call(manifest)

                def call(timeout: float) -> grpc.Future:
                    return invoke.future(request, timeout=timeout)

                yield process, next_line, call
        finally:
            if process.poll() is None:
                process.kill()
                process.wait(timeout=5)
            process.stdin.close()
            process.stdout.close()


class WorkerBoundaryTests(unittest.TestCase):
    @unittest.skipUnless(os.name == "posix", "requires POSIX SIGTERM")
    def test_sigterm_drains_an_active_call_and_rejects_new_calls(self) -> None:
        with held_worker() as (process, next_line, call):
            active = call(timeout=10)
            self.assertEqual(next_line(), b"ENTERED")
            process.send_signal(signal.SIGTERM)
            for _ in range(20):
                try:
                    call(timeout=0.1).result()
                    self.fail("worker admitted a call while draining")
                except grpc.RpcError as error:
                    if error.code() in (grpc.StatusCode.UNAVAILABLE, grpc.StatusCode.CANCELLED):
                        break
                    self.assertEqual(error.code(), grpc.StatusCode.DEADLINE_EXCEEDED)
            else:
                self.fail("worker did not stop admission")
            process.stdin.write(b"x")
            self.assertEqual(active.result().WhichOneof("outcome"), "changes")
            self.assertEqual(process.wait(timeout=5), 0)

    def test_a_call_waits_for_the_handler_of_a_cancelled_call(self) -> None:
        with held_worker() as (process, next_line, call):
            given_up = call(timeout=10)
            self.assertEqual(next_line(), b"ENTERED")
            given_up.cancel()
            second = call(timeout=10)
            process.stdin.write(b"x")
            self.assertEqual(next_line(), b"ENTERED")
            process.stdin.write(b"x")
            self.assertEqual(second.result().WhichOneof("outcome"), "changes")

    def test_worker_exits_when_its_host_closes_stdin(self) -> None:
        self._assert_exits_with_its_host("def handle(_):\n    pass\n", b"READY ")

    def test_worker_exits_with_its_host_while_the_handler_loads(self) -> None:
        self._assert_exits_with_its_host(
            "import time\nprint('LOADING', flush=True)\ntime.sleep(60)\n", b"LOADING")

    def _assert_exits_with_its_host(self, source: str, last_line: bytes) -> None:
        with tempfile.TemporaryDirectory() as directory:
            handler, manifest = write_handler(directory, source)
            with subprocess.Popen(
                [sys.executable, "-m", "laminardb_process.worker", "--manifest", str(manifest),
                 "--handler-file", str(handler), "--exit-on-stdin-close"],
                stdin=subprocess.PIPE, stdout=subprocess.PIPE,
            ) as process:
                try:
                    self.assertTrue(process.stdout.readline().startswith(last_line))
                    self.assertIsNone(process.poll())
                    process.stdin.close()
                    self.assertEqual(process.wait(timeout=5), 0)
                finally:
                    process.kill()

    def test_worker_rejects_a_handler_that_its_manifest_does_not_bind(self) -> None:
        for source, digest, reason in (
            ("def handle(_):\n    pass\n", "a" * 64, "handler file digest differs"),
            ("def other(_):\n    pass\n", None, "handler file defines no 'handle' that can be called"),
        ):
            with self.subTest(reason=reason), tempfile.TemporaryDirectory() as directory:
                handler, manifest = write_handler(directory, source, digest)
                result = subprocess.run(
                    [sys.executable, "-m", "laminardb_process.worker", "--manifest", str(manifest),
                     "--handler-file", str(handler)],
                    capture_output=True, text=True, timeout=5, check=False,
                )
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(reason, result.stderr)

    def test_bound_handler_executes_verified_source_even_with_stale_bytecode(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            handler = Path(directory) / "bound_handler_fixture.py"
            handler.write_bytes(b"VALUE = 1\n")
            timestamp = handler.stat()
            py_compile.compile(str(handler), doraise=True)
            source = b"VALUE = 2\n"
            handler.write_bytes(source)
            os.utime(handler, ns=(timestamp.st_atime_ns, timestamp.st_mtime_ns))
            try:
                module = load_handler_module(handler, source)
                self.assertEqual(module.VALUE, 2)
            finally:
                sys.modules.pop(handler.stem, None)

    def test_manifest_digest_ignores_one_line_ending(self) -> None:
        raw = manifest_bytes()
        manifest = Manifest.from_bytes(raw)
        self.assertEqual(manifest.digest, sha256(raw).digest())
        self.assertEqual(Manifest.from_bytes(raw + b"\n").digest, manifest.digest)
        self.assertEqual(Manifest.from_bytes(raw + b"\r\n").digest, manifest.digest)

    def test_manifest_of_another_runtime_or_protocol_is_refused(self) -> None:
        for change in ({"runtime": "trusted_native_rust"}, {"protocol_version": 1}):
            with self.subTest(change=change), self.assertRaisesRegex(ValueError, "protocol version 2"):
                Manifest.from_bytes(json.dumps(json.loads(manifest_bytes()) | change).encode())

    def test_changes_name_the_activations_of_their_rows(self) -> None:
        state = pa.record_batch({"value": pa.array([1, None], pa.int64())})
        for activations in ([0, 2], pa.array([0, 2], pa.uint32())):
            changes = Changes(state=ActivationRows(state, activations),
                              timers=[TimerChange(0, "flush", 5), TimerChange(2, "flush", None)])
            encoded = _encode_changes(changes)
            self.assertFalse(encoded.HasField("output"))
            self.assertEqual(list(encoded.state.activations.positions), [0, 2])
            self.assertEqual([timer.HasField("at_us") for timer in encoded.timers], [True, False])
        one_each = _encode_changes(Changes(output=ActivationRows(state), state=ActivationRows(state[:0], [])))
        self.assertFalse(one_each.output.HasField("activations"))
        self.assertTrue(one_each.state.HasField("activations"))

    def test_a_timer_beyond_64_bits_is_refused(self) -> None:
        with self.assertRaises(ValueError):
            _encode_changes(Changes(timers=[TimerChange(0, "flush", 2**63)]))

    def test_worker_binds_only_on_its_own_machine(self) -> None:
        manifest = Manifest.from_bytes(manifest_bytes())
        for bind in ("0.0.0.0:0", "127.0.0.1", "127.0.0.1:65536", "unix:worker.sock"):
            with self.subTest(bind=bind), self.assertRaises(ValueError):
                serve(manifest, lambda _: Changes(), bind)

    @unittest.skipUnless(os.name == "posix", "requires Unix sockets")
    def test_a_socket_admits_only_its_owner_and_group_and_replaces_a_stale_one(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            handler, manifest = write_handler(directory, "def handle(_):\n    pass\n")
            path = Path(directory) / "worker.sock"
            command = [sys.executable, "-m", "laminardb_process.worker", "--manifest", str(manifest),
                       "--handler-file", str(handler), "--bind", f"unix:{path}"]
            for _ in range(2):
                with subprocess.Popen(command, stdout=subprocess.PIPE) as process:
                    try:
                        self.assertTrue(process.stdout.readline().startswith(b"READY"))
                        self.assertEqual(path.stat().st_mode & 0o777, 0o660)
                        self.assertEqual(subprocess.run([*command, "--check"], check=False).returncode, 0)
                        with self.assertRaises(grpc.RpcError) as refused:
                            _check(Manifest.from_bytes(manifest_bytes()), f"unix:{path}")
                        self.assertEqual(refused.exception.code(), grpc.StatusCode.FAILED_PRECONDITION)
                    finally:
                        process.kill()
                self.assertTrue(path.exists())
                self.assertEqual(subprocess.run([*command, "--check"], check=False).returncode, 1)

    def test_manifest_of_another_version_is_refused_by_version(self) -> None:
        data = json.loads(manifest_bytes())
        data.update(version=1, determinism="undeclared")
        with self.assertRaisesRegex(ValueError, "version 1 is not supported"):
            Manifest.from_bytes(json.dumps(data).encode())

    def test_ipc_accepts_one_exact_batch_and_rejects_truncation(self) -> None:
        schema = Manifest.from_bytes(manifest_bytes()).input_schema
        batch = pa.record_batch([
            pa.array(["k"], type=pa.utf8()),
            pa.array([123], type=pa.timestamp("us")),
        ], schema=schema)
        raw = _encode_batch(batch)
        self.assertEqual(_decode_batch(raw, schema).num_rows, 1)
        with self.assertRaises((OSError, ValueError)):
            _decode_batch(raw[:len(raw) // 2], schema)


if __name__ == "__main__":
    unittest.main()
