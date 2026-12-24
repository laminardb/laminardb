"""Local validation of manifest and IPC boundaries without a database process."""

from __future__ import annotations

import json
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from hashlib import sha256
import os
import py_compile
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

import grpc
import pyarrow as pa

from laminardb_process import Activation, ActivationResult, Manifest, TimerSet, ValueState
from laminardb_process import process_worker_pb2 as wire
from laminardb_process.worker import (
    ProtocolError, _decode_batch, _encode_batch, _encode_results, _load_bound_module, serve)


def manifest_bytes() -> bytes:
    def field(name: str, type_name: str) -> dict:
        return {"name": name, "nullable": False, "data_type": {"type": type_name}}

    return json.dumps({
        "version": 2,
        "protocol_version": 1,
        "runtime": "remote_python",
        "function_id": "unit_test",
        "pipeline_state_id": "unit_test_pipeline",
        "implementation_digest": "a" * 64,
        "partitioning_abi": 2,
        "record_error_policy": "fail",
        "value_state_name": "value",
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


@contextmanager
def held_worker():
    """A worker with one call slot, whose handler prints ENTERED and returns after a byte on stdin.

    Yields the process, a function that reads its next output line, and one that calls it.
    """
    with tempfile.TemporaryDirectory() as directory, ThreadPoolExecutor(max_workers=1) as reader:
        handler = Path(directory) / "handler.py"
        handler.write_text(
            "import sys\nfrom laminardb_process import ActivationResult\n"
            "def handle(activations):\n"
            "    print('ENTERED', flush=True)\n"
            "    if sys.stdin.buffer.read(1) != b'x':\n"
            "        raise RuntimeError('missing release')\n"
            "    return tuple(ActivationResult(a.id) for a in activations)\n",
            encoding="utf-8",
        )
        data = json.loads(manifest_bytes())
        data["implementation_digest"] = sha256(handler.read_bytes()).hexdigest()
        manifest_file = Path(directory) / "manifest.json"
        manifest_file.write_text(json.dumps(data), encoding="utf-8")
        manifest = Manifest.from_bytes(manifest_file.read_bytes())
        process = subprocess.Popen(
            [sys.executable, "-m", "laminardb_process.worker", "--manifest", str(manifest_file),
             "--handler", "handler:handle", "--handler-file", str(handler), "--max-in-flight", "1"],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, bufsize=0,
        )

        def next_line() -> bytes:
            return reader.submit(process.stdout.readline).result(timeout=5)

        try:
            ready = next_line()
            if not ready.startswith(b"READY "):
                raise AssertionError(ready)
            with grpc.insecure_channel(f"127.0.0.1:{int(ready.split()[1])}") as channel:
                grpc.channel_ready_future(channel).result(timeout=5)
                exchange = channel.stream_stream(
                    "/laminar.process.v1.ProcessWorker/Exchange",
                    request_serializer=wire.HostFrame.SerializeToString,
                    response_deserializer=wire.WorkerFrame.FromString,
                )

                def call(timeout: float) -> grpc.Call:
                    return exchange(iter([
                        wire.HostFrame(open=wire.Open(
                            protocol_version=1, descriptor_sha256=manifest.digest, operator_id="test",
                            vnode_count=1, batch_id=b"a" * 16, attempt_id=b"b" * 16,
                            deadline_unix_ms=time.time_ns() // 1_000_000 + 10_000,
                        )),
                        wire.HostFrame(activation=wire.Activation(
                            id=1, canonical_key=b"key", key_text="key", event_time_us=1,
                            timer_name="flush", absent=True,
                        )),
                        wire.HostFrame(end=wire.End(count=1)),
                    ]), timeout=timeout)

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
            self.assertEqual(next_line(), b"ENTERED\n")
            process.send_signal(signal.SIGTERM)
            for _ in range(20):
                try:
                    list(call(timeout=0.1))
                    self.fail("worker admitted a call while draining")
                except grpc.RpcError as error:
                    if error.code() in (grpc.StatusCode.UNAVAILABLE, grpc.StatusCode.CANCELLED):
                        break
                    self.assertEqual(error.code(), grpc.StatusCode.DEADLINE_EXCEEDED)
            else:
                self.fail("worker did not stop admission")
            process.stdin.write(b"x")
            self._assert_complete(active)
            self.assertEqual(process.wait(timeout=5), 0)

    def test_a_call_waits_for_the_handler_of_a_cancelled_call(self) -> None:
        with held_worker() as (process, next_line, call):
            given_up = call(timeout=10)
            self.assertEqual(next_line(), b"ENTERED\n")
            given_up.cancel()
            second = call(timeout=10)
            process.stdin.write(b"x")
            self.assertEqual(next_line(), b"ENTERED\n")
            process.stdin.write(b"x")
            self._assert_complete(second)

    def _assert_complete(self, call: grpc.Call) -> None:
        response = list(call)
        self.assertEqual([frame.WhichOneof("kind") for frame in response], ["ack", "result", "complete"])
        self.assertEqual(response[-1].complete.result_count, 1)

    def test_worker_exits_when_its_host_closes_stdin(self) -> None:
        self._assert_exits_with_its_host("def handle(_):\n    return ()\n", b"READY ")

    def test_worker_exits_with_its_host_while_the_handler_loads(self) -> None:
        self._assert_exits_with_its_host(
            "import time\nprint('LOADING', flush=True)\ntime.sleep(60)\n", b"LOADING")

    def _assert_exits_with_its_host(self, source: str, last_line: bytes) -> None:
        with tempfile.TemporaryDirectory() as directory:
            handler = Path(directory) / "handler.py"
            handler.write_text(source, encoding="utf-8")
            data = json.loads(manifest_bytes())
            data["implementation_digest"] = sha256(handler.read_bytes()).hexdigest()
            manifest = Path(directory) / "manifest.json"
            manifest.write_text(json.dumps(data), encoding="utf-8")
            with subprocess.Popen(
                [sys.executable, "-m", "laminardb_process.worker", "--manifest", str(manifest),
                 "--handler", "handler:handle", "--handler-file", str(handler), "--exit-on-stdin-close"],
                stdin=subprocess.PIPE, stdout=subprocess.PIPE,
            ) as process:
                try:
                    self.assertTrue(process.stdout.readline().startswith(last_line))
                    self.assertIsNone(process.poll())
                    process.stdin.close()
                    self.assertEqual(process.wait(timeout=5), 0)
                finally:
                    process.kill()

    def test_worker_rejects_handler_from_another_file(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            manifest = Path(directory) / "manifest.json"
            manifest.write_bytes(manifest_bytes())
            result = subprocess.run(
                [sys.executable, "-m", "laminardb_process.worker", "--manifest", str(manifest),
                 "--handler", "laminardb_process.worker:main", "--handler-file", __file__],
                capture_output=True, text=True, timeout=5, check=False,
            )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("handler module differs", result.stderr)

    def test_worker_rejects_changed_handler_source(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            manifest = Path(directory) / "manifest.json"
            manifest.write_bytes(manifest_bytes())
            handler = Path(directory) / "handler.py"
            handler.write_text("def handle(_):\n    return ()\n", encoding="utf-8")
            result = subprocess.run(
                [sys.executable, "-m", "laminardb_process.worker", "--manifest", str(manifest),
                 "--handler", "handler:handle", "--handler-file", str(handler)],
                capture_output=True, text=True, timeout=5, check=False,
            )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("handler file digest differs", result.stderr)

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
                module = _load_bound_module(handler.stem, handler, sha256(source).digest())
                self.assertEqual(module.VALUE, 2)
            finally:
                sys.modules.pop(handler.stem, None)

    def test_manifest_rejects_wrong_runtime_and_duplicate_timer(self) -> None:
        raw = manifest_bytes()
        manifest = Manifest.from_bytes(raw)
        self.assertEqual(len(manifest.digest), 32)
        self.assertEqual(Manifest.from_bytes(raw + b"\n").digest, manifest.digest)
        self.assertEqual(Manifest.from_bytes(raw + b"\r\n").digest, manifest.digest)
        invalid = json.loads(raw)
        invalid["runtime"] = "trusted_native_rust"
        with self.assertRaises(ValueError):
            Manifest.from_bytes(json.dumps(invalid).encode())
        invalid["runtime"] = "remote_python"
        invalid["timer_names"] = ["flush", "flush"]
        with self.assertRaises(ValueError):
            Manifest.from_bytes(json.dumps(invalid).encode())
        invalid = json.loads(raw)
        invalid["unexpected"] = True
        with self.assertRaises(ValueError):
            Manifest.from_bytes(json.dumps(invalid).encode())

    def test_only_a_timer_callback_must_set_a_later_timer(self) -> None:
        manifest = Manifest.from_bytes(manifest_bytes())
        request = wire.Open(attempt_id=b"b" * 16)

        def encode(timer_name: str | None, at_us: int) -> list[wire.WorkerFrame]:
            activation = Activation(id=1, key=b"k", key_text="k", event_time_us=100, input=None,
                                    timer_name=timer_name, state=ValueState(False, None))
            result = ActivationResult(1, timers=(TimerSet("flush", at_us),))
            return _encode_results(request, (activation,), (result,), manifest)

        for timer_name, at_us in ((None, 50), ("flush", 101)):
            with self.subTest(timer_name=timer_name, at_us=at_us):
                self.assertEqual(encode(timer_name, at_us)[1].result.timers[0].set.at_us, at_us)
        with self.assertRaises(ProtocolError) as caught:
            encode("flush", 100)
        self.assertEqual(caught.exception.code, grpc.StatusCode.INVALID_ARGUMENT)

    def test_a_record_error_is_sent_with_its_result(self) -> None:
        manifest = Manifest.from_bytes(manifest_bytes())
        activation = Activation(id=1, key=b"k", key_text="k", event_time_us=100, input=None,
                                timer_name="flush", state=ValueState(False, None))
        for result, error in ((ActivationResult.failed(1, "bad amount"), "bad amount"),
                              (ActivationResult.failed(1, ""), ""), (ActivationResult(1), None)):
            with self.subTest(error=error):
                sent = _encode_results(wire.Open(attempt_id=b"b" * 16), (activation,), (result,), manifest)[1].result
                self.assertEqual(sent.error if sent.HasField("error") else None, error)
                self.assertTrue(sent.unchanged)

    def test_plaintext_worker_rejects_nonloopback_bind(self) -> None:
        manifest = Manifest.from_bytes(manifest_bytes())
        with self.assertRaises(ValueError):
            serve(manifest, lambda _: (), "0.0.0.0:0")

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
        raw = _encode_batch(batch, schema)
        self.assertEqual(_decode_batch(raw, schema).num_rows, 1)
        with self.assertRaises(ProtocolError) as caught:
            _decode_batch(raw[:len(raw) // 2], schema)
        self.assertEqual(caught.exception.code, grpc.StatusCode.INVALID_ARGUMENT)


if __name__ == "__main__":
    unittest.main()
