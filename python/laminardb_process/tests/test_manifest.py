"""The contract of a handler file, and the manifest that is built from it."""

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

import pyarrow as pa
from laminardb_process import Changes, Limits, ProcessFunction
from laminardb_process.manifest import Manifest, build_manifest

EXAMPLES = Path(__file__).parents[3] / "examples"
COMMAND = [sys.executable, "-m", "laminardb_process"]


class Contract(ProcessFunction):
    function_id = "unit_test"
    pipeline_state_id = "unit_test_pipeline"
    input_schema = pa.schema([
        pa.field("key", pa.utf8(), nullable=False),
        pa.field("price", pa.decimal128(38, -2)),
        pa.field("ts", pa.timestamp("us"), nullable=False),
    ])
    output_schema = pa.schema([pa.field("ts", pa.timestamp("us"), nullable=False)])
    state_schema = pa.schema([pa.field("größe", pa.float64())])
    key_columns = ("key",)
    event_time_column = "ts"
    output_event_time_column = "ts"

    def process_rows(self, call):
        return Changes()


class ManifestTests(unittest.TestCase):
    def test_the_worker_reads_back_what_was_built(self):
        manifest = Manifest.from_bytes(build_manifest(Contract, b"\x01" * 32))
        self.assertEqual(manifest.implementation_digest, b"\x01" * 32)
        self.assertEqual(manifest.handler_function, "Contract")
        self.assertEqual(manifest.input_schema, Contract.input_schema)
        self.assertEqual(manifest.output_schema, Contract.output_schema)
        self.assertEqual(manifest.state_schema, Contract.state_schema)

    def test_the_guide_shows_the_quickstart_handler(self):
        guide = (Path(__file__).parents[1] / "README.md").read_text(encoding="utf-8")
        handler = (EXAMPLES / "process_python/handler.py").read_text(encoding="utf-8")
        self.assertIn(f"```python\n{handler}```", guide)

    def test_a_contract_that_the_engine_would_refuse_is_not_built(self):
        nullable_key = pa.schema([pa.field("key", pa.utf8()), Contract.input_schema.field("ts")])
        zoned = pa.schema([pa.field("ts", pa.timestamp("us", tz="UTC"), nullable=False)])
        for change, reason in (
            ({"function_id": ""}, "must not be empty"),
            ({"key_columns": "key"}, "sequence of one column"),
            ({"key_columns": ("account",)}, "no column 'account'"),
            ({"input_schema": nullable_key}, "'key' must be string and not nullable"),
            ({"output_schema": zoned}, r"'ts' has type timestamp\[us, tz=UTC\]"),
            ({"output_schema": Contract.output_schema.append(pa.field("day", pa.date32()))}, "'day' has type date32"),
            ({"output_schema": Contract.output_schema.append(pa.field("ts", pa.int64()))}, "must be different"),
            ({"input_schema": Contract.input_schema.with_metadata({"owner": "test"})}, "must not have metadata"),
            ({"output_schema": Contract.output_schema.append(pa.field("_OP", pa.utf8()))}, "_OP is reserved"),
            ({"state_schema": pa.schema([(f"c{i}", pa.int64()) for i in range(257)])}, "more than 256 columns"),
            ({"state_schema": pa.schema([])}, "at least one column"),
            ({"state_schema": pa.schema([pa.field("total", pa.int64(), nullable=False)])}, "all of them nullable"),
            ({"timer_names": "flush"}, "sequence of different names"),
            ({"timer_names": ("flush",)}, "no on_timers"),
            ({"record_error_policy": "ignore"}, "'fail' or 'skip'"),
            ({"limits": Limits(max_keys=0)}, "limits must be positive: max_keys"),
            ({"limits": Limits(max_timers=-1)}, "max_timers must not be negative"),
            ({"limits": Limits(max_batch_rows=2**32)}, "max_batch_rows must be less than"),
            ({"state_schema": pa.schema([("c" * 64 * 1024, pa.int64())])}, "the engine takes at most 65536"),
        ):
            with self.subTest(change=change), self.assertRaisesRegex(ValueError, reason):
                build_manifest(type("Changed", (Contract,), change), bytes(32))

    def test_a_missing_attribute_is_named(self):
        incomplete = type("Incomplete", (ProcessFunction,), {"process_rows": Contract.process_rows, "function_id": "x"})
        with self.assertRaisesRegex(ValueError, "Incomplete does not set pipeline_state_id, input_schema"):
            build_manifest(incomplete, bytes(32))


class BuildCommandTests(unittest.TestCase):
    def build(self, directory, source):
        handler = Path(directory) / "handler.py"
        handler.write_text(source, encoding="utf-8")
        return subprocess.run([*COMMAND, "build", str(handler)], capture_output=True, text=True, check=False)

    def test_the_manifests_of_the_examples_are_current(self):
        with tempfile.TemporaryDirectory() as directory:
            for example in ("process_python", "process_account"):
                built = Path(directory) / f"{example}.json"
                subprocess.run(
                    [*COMMAND, "build", str(EXAMPLES / example / "handler.py"), "--output", str(built)], check=True)
                self.assertEqual(built.read_bytes(), (EXAMPLES / example / "handler.manifest.json").read_bytes())

    def test_a_handler_imports_the_modules_beside_it(self):
        with tempfile.TemporaryDirectory() as directory:
            source = (EXAMPLES / "process_python" / "handler.py").read_text(encoding="utf-8")
            Path(directory, "rules.py").write_text("FLUSH_AFTER_US = 7\n", encoding="utf-8")
            result = self.build(directory, source.replace("FLUSH_AFTER_US = 100", "from rules import FLUSH_AFTER_US"))
            self.assertEqual(result.returncode, 0, result.stderr)
            manifest = json.loads(Path(directory, "handler.manifest.json").read_bytes())
            self.assertEqual(manifest["handler_function"], "RunningTotal")

    def test_a_handler_file_defines_one_function(self):
        with tempfile.TemporaryDirectory() as directory:
            result = self.build(directory, "from laminardb_process import ProcessFunction\n")
            self.assertEqual(result.returncode, 2)
            self.assertIn("must define one ProcessFunction, and this one defines none", result.stderr)
            self.assertFalse(Path(directory, "handler.manifest.json").exists())


if __name__ == "__main__":
    unittest.main()
