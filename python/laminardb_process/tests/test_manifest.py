"""The contract of a handler file, and the manifest that is built from it."""

import json
import subprocess
import sys
import tempfile
import unittest
from datetime import timedelta
from pathlib import Path

import pyarrow as pa
from laminardb_process import Changes, Limits, NamedOutput, ProcessFunction
from laminardb_process.function import dead_letter_schema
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

    def test_a_function_with_one_output_and_its_first_state_keeps_the_earlier_manifest_version(self):
        def built(**attributes):
            manifest = build_manifest(type("Changed", (Contract,), attributes), bytes(32))
            Manifest.from_bytes(manifest)
            return json.loads(manifest)

        one_output = built()
        self.assertEqual(one_output["version"], 2)
        self.assertFalse(one_output.keys() & {
            "named_outputs", "late_row_policy", "added_state_columns", "state_ttl_us", "processing_time_timer_names"})
        alerts = built(named_outputs={"alerts": NamedOutput(Contract.output_schema, "ts")})
        self.assertEqual(alerts["version"], 3)
        self.assertEqual(alerts["named_outputs"], [
            {"name": "alerts", "schema": one_output["output_schema"], "event_time_column": "ts"}])
        self.assertEqual(built(late_row_policy="dead_letter")["late_row_policy"], "dead_letter")
        self.assertEqual(built(record_error_policy="dead_letter")["version"], 3)
        added = built(state_schema=Contract.state_schema.append(pa.field("count", pa.int64())),
                      added_state_columns=("count",))
        self.assertEqual((added["version"], added["added_state_columns"]), (3, ["count"]))
        expiring = built(state_ttl=timedelta(minutes=1))
        self.assertEqual((expiring["version"], expiring["state_ttl_us"]), (3, 60_000_000))
        by_clock = built(processing_time_timer_names=("retry",), on_timers=Contract.process_rows)
        self.assertEqual((by_clock["version"], by_clock["processing_time_timer_names"]), (3, ["retry"]))

    def test_dead_letters_have_the_input_columns_and_the_reason(self):
        self.assertEqual(dead_letter_schema(Contract), pa.schema([
            pa.field("key", pa.utf8(), nullable=False),
            pa.field("price", pa.decimal128(38, -2)),
            pa.field("ts", pa.timestamp("us"), nullable=False),
            pa.field("dead_letter_reason", pa.utf8(), nullable=False),
            pa.field("dead_letter_error", pa.utf8()),
            pa.field("dead_letter_timer", pa.utf8()),
        ]))

    def test_the_guide_shows_the_quickstart_handler(self):
        guide = (Path(__file__).parents[1] / "README.md").read_text(encoding="utf-8")
        handler = (EXAMPLES / "process_python/handler.py").read_text(encoding="utf-8")
        self.assertIn(f"```python\n{handler}```", guide)

    def test_a_contract_that_the_engine_would_refuse_is_not_built(self):
        alerts = NamedOutput(Contract.output_schema, "ts")
        nullable_key = pa.schema([pa.field("key", pa.utf8()), Contract.input_schema.field("ts")])
        with_letter_column = Contract.input_schema.append(pa.field("dead_letter_error", pa.utf8()))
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
            ({"added_state_columns": ("größe",)}, "and not all of them"),
            ({"added_state_columns": "größe"}, "must name the last columns"),
            ({"added_state_columns": ("a", "b"), "state_schema": pa.schema([(c, pa.int64()) for c in "cba"])},
             "in their order"),
            ({"timer_names": "flush"}, "sequences of names, all different"),
            ({"timer_names": ("flush",), "processing_time_timer_names": ("flush",)}, "all different"),
            ({"timer_names": ("flush",)}, "no on_timers"),
            ({"processing_time_timer_names": ("retry",)}, "no on_timers"),
            ({"state_ttl": timedelta()}, "state_ttl must be positive"),
            ({"state_ttl": timedelta(microseconds=2**63)}, "fit into 64 bits of microseconds"),
            ({"record_error_policy": "ignore"}, "'fail', 'skip' or 'dead_letter'"),
            ({"late_row_policy": "skip"}, "'drop' or 'dead_letter'"),
            ({"late_row_policy": "dead_letter", "input_schema": with_letter_column}, "dead letters: column names"),
            ({"named_outputs": {f"o{i}": alerts for i in range(17)}}, "more than 16 outputs"),
            ({"named_outputs": {"dead_letter": alerts}}, "or is reserved"),
            ({"named_outputs": {"Alerts": alerts}}, "'Alerts' is not a lowercase SQL identifier"),
            ({"named_outputs": {"alerts": NamedOutput(alerts.schema, "at")}}, "'alerts': there is no column 'at'"),
            ({"named_outputs": {"alerts": NamedOutput(zoned, "ts")}}, "output 'alerts': column 'ts' has type"),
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
