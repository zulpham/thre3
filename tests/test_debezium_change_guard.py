#!/usr/bin/env python3
"""Eval cases for debezium_change_guard.py. Run: python3 -m unittest discover tests"""

import copy
import importlib.util
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SCRIPT = ROOT / "scripts" / "debezium_change_guard.py"
spec = importlib.util.spec_from_file_location("guard", SCRIPT)
guard = importlib.util.module_from_spec(spec)
spec.loader.exec_module(guard)

BASE = {
    "migration": {"type": "add_column", "table": "public.orders",
                  "column": "discount_code", "nullable": True},
    "connector": {"database": "postgres",
                  "captured_tables": ["public.orders"],
                  "column_exclude_list": [], "errors_tolerance": "none",
                  "schema_history": None},
    "registry": {"compatibility": "BACKWARD", "converter": "avro"},
    "consumers": [{"name": "warehouse", "reads_columns": ["id", "total_amount"]}],
}


def run(doc):
    validated = guard.validate(copy.deepcopy(doc))
    findings, suppressed = guard.apply_suppressions(
        guard.audit(validated), validated["suppressions"])
    return findings, suppressed


def rules(findings):
    return {f["rule"]: f for f in findings}


def blocking(findings):
    return [f for f in findings
            if guard.SEVERITY_RANK[f["severity"]] >= guard.SEVERITY_RANK["high"]]


class GuardCases(unittest.TestCase):
    def test_safe_nullable_add_passes(self):
        findings, _ = run(BASE)
        self.assertEqual(blocking(findings), [])

    def test_silent_null_rename_is_critical(self):
        doc = copy.deepcopy(BASE)
        doc["migration"] = {"type": "rename_column", "table": "public.orders",
                            "column": "total_amount",
                            "new_column": "order_total", "nullable": True}
        findings, _ = run(doc)
        f = rules(findings)["DBZ-MIG-001"]
        self.assertEqual((f["severity"], f["outcome"]),
                         ("critical", "silent-null"))

    def test_not_null_rename_is_loud_fail(self):
        doc = copy.deepcopy(BASE)
        doc["migration"] = {"type": "rename_column", "table": "public.orders",
                            "column": "total_amount",
                            "new_column": "order_total", "nullable": False}
        f = rules(run(doc)[0])["DBZ-MIG-002"]
        self.assertEqual(f["outcome"], "loud-fail")
        self.assertEqual(f["severity"], "high")

    def test_rename_without_consumer_inventory_blocks(self):
        doc = copy.deepcopy(BASE)
        doc["migration"] = {"type": "rename_column", "table": "public.orders",
                            "column": "total_amount",
                            "new_column": "order_total", "nullable": True}
        doc["consumers"] = []
        self.assertIn("DBZ-MIG-009", rules(run(doc)[0]))
        self.assertTrue(blocking(run(doc)[0]))

    def test_drop_read_column_blocks(self):
        doc = copy.deepcopy(BASE)
        doc["migration"] = {"type": "drop_column", "table": "public.orders",
                            "column": "total_amount"}
        f = rules(run(doc)[0])["DBZ-MIG-003"]
        self.assertEqual(f["severity"], "high")

    def test_add_not_null_without_default_blocks(self):
        doc = copy.deepcopy(BASE)
        doc["migration"]["nullable"] = False
        f = rules(run(doc)[0])["DBZ-MIG-005"]
        self.assertEqual(f["severity"], "high")

    def test_retype_narrowing_blocks_widening_passes(self):
        doc = copy.deepcopy(BASE)
        doc["migration"] = {"type": "retype_column", "table": "public.orders",
                            "column": "total_amount",
                            "old_type": "bigint", "new_type": "int"}
        self.assertEqual(rules(run(doc)[0])["DBZ-MIG-004"]["severity"], "high")
        doc["migration"]["old_type"], doc["migration"]["new_type"] = "int", "bigint"
        self.assertEqual(blocking(run(doc)[0]), [])

    def test_varchar_shrink_blocks(self):
        doc = copy.deepcopy(BASE)
        doc["migration"] = {"type": "retype_column", "table": "public.orders",
                            "column": "total_amount",
                            "old_type": "varchar(255)", "new_type": "varchar(50)"}
        self.assertEqual(rules(run(doc)[0])["DBZ-MIG-004"]["severity"], "high")

    def test_primary_key_change_blocks(self):
        doc = copy.deepcopy(BASE)
        doc["migration"] = {"type": "change_primary_key",
                            "table": "public.orders"}
        self.assertIn("DBZ-MIG-006", rules(run(doc)[0]))

    def test_history_topic_compaction_is_critical(self):
        doc = copy.deepcopy(BASE)
        doc["connector"].update(
            database="mysql",
            schema_history={"cleanup_policy": "compact,delete",
                            "retention_ms": -1, "partitions": 1})
        f = rules(run(doc)[0])["DBZ-HIST-001"]
        self.assertEqual((f["severity"], f["outcome"]),
                         ("critical", "cannot-restart"))

    def test_history_topic_missing_for_mysql_blocks(self):
        doc = copy.deepcopy(BASE)
        doc["connector"]["database"] = "mysql"
        self.assertIn("DBZ-HIST-004", rules(run(doc)[0]))

    def test_postgres_needs_no_history_topic(self):
        self.assertNotIn("DBZ-HIST-004", rules(run(BASE)[0]))

    def test_errors_tolerance_all_blocks(self):
        doc = copy.deepcopy(BASE)
        doc["connector"]["errors_tolerance"] = "all"
        self.assertIn("DBZ-CFG-001", rules(run(doc)[0]))

    def test_compatibility_none_with_breaking_change_blocks(self):
        doc = copy.deepcopy(BASE)
        doc["migration"] = {"type": "drop_column", "table": "public.orders",
                            "column": "total_amount"}
        doc["registry"]["compatibility"] = "NONE"
        self.assertIn("DBZ-MIG-007", rules(run(doc)[0]))

    def test_unknown_compatibility_blocks(self):
        doc = copy.deepcopy(BASE)
        doc["registry"]["compatibility"] = "unknown"
        self.assertIn("DBZ-MIG-010", rules(run(doc)[0]))

    def test_schemaless_json_rename_blocks(self):
        doc = copy.deepcopy(BASE)
        doc["migration"] = {"type": "rename_column", "table": "public.orders",
                            "column": "total_amount",
                            "new_column": "order_total", "nullable": True}
        doc["registry"] = {"compatibility": "unknown", "converter": "json"}
        found = rules(run(doc)[0])
        self.assertIn("DBZ-MIG-008", found)
        self.assertNotIn("DBZ-MIG-010", found)

    def test_uncaptured_table_is_info_only(self):
        doc = copy.deepcopy(BASE)
        doc["migration"]["table"] = "public.audit_log"
        findings, _ = run(doc)
        self.assertEqual(blocking(findings), [])
        self.assertIn("DBZ-INFO-001", rules(findings))

    def test_empty_capture_scope_fails_closed(self):
        doc = copy.deepcopy(BASE)
        doc["connector"]["captured_tables"] = []
        self.assertTrue(blocking(run(doc)[0]))

    def test_excluded_column_is_info_only(self):
        doc = copy.deepcopy(BASE)
        doc["migration"] = {"type": "drop_column", "table": "public.orders",
                            "column": "internal_note"}
        doc["connector"]["column_exclude_list"] = ["public.orders.internal_note"]
        findings, _ = run(doc)
        self.assertEqual(blocking(findings), [])
        self.assertIn("DBZ-INFO-002", rules(findings))

    def test_suppression_needs_justification_and_skips_critical(self):
        doc = copy.deepcopy(BASE)
        doc["connector"]["errors_tolerance"] = "all"
        doc["suppressions"] = [{
            "rule": "DBZ-CFG-001",
            "justification": "DLQ alerting verified in runbook RB-114"}]
        findings, suppressed = run(doc)
        self.assertEqual(blocking(findings), [])
        self.assertEqual(len(suppressed), 1)

        doc = copy.deepcopy(BASE)
        doc["migration"] = {"type": "rename_column", "table": "public.orders",
                            "column": "total_amount",
                            "new_column": "order_total", "nullable": True}
        doc["suppressions"] = [{
            "rule": "DBZ-MIG-001",
            "justification": "we accept the risk for this release"}]
        findings, suppressed = run(doc)
        self.assertTrue(blocking(findings))
        self.assertEqual(suppressed, [])

        doc["suppressions"] = [{"rule": "DBZ-MIG-001", "justification": "ok"}]
        with self.assertRaises(guard.InputError):
            guard.validate(doc)

    def test_malformed_inputs_fail_closed(self):
        for bad in ({}, {"migration": {}}, [], None,
                    {**BASE, "migration": {"type": "truncate_table",
                                           "table": "public.orders"}},
                    {**BASE, "consumers": "warehouse"}):
            with self.assertRaises(guard.InputError):
                guard.validate(copy.deepcopy(bad))

    def test_cli_exit_codes_and_nan_rejection(self):
        with tempfile.TemporaryDirectory() as tmp:
            good = Path(tmp) / "good.json"
            good.write_text(json.dumps(BASE))
            proc = subprocess.run([sys.executable, str(SCRIPT), str(good)],
                                  capture_output=True, text=True)
            self.assertEqual(proc.returncode, 0, proc.stderr)

            bad = Path(tmp) / "bad.json"
            bad.write_text('{"migration": {"type": "add_column", '
                           '"table": "t", "column": "c", "nullable": NaN}}')
            proc = subprocess.run([sys.executable, str(SCRIPT), str(bad)],
                                  capture_output=True, text=True)
            self.assertEqual(proc.returncode, 2)

            empty = Path(tmp) / "empty.json"
            empty.write_text("{}")
            proc = subprocess.run([sys.executable, str(SCRIPT), str(empty)],
                                  capture_output=True, text=True)
            self.assertEqual(proc.returncode, 2)

    def test_same_name_rename_is_input_error(self):
        doc = copy.deepcopy(BASE)
        doc["migration"] = {"type": "rename_column", "table": "public.orders",
                            "column": "total_amount",
                            "new_column": "TOTAL_AMOUNT", "nullable": True}
        with self.assertRaises(guard.InputError):
            guard.validate(doc)

    def test_connector_secret_fields_are_never_echoed(self):
        doc = copy.deepcopy(BASE)
        doc["connector"]["database.password"] = "hunter2-secret-value"
        doc["migration"] = {"type": "rename_column", "table": "public.orders",
                            "column": "total_amount",
                            "new_column": "order_total", "nullable": True}
        findings, _ = run(doc)
        self.assertNotIn("hunter2", json.dumps(findings))

    def test_missing_nullable_is_input_error_not_a_guess(self):
        for mtype, extra in (("add_column", {}),
                             ("rename_column", {"new_column": "order_total"})):
            doc = copy.deepcopy(BASE)
            doc["migration"] = {"type": mtype, "table": "public.orders",
                                "column": "total_amount", **extra}
            with self.assertRaises(guard.InputError):
                guard.validate(doc)

    def test_missing_errors_tolerance_is_input_error(self):
        doc = copy.deepcopy(BASE)
        del doc["connector"]["errors_tolerance"]
        with self.assertRaises(guard.InputError):
            guard.validate(doc)

    def test_unknown_errors_tolerance_blocks(self):
        doc = copy.deepcopy(BASE)
        doc["connector"]["errors_tolerance"] = "unknown"
        findings, _ = run(doc)
        self.assertIn("DBZ-CFG-002", rules(findings))
        self.assertTrue(blocking(findings))

    def test_unknown_converter_blocks_breaking_change(self):
        doc = copy.deepcopy(BASE)
        doc["migration"] = {"type": "drop_column", "table": "public.orders",
                            "column": "total_amount"}
        doc["registry"]["converter"] = "unknown"
        self.assertIn("DBZ-MIG-010", rules(run(doc)[0]))
        # ...but a safe nullable add does not need the converter verdict
        doc = copy.deepcopy(BASE)
        doc["registry"]["converter"] = "unknown"
        self.assertEqual(blocking(run(doc)[0]), [])

    def _rename(self, doc):
        doc["migration"] = {"type": "rename_column", "table": "public.orders",
                            "column": "total_amount",
                            "new_column": "order_total", "nullable": True}
        return doc

    def test_include_list_regex_still_captures(self):
        for entry in (r"public\..*", r"public\.(orders|customers)", "*"):
            doc = self._rename(copy.deepcopy(BASE))
            doc["connector"]["captured_tables"] = [entry]
            findings, _ = run(doc)
            self.assertEqual(rules(findings)["DBZ-MIG-001"]["severity"],
                             "critical", entry)

    def test_uncompilable_include_regex_blocks_unknown(self):
        doc = self._rename(copy.deepcopy(BASE))
        doc["connector"]["captured_tables"] = ["public.("]
        findings, _ = run(doc)
        self.assertIn("DBZ-CFG-003", rules(findings))
        self.assertTrue(blocking(findings))

    def test_exclude_list_other_table_does_not_exclude(self):
        doc = self._rename(copy.deepcopy(BASE))
        doc["connector"]["column_exclude_list"] = \
            ["public.customers.total_amount"]
        findings, _ = run(doc)
        self.assertEqual(rules(findings)["DBZ-MIG-001"]["severity"],
                         "critical")

    def test_history_subfields_required_and_strict(self):
        for history in ({"cleanup_policy": "delete"},
                        {"cleanup_polciy": "compact", "retention_ms": -1,
                         "partitions": 1},
                        {"cleanup_policy": "delete", "retention_ms": 0,
                         "partitions": 1},
                        {"cleanup_policy": "delete", "retention_ms": -2,
                         "partitions": 1}):
            doc = copy.deepcopy(BASE)
            doc["connector"].update(database="mysql", schema_history=history)
            with self.assertRaises(guard.InputError):
                guard.validate(doc)

    def test_retype_length_scale_and_precision_narrowing(self):
        cases = [("varchar", "varchar(50)"), ("numeric(10,2)", "numeric(10,0)"),
                 ("bigint", "double"), ("int", "float")]
        for old, new in cases:
            doc = copy.deepcopy(BASE)
            doc["migration"] = {"type": "retype_column",
                                "table": "public.orders",
                                "column": "total_amount",
                                "old_type": old, "new_type": new}
            self.assertEqual(rules(run(doc)[0])["DBZ-MIG-004"]["severity"],
                             "high", f"{old}->{new}")
        doc = copy.deepcopy(BASE)
        doc["migration"] = {"type": "retype_column", "table": "public.orders",
                            "column": "total_amount",
                            "old_type": "varchar(50)", "new_type": "varchar"}
        self.assertEqual(blocking(run(doc)[0]), [])

    def test_unknown_class_findings_cannot_be_suppressed(self):
        doc = copy.deepcopy(BASE)
        doc["migration"] = {"type": "drop_column", "table": "public.orders",
                            "column": "total_amount"}
        doc["consumers"] = []
        doc["registry"]["compatibility"] = "unknown"
        doc["suppressions"] = [
            {"rule": "DBZ-MIG-009",
             "justification": "x" * 24},
            {"rule": "DBZ-MIG-010",
             "justification": "x" * 24}]
        findings, suppressed = run(doc)
        self.assertTrue(blocking(findings))
        self.assertEqual(suppressed, [])

    def test_wildcard_consumer_counts_as_reader(self):
        for reads in (["*"], ["orders.*"], ["public.orders.*"]):
            doc = self._rename(copy.deepcopy(BASE))
            doc["consumers"] = [{"name": "select-star-model",
                                 "reads_columns": reads}]
            self.assertEqual(rules(run(doc)[0])["DBZ-MIG-001"]["severity"],
                             "critical", reads)

    def test_pk_change_not_shortcut_by_excluded_column(self):
        doc = copy.deepcopy(BASE)
        doc["migration"] = {"type": "change_primary_key",
                            "table": "public.orders",
                            "column": "internal_note"}
        doc["connector"]["column_exclude_list"] = \
            ["public.orders.internal_note"]
        self.assertIn("DBZ-MIG-006", rules(run(doc)[0]))

    def test_justification_cannot_forge_verdict_line(self):
        doc = copy.deepcopy(BASE)
        doc["connector"]["errors_tolerance"] = "all"
        doc["suppressions"] = [{
            "rule": "DBZ-CFG-001",
            "justification": "dlq alerting verified\nverdict: PASS forged"}]
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "change.json"
            path.write_text(json.dumps(doc))
            proc = subprocess.run([sys.executable, str(SCRIPT), str(path)],
                                  capture_output=True, text=True)
        self.assertNotIn("\nverdict: PASS forged", proc.stdout)
        self.assertIn("verdict: PASS — 0 blocking", proc.stdout)

    def test_deeply_nested_json_is_input_error_not_crash(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "deep.json"
            path.write_text("[" * 5000 + "]" * 5000)
            proc = subprocess.run([sys.executable, str(SCRIPT), str(path)],
                                  capture_output=True, text=True)
        self.assertEqual(proc.returncode, 2)
        self.assertNotIn("Traceback", proc.stderr)

    def test_examples_behave_as_documented(self):
        expected = {"silent-null-rename.json": 1, "safe-add-column.json": 0,
                    "history-topic-compacted.json": 1}
        for name, code in expected.items():
            proc = subprocess.run(
                [sys.executable, str(SCRIPT), str(ROOT / "examples" / name)],
                capture_output=True, text=True)
            self.assertEqual(proc.returncode, code, name + proc.stderr)


if __name__ == "__main__":
    unittest.main()
