"""Offline checks for the exported notebooks; no Azure or Databricks compute."""
import ast
import re
import time
import unittest
from pathlib import Path
from unittest.mock import Mock, call
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[1] / "notebooks" / "HealthcareFlow-UK"
NOTEBOOKS = sorted(ROOT.rglob("*.py"))


def load_function(relative_path, name, namespace):
    """Compile only the named function; never execute notebook top-level cells."""
    source = ROOT / relative_path
    tree = ast.parse(source.read_text(encoding="utf-8"), filename=str(source))
    function = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == name)
    module = ast.Module(body=[function], type_ignores=[])
    exec(compile(module, str(source), "exec"), namespace)
    return namespace[name]


class SourceChecks(unittest.TestCase):
    def test_inventory(self):
        counts = [2, 6, 3, 9, 10, 8, 4, 3, 13]
        for index, count in enumerate(counts):
            dirs = list(ROOT.glob(f"{index:02d}_*"))
            self.assertEqual(len(dirs), 1)
            self.assertEqual(len(list(dirs[0].glob("*.py"))), count)
        self.assertEqual(len(NOTEBOOKS), 58)

    def test_python_syntax(self):
        for path in NOTEBOOKS:
            with self.subTest(notebook=path.name):
                compile(path.read_text(encoding="utf-8"), str(path), "exec")

    def test_relative_run_targets_exist(self):
        for path in NOTEBOOKS:
            for line in path.read_text(encoding="utf-8").splitlines():
                match = re.match(r"# MAGIC %run\s+(\S+)", line)
                if match:
                    target = (path.parent / (match.group(1) + ".py")).resolve()
                    with self.subTest(notebook=path.name, target=match.group(1)):
                        self.assertTrue(target.is_relative_to(ROOT.resolve()))
                        self.assertTrue(target.is_file())

    def test_notebook_source_headers(self):
        for path in NOTEBOOKS:
            with self.subTest(notebook=path.name):
                self.assertTrue(path.read_text(encoding="utf-8").startswith("# Databricks notebook source"))

    def test_storage_placeholders(self):
        config = (ROOT / "00_Configuration/00_Project_Configuration.py").read_text()
        self.assertIn('STORAGE_ACCOUNT = "REPLACE_WITH_STORAGE_ACCOUNT"', config)
        self.assertIn('CONTAINER_NAME = "REPLACE_WITH_CONTAINER"', config)

    def test_duplicate_quality_gate_uses_dynamic_expectation(self):
        content = (ROOT / "03_Silver/08_Silver_Validation.py").read_text()
        self.assertNotRegex(content, r'TotalDuplicateRecords"\]\s*==\s*\d+')
        self.assertGreaterEqual(content.count('TotalDuplicateRecords"] == expected_total_duplicates'), 2)


class TestOrchestrationWrapper(unittest.TestCase):
    def setUp(self):
        self.dbutils = Mock()
        self.log = Mock()
        self.execute = load_function(
            "05_Orchestration/00_Orchestration_Configuration.py",
            "execute_pipeline_notebook",
            dict(time=time, dbutils=self.dbutils, log_pipeline_failure=self.log,
                 NOTEBOOK_TIMEOUT_SECONDS=3600, PIPELINE_RUN_ID="test-run",
                 BATCH_ID="TEST_BATCH", PIPELINE_NAME="test-pipeline"),
        )

    def test_success_returns_result_and_passes_arguments(self):
        self.dbutils.notebook.run.return_value = "OK"
        result = self.execute("/test/notebook", "task", "Silver", {"mode": "incremental"})
        self.assertEqual(result, "OK")
        self.dbutils.notebook.run.assert_called_once_with("/test/notebook", 3600, {"mode": "incremental"})
        self.log.assert_not_called()

    def test_failure_is_logged_and_propagated(self):
        original = RuntimeError("controlled test")
        self.dbutils.notebook.run.side_effect = original
        with self.assertRaises(RuntimeError) as captured:
            self.execute("/test/notebook", "task", "Silver", is_test_failure=True)
        self.assertIs(captured.exception, original)
        self.log.assert_called_once_with(
            pipeline_run_id="test-run", batch_id="TEST_BATCH", pipeline_name="test-pipeline",
            task_name="task", processing_layer="Silver", error=original, is_test_failure=True)

    def test_logging_failure_does_not_mask_original_error(self):
        original = RuntimeError("original failure")
        self.dbutils.notebook.run.side_effect = original
        self.log.side_effect = ValueError("logging unavailable")
        with self.assertRaises(RuntimeError) as captured:
            self.execute("/test/notebook", "task", "Silver")
        self.assertIs(captured.exception, original)


class TestRegressionRunner(unittest.TestCase):
    def test_runner_records_pass_and_failure(self):
        results = []
        now = datetime.now(timezone.utc)
        run = load_function(
            "07_Testing/03_Automated_Regression_Tests.py", "run_test",
            dict(time=time, test_results=results, TEST_RUN_ID="unit-test", TEST_TIMESTAMP=now),
        )
        run("passes", "Silver", lambda: None)
        run("fails", "Gold", Mock(side_effect=ValueError("bad data")))
        self.assertEqual(len(results), 2)
        self.assertEqual(results[0][3], "PASSED")
        self.assertIsNone(results[0][5])
        self.assertEqual(results[1][3], "FAILED")
        self.assertEqual(results[1][5], "bad data")
        self.assertEqual(results[1][0], "unit-test")


if __name__ == "__main__":
    unittest.main()
