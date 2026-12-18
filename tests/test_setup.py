"""Checks for setup invocation and local report permissions."""
from pathlib import Path
import sqlite3
import subprocess
import unittest
from importlib.util import find_spec

ROOT = Path(__file__).resolve().parents[1]


class SetupTests(unittest.TestCase):
    def test_source_returns_to_caller(self):
        result = subprocess.run(
            ["bash", "-c", 'source "$1" --help && echo "returned $PWD"', "bash", str(ROOT / "scripts/setup.sh")],
            cwd=ROOT.parent, capture_output=True, text=True, check=True,
        )
        self.assertIn(f"returned {ROOT.parent}", result.stdout)

    def test_conflicting_modes_rejected(self):
        for flags in (["--local", "--yes"], ["--aws", "--local"], ["--local", "--bootstrap-lf-admin"]):
            result = subprocess.run([ROOT / "scripts/setup.sh", *flags], capture_output=True)
            self.assertEqual(result.returncode, 2)


@unittest.skipUnless(find_spec("pyspark"), "Requires local setup")
class LocalTests(unittest.TestCase):
    def test_ml_read_only_and_query_errors(self):
        import pandas as pd
        from scripts.local import LocalML, TABLES

        ml = LocalML({table: pd.DataFrame({"n": [1]}) for table in TABLES})
        self.addCleanup(ml.db.close)
        query = "SELECT * FROM ratings_for_ml"
        ml.assert_denied(query)
        ml.allowed.add("ratings_for_ml")
        self.assertEqual(ml.db.execute(query).fetchall(), [("1",)])
        ml.assert_denied("DELETE FROM ratings_for_ml")
        ml.assert_denied("SELECT * FROM sales_report")
        with self.assertRaises(sqlite3.OperationalError):
            ml.assert_denied("SELECT * FROM missing")


if __name__ == "__main__":
    unittest.main()
