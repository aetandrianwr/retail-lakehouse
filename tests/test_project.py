"""Offline validation of the fixture, analytical SQL, notebook and orchestration."""
import ast
from contextlib import closing
from decimal import Decimal
import json
from pathlib import Path
import sqlite3
import unittest
from unittest.mock import MagicMock, patch

import nbformat
from scripts import lf_utils, runtime

ROOT = Path(__file__).resolve().parents[1]


def fixture(path):
    return [json.loads(line) for line in (ROOT / path).read_text().splitlines() if line.strip()]


def source_contract():
    tree = ast.parse((ROOT / "etl/common.py").read_text())
    schema = next(n.value for n in tree.body if isinstance(n, ast.Assign) and any(
        isinstance(t, ast.Name) and t.id == "tables_schema" for t in n.targets))
    keys = next(n.value for n in tree.body if isinstance(n, ast.Assign) and any(
        isinstance(t, ast.Name) and t.id == "PRIMARY_KEYS" for t in n.targets))
    columns = {ast.literal_eval(k): [ast.literal_eval(f.args[0]) for f in v.args[0].elts]
               for k, v in zip(schema.keys, schema.values)}
    return columns, ast.literal_eval(keys)


def sqlite_fixture():
    db = sqlite3.connect(":memory:")
    db.create_function("year", 1, lambda x: int(x[:4]))
    db.create_function("month", 1, lambda x: int(x[5:7]))
    db.execute("ATTACH DATABASE ':memory:' AS curated")
    columns, _ = source_contract()
    for table, fields in columns.items():
        rows = fixture(f"data/mysql/{table}.jsonl")
        db.execute(f"CREATE TABLE curated.{table} ({', '.join(f.lower() for f in fields)})")
        db.executemany(f"INSERT INTO curated.{table} VALUES ({', '.join('?' for _ in fields)})",
                       [[row[f] for f in fields] for row in rows])
    db.execute("CREATE TABLE curated.ratings (customernumber INTEGER, productcode TEXT, productrating REAL, ingest_ts TEXT, ratingtimestamp TEXT, PRIMARY KEY(customernumber, productcode))")
    for batch, prefix in enumerate(("ratings", "ratings_with_timestamp")):
        for row in fixture(f"data/{prefix}/batch.jsonl"):
            db.execute("""INSERT INTO curated.ratings VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(customernumber, productcode) DO UPDATE SET
                productrating=excluded.productrating, ingest_ts=excluded.ingest_ts,
                ratingtimestamp=excluded.ratingtimestamp""",
                (row["customerNumber"], row["productCode"], row["productRating"], str(batch), row.get("ratingtimestamp")))
    return db


class FixtureTests(unittest.TestCase):
    def test_all_eight_tables_match_contract_and_keys(self):
        columns, keys = source_contract()
        self.assertEqual(len(columns), 8)
        for table, fields in columns.items():
            rows = fixture(f"data/mysql/{table}.jsonl")
            self.assertTrue(rows)
            for row in rows:
                self.assertEqual(set(row), set(fields), table)
            business_keys = [tuple(r[k] for k in keys[table]) for r in rows]
            self.assertEqual(len(set(business_keys)), len(rows), table)
            self.assertTrue(all(all(v is not None for v in key) for key in business_keys), table)

    def test_relational_integrity(self):
        db = sqlite_fixture()
        relations = [("customers", "salesrepemployeenumber", "employees", "employeenumber"),
                     ("employees", "reportsto", "employees", "employeenumber"),
                     ("employees", "officecode", "offices", "officecode"),
                     ("products", "productline", "productlines", "productline"),
                     ("orders", "customernumber", "customers", "customernumber"),
                     ("payments", "customernumber", "customers", "customernumber"),
                     ("orderdetails", "ordernumber", "orders", "ordernumber"),
                     ("orderdetails", "productcode", "products", "productcode"),
                     ("ratings", "customernumber", "customers", "customernumber"),
                     ("ratings", "productcode", "products", "productcode")]
        for child, fk, parent, pk in relations:
            missing = db.execute(f"SELECT COUNT(*) FROM curated.{child} c LEFT JOIN curated.{parent} p ON c.{fk}=p.{pk} WHERE c.{fk} IS NOT NULL AND p.{pk} IS NULL").fetchone()[0]
            self.assertEqual(missing, 0, (child, fk, parent, pk))
        db.close()

    def test_ratings_evolution_contract(self):
        baseline = fixture("data/ratings/batch.jsonl")
        evolved = fixture("data/ratings_with_timestamp/batch.jsonl")
        a = {(r["customerNumber"], r["productCode"]): r for r in baseline}
        b = {(r["customerNumber"], r["productCode"]): r for r in evolved}
        self.assertEqual((len(a), len(b), len(set(a) & set(b)), len(set(b) - set(a))), (3, 2, 1, 1))
        self.assertTrue(all("ratingtimestamp" not in r for r in baseline))
        self.assertTrue(all(r.get("ratingtimestamp") for r in evolved))
        self.assertTrue(all(1 <= r["productRating"] <= 5 for r in baseline + evolved))
        self.assertEqual(len({**a, **b}), 4)
        self.assertNotEqual(a[(101, "S10_001")]["productRating"], b[(101, "S10_001")]["productRating"])

    def test_actual_sales_sql(self):
        with closing(sqlite_fixture()) as db:
            query = (ROOT / "sql/sales_report.sql").read_text().format(curated="curated")
            rows = sorted(db.execute(query).fetchall())
            self.assertEqual(rows, [(2025, 1, 346.0), (2025, 2, 350.5)])
            self.assertEqual(sum(Decimal(str(row[2])) for row in rows), Decimal("696.50"))

    def test_actual_ratings_sql(self):
        with closing(sqlite_fixture()) as db:
            query = (ROOT / "sql/ratings_per_product.sql").read_text().format(curated="curated")
            result = {r[0]: (r[2], r[3]) for r in db.execute(query)}
            self.assertEqual(result, {"S10_001": (5.0, 2), "S10_002": (4.0, 1),
                                      "S12_001": (3.0, 1), "S18_001": (None, 0)})
            query = (ROOT / "sql/ratings.sql").read_text().format(curated="curated")
            rows = db.execute(query).fetchall()
            self.assertEqual(len(rows), 4)
            self.assertEqual(sum(r[-1] is not None for r in rows), 2)

    def test_actual_feature_join_sql(self):
        # Extract the actual Spark SQL literal and evaluate its portable joins on SQLite.
        tree = ast.parse((ROOT / "etl/json_transform.py").read_text())
        query = next(n.args[0].value for n in ast.walk(tree) if isinstance(n, ast.Call)
                     and isinstance(n.func, ast.Attribute) and n.func.attr == "sql"
                     and n.args and isinstance(n.args[0], ast.Constant))
        with closing(sqlite_fixture()) as db:
            db.execute("CREATE TEMP VIEW ratings AS SELECT * FROM curated.ratings")
            db.execute("CREATE TEMP VIEW customers AS SELECT * FROM curated.customers")
            db.execute("CREATE TEMP VIEW products AS SELECT * FROM curated.products")
            rows = db.execute(query).fetchall()
            self.assertEqual(len(rows), 4)
            self.assertEqual(len({(r[0], r[6]) for r in rows}), 4)
            self.assertEqual(len(rows[0]), 13)
            # Validate the ratings_for_ml presentation query against the expected column names.
            db.execute("CREATE TABLE curated.ratings_for_ml AS SELECT *, '2025-02-16' AS process_ts FROM (" + query + ")")
            presentation_rows = db.execute((ROOT / "sql/ratings_for_ml.sql").read_text().format(curated="curated")).fetchall()
            self.assertEqual(len(presentation_rows), 4)
            self.assertEqual(len(presentation_rows[0]), 14)


class IdentityTests(unittest.TestCase):
    @patch("scripts.lf_utils.boto3.Session")
    def test_voclabs_identity_does_not_call_iam(self, session_factory):
        session = session_factory.return_value
        sts = MagicMock()
        sts.get_caller_identity.return_value = {
            "Account": "123456789012",
            "Arn": "arn:aws:sts::123456789012:assumed-role/voclabs/session",
        }
        def client(service):
            if service != "sts":
                raise AssertionError(f"Unexpected API client: {service}")
            return sts
        session.client.side_effect = client
        self.assertEqual(lf_utils.current_identity("us-east-1"),
                         (session, "123456789012", "arn:aws:iam::123456789012:role/voclabs"))
        session.client.assert_called_once_with("sts")

    @patch("scripts.lf_utils.boto3.Session")
    def test_other_role_preserves_iam_path(self, session_factory):
        session = session_factory.return_value
        sts, iam = MagicMock(), MagicMock()
        sts.get_caller_identity.return_value = {
            "Account": "123456789012",
            "Arn": "arn:aws:sts::123456789012:assumed-role/Engineer/session",
        }
        iam.get_role.return_value = {"Role": {"Arn": "arn:aws:iam::123456789012:role/team/Engineer"}}
        session.client.side_effect = {"sts": sts, "iam": iam}.__getitem__
        self.assertEqual(lf_utils.current_identity("us-east-1")[2],
                         "arn:aws:iam::123456789012:role/team/Engineer")
        iam.get_role.assert_called_once_with(RoleName="Engineer")


class OrchestrationTests(unittest.TestCase):
    def test_lakeformation_token_pagination(self):
        client = MagicMock()
        client.list_resources.side_effect = [{"ResourceInfoList": [{"ResourceArn": "one"}], "NextToken": "next"},
                                              {"ResourceInfoList": [{"ResourceArn": "two"}]}]
        self.assertEqual(len(list(runtime.lf_pages(client, "list_resources"))), 2)
        client.list_resources.assert_called_with(NextToken="next")

    @patch("scripts.runtime.time.sleep", return_value=None)
    @patch("scripts.runtime.project_session")
    def test_job_poll_success(self, session, sleep):
        glue = session.return_value.client.return_value
        glue.start_job_run.return_value = {"JobRunId": "jr_test"}
        glue.get_job_run.side_effect = [{"JobRun": {"JobRunState": "RUNNING"}},
                                       {"JobRun": {"JobRunState": "SUCCEEDED"}}]
        result = runtime.run_job({"jobs": {"test": "project-test"}}, "test", {"--ratings_prefix": "ratings"})
        self.assertEqual(result["state"], "SUCCEEDED")
        glue.start_job_run.assert_called_once_with(JobName="project-test", Arguments={"--ratings_prefix": "ratings"})

    @patch("scripts.runtime.project_session")
    def test_job_failure_is_not_swallowed(self, session):
        glue = session.return_value.client.return_value
        glue.start_job_run.return_value = {"JobRunId": "jr_fail"}
        glue.get_job_run.return_value = {"JobRun": {"JobRunState": "FAILED", "ErrorMessage": "invalid schema"}}
        with self.assertRaisesRegex(RuntimeError, "invalid schema"):
            runtime.run_job({"jobs": {"test": "project-test"}}, "test")

    @patch("scripts.runtime.athena_query", side_effect=RuntimeError("Access Denied"))
    def test_expected_denial(self, query):
        runtime.assert_denied({"presentation_database": "p", "ml_workgroup": "ml"}, "SELECT 1", object())

    @patch("scripts.runtime.athena_query", side_effect=RuntimeError("Invalid SQL syntax"))
    def test_other_athena_errors_are_not_permission_denials(self, query):
        with self.assertRaisesRegex(RuntimeError, "Invalid SQL"):
            runtime.assert_denied({"presentation_database": "p", "ml_workgroup": "ml"}, "SELECT 1", object())

    def test_notebook_and_python_syntax(self):
        notebook = nbformat.read(ROOT / "retail_lakehouse.ipynb", as_version=4)
        nbformat.validate(notebook)
        for i, cell in enumerate(notebook.cells):
            if cell.cell_type == "code":
                compile(cell.source, f"notebook cell {i}", "exec")
                self.assertEqual(cell.outputs, [])
                self.assertIsNone(cell.execution_count)
        for path in list((ROOT / "etl").glob("*.py")) + list((ROOT / "scripts").glob("*.py")):
            compile(path.read_text(), str(path), "exec")
        joined = "\n".join(c.source for c in notebook.cells)
        for text in ("<FIRST-SNAPSHOT-ID>", "<LAST-SNAPSHOT-ID>", "<ML_USER_ARN>", "voclabs", "Submit assignment", "de-c3w2"):
            self.assertNotIn(text, joined)


if __name__ == "__main__":
    unittest.main()
