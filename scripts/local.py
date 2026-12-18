"""Run the notebook on bundled fixtures, local Spark and Apache Iceberg."""
import csv
import json
import os
from pathlib import Path
import sqlite3
import sys
import tempfile

from pyspark.sql import SparkSession
from scripts.runtime import ROOT, TABLES

# Glue places common.py on the job path via --extra-py-files.
sys.path.insert(0, str(ROOT / "etl"))
from common import tables_schema
from batch_transform import transform
from json_ingress import land_ratings
from ratings_to_iceberg import merge_ratings
from json_transform import join_ratings
from alter_ratings_table import evolve

CURATED = "curated_zone"
PRESENTATION = "presentation_zone"


def start():
    if SparkSession.getActiveSession() is not None:
        raise RuntimeError("A Spark session is already running. Restart the kernel and run all cells.")
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    lake = Path(tempfile.mkdtemp(prefix="retail-lakehouse-"))
    jar = ROOT / ".project/iceberg.jar"
    spark = (SparkSession.builder.master("local[2]").appName("retail-lakehouse")
             .config("spark.jars", str(jar))
             .config("spark.driver.extraJavaOptions", "-XX:TieredStopAtLevel=1")
             .config("spark.ui.enabled", "false")
             .config("spark.ui.showConsoleProgress", "false")
             .config("spark.sql.shuffle.partitions", "2")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.ansi.enabled", "true")
             .config("spark.sql.warehouse.dir", str(lake / "warehouse"))
             .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
             .config("spark.sql.catalog.glue_catalog", "org.apache.iceberg.spark.SparkCatalog")
             .config("spark.sql.catalog.glue_catalog.type", "hadoop")
             .config("spark.sql.catalog.glue_catalog.warehouse", str(lake))
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    for db in (CURATED, PRESENTATION):
        spark.sql(f"CREATE NAMESPACE glue_catalog.{db}")
    return {"lake": lake, "spark": spark, "curated_database": CURATED,
            "presentation_database": PRESENTATION}


def land_relational(lake):
    with sqlite3.connect(lake / "source.db") as db:
        for table, schema in tables_schema.items():
            columns = schema.names
            rows = (ROOT / "data/mysql" / f"{table}.jsonl").read_text().splitlines()
            db.execute(f"CREATE TABLE {table} ({', '.join(columns)})")
            db.executemany(f"INSERT INTO {table} VALUES ({','.join('?' for _ in columns)})",
                           [[row[c] for c in columns] for row in map(json.loads, rows)])
            folder = lake / "landing_zone/rds" / table
            folder.mkdir(parents=True)
            with (folder / "part.csv").open("w", newline="") as stream:
                writer = csv.writer(stream, delimiter=";")
                writer.writerow(columns)
                writer.writerows(db.execute(f"SELECT * FROM {table}"))


def catalog_tables(config, database):
    spark = config["spark"]
    names = [r.tableName for r in spark.sql(f"SHOW TABLES IN glue_catalog.{database}").collect()
             if not r.isTemporary]
    if database == CURATED:
        names.extend(t for t in tables_schema if spark.catalog.tableExists(t))
    return sorted(names)


def run_job(config, key, arguments=None):
    spark, root = config["spark"], config["lake"]
    lake = str(root)
    if key == "batch_ingress":
        land_relational(root)
    elif key == "json_ingress":
        land_ratings(spark, str(ROOT / "data"), lake, (arguments or {}).get("--ratings_prefix", "ratings"))
    elif key == "batch_transform":
        transform(spark, lake, lambda table, df, path: spark.read.parquet(path).createOrReplaceTempView(table))
    elif key in ("ratings_to_iceberg", "json_transform"):
        fn, table = (merge_ratings, "ratings") if key == "ratings_to_iceberg" else (join_ratings, "ratings_for_ml")
        exists = spark.catalog.tableExists(f"glue_catalog.{CURATED}.{table}")
        fn(spark, lake, CURATED, exists, str(root / CURATED / table))
    elif key == "alter_ratings_table":
        evolve(spark, CURATED)
    else:
        raise ValueError(key)
    return {"job": key, "engine": "local", "state": "SUCCEEDED"}


def run_jobs(config, *keys):
    return [run_job(config, key) for key in keys]


def list_objects(config, prefix):
    root = config["lake"]
    return [str(p.relative_to(root)) for p in (root / prefix).rglob("*")
            if p.is_file() and not p.name.startswith((".", "_")) and p.stat().st_size]


def require_landing(config):
    for table in tables_schema:
        assert list_objects(config, f"landing_zone/rds/{table}/"), table
    assert list_objects(config, "landing_zone/json/ratings/")


def read_sql(config, sql, database=CURATED):
    spark = config["spark"]
    spark.sql(f"USE glue_catalog.{database}")
    sql = sql.replace('"ratings$snapshots"', f"glue_catalog.{database}.ratings.snapshots").replace("FOR VERSION AS OF", "VERSION AS OF")
    return spark.sql(sql.replace("AS VARCHAR", "AS STRING")).toPandas()


def publish(config):
    spark = config["spark"]
    spark.sql(f"USE glue_catalog.{CURATED}")
    for name in TABLES:
        sql = (ROOT / "sql" / f"{name}.sql").read_text().replace("{curated}.", "")
        spark.sql(f"CREATE TABLE glue_catalog.{PRESENTATION}.{name} USING iceberg AS "
                  + sql.replace("AS VARCHAR", "AS STRING"))


class LocalML:
    """Exercise the table access policy on SQLite copies of the reports."""

    def __init__(self, reports):
        self.db = sqlite3.connect(":memory:", cached_statements=0)
        for name in TABLES:
            reports[name].astype(str).to_sql(name, self.db, index=False)
        self.allowed = set()
        self.db.set_authorizer(self._authorize)

    def _authorize(self, action, table, column, database, trigger):
        if action == sqlite3.SQLITE_SELECT or (action == sqlite3.SQLITE_READ and table in self.allowed):
            return sqlite3.SQLITE_OK
        return sqlite3.SQLITE_DENY

    def assert_denied(self, sql):
        try:
            self.db.execute(sql)
        except sqlite3.DatabaseError as exc:
            if exc.sqlite_errorcode != sqlite3.SQLITE_AUTH:
                raise
            print(f"SQLite denied {sql}")
        else:
            raise AssertionError(f"Unexpected local access: {sql}")
