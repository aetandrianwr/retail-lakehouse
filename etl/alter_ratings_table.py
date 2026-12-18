"""Evolve the ratings schema without rewriting the historical data files."""
from common import start_job, iceberg_name


def evolve(spark, database):
    name = iceberg_name(database, "ratings")
    if "ratingtimestamp" not in spark.table(name).columns:
        spark.sql(f"ALTER TABLE {name} ADD COLUMNS (ratingtimestamp STRING)")


if __name__ == "__main__":
    args, context, spark, job = start_job("database_name")
    evolve(spark, args["database_name"])
    job.commit()
