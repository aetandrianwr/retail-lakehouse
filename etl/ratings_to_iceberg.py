"""Create the ratings Iceberg table, then merge later batches by business key."""
from common import start_job, iceberg_name, iceberg_exists, require_unique
from pyspark.sql import functions as F


def merge_ratings(spark, lake, database, exists, location):
    name = iceberg_name(database, "ratings")
    raw = spark.read.json(f"{lake}/landing_zone/json/ratings/")
    raw.createOrReplaceTempView("landing_ratings")
    # Pull only the most recent ingestion batch, preserving the original project logic.
    latest = spark.sql("""SELECT * FROM landing_ratings
                          WHERE ingest_ts = (SELECT MAX(ingest_ts) FROM landing_ratings)""")
    columns = [F.col("customernumber").cast("int"), F.col("productcode").cast("string"),
               F.col("productrating").cast("double"), F.col("ingest_ts").cast("timestamp")]
    if "ratingtimestamp" in latest.columns:
        columns.append(F.col("ratingtimestamp").cast("string"))
    data = latest.select(*columns)
    require_unique(data, ["customernumber", "productcode"], "ratings batch")
    if not exists:
        data.writeTo(name).using("iceberg").tableProperty("format-version", "2").tableProperty(
            "location", location
        ).create()
    else:
        target_columns = spark.table(name).columns
        if "ratingtimestamp" in data.columns and "ratingtimestamp" not in target_columns:
            raise ValueError("Run the schema evolution job before merging evolved events")
        data.createOrReplaceTempView("input_table")
        updates = ["productrating", "ingest_ts"]
        if "ratingtimestamp" in data.columns:
            updates.append("ratingtimestamp")
        set_sql = ", ".join(f"t.{c} = s.{c}" for c in updates)
        insert_sql = ", ".join(f"s.{c}" if c in data.columns else "NULL" for c in target_columns)
        spark.sql(f"""MERGE INTO {name} t USING input_table s
                      ON t.customernumber = s.customernumber AND t.productcode = s.productcode
                      WHEN MATCHED AND s.ingest_ts >= t.ingest_ts THEN UPDATE SET {set_sql}
                      WHEN NOT MATCHED THEN INSERT ({', '.join(target_columns)}) VALUES ({insert_sql})""")


if __name__ == "__main__":
    args, context, spark, job = start_job("data_lake_bucket", "database_name")
    lake = "s3://" + args["data_lake_bucket"]
    database = args["database_name"]
    merge_ratings(spark, lake, database, iceberg_exists(database, "ratings"),
                 f"{lake}/curated_zone/ratings/iceberg")
    job.commit()
