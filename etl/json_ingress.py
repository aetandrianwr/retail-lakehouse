"""Ingest one micro-batch of ratings events from the S3 stream sink."""
from common import start_job, require_unique
from pyspark.sql import functions as F


def land_ratings(spark, source, lake, prefix):
    if prefix not in {"ratings", "ratings_with_timestamp"}:
        raise ValueError("Unknown ratings source prefix")
    raw = spark.read.option("mode", "FAILFAST").json(f"{source}/{prefix}/")
    ratings = raw.select(F.col("customerNumber").cast("int").alias("customernumber"),
                         F.col("productCode").cast("string").alias("productcode"),
                         F.col("productRating").cast("double").alias("productrating"),
                         *([F.col("ratingtimestamp").cast("string")] if "ratingtimestamp" in raw.columns else []))
    require_unique(ratings, ["customernumber", "productcode"], prefix)
    if ratings.where(F.col("productrating").isNull() | ~F.col("productrating").between(1, 5)).limit(1).count():
        raise ValueError("Ratings must be between 1 and 5")
    if prefix == "ratings_with_timestamp" and ("ratingtimestamp" not in ratings.columns or ratings.where(F.col("ratingtimestamp").isNull() | F.to_timestamp("ratingtimestamp").isNull()).limit(1).count()):
        raise ValueError("Evolved events require valid timestamps")
    ratings.withColumn("ingest_ts", F.current_timestamp()).write.mode("overwrite").json(
        f"{lake}/landing_zone/json/ratings/"
    )


if __name__ == "__main__":
    args, context, spark, job = start_job("source_data_lake_bucket", "data_lake_bucket", "ratings_prefix")
    land_ratings(spark, "s3://" + args["source_data_lake_bucket"],
                 "s3://" + args["data_lake_bucket"], args["ratings_prefix"])
    job.commit()
