"""Join current ratings to curated customer and product data for the Machine Learning team."""
from common import start_job, iceberg_name, iceberg_exists, require_unique
from pyspark.sql import functions as F


def join_ratings(spark, lake, database, exists, location):
    ratings = spark.table(iceberg_name(database, "ratings"))
    customers = spark.read.parquet(f"{lake}/curated_zone/customers/")
    products = spark.read.parquet(f"{lake}/curated_zone/products/")
    ratings.createOrReplaceTempView("ratings")
    customers.createOrReplaceTempView("customers")
    products.createOrReplaceTempView("products")
    ratings_for_ml = spark.sql("""
        SELECT c.customernumber, c.city, c.state, c.postalcode, c.country, c.creditlimit,
               r.productcode, r.productrating, p.productline, p.productscale,
               p.quantityinstock, p.buyprice, p.msrp
        FROM ratings r
        INNER JOIN products p ON r.productcode = p.productcode
        INNER JOIN customers c ON r.customernumber = c.customernumber
    """).withColumn("process_ts", F.current_timestamp())
    require_unique(ratings_for_ml, ["customernumber", "productcode"], "ratings_for_ml")
    if ratings_for_ml.count() != ratings.count():
        raise ValueError("A rating did not match a customer or product")
    name = iceberg_name(database, "ratings_for_ml")
    if exists:
        # Full snapshot replacement, not append: reruns do not duplicate ratings_for_ml rows.
        ratings_for_ml.writeTo(name).overwrite(F.lit(True))
    else:
        ratings_for_ml.writeTo(name).using("iceberg").tableProperty("format-version", "2").tableProperty(
            "location", location
        ).partitionedBy("country").create()

    # Later queries must see the live Iceberg table, including its snapshots.
    spark.catalog.dropTempView("ratings")


if __name__ == "__main__":
    args, context, spark, job = start_job("data_lake_bucket", "database_name")
    lake = "s3://" + args["data_lake_bucket"]
    database = args["database_name"]
    join_ratings(spark, lake, database, iceberg_exists(database, "ratings_for_ml"),
                 f"{lake}/curated_zone/ratings_for_ml/iceberg")
    job.commit()
