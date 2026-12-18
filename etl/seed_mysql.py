"""Load the bundled synthetic relational data into the private RDS instance."""
from common import start_job, tables_schema, PRIMARY_KEYS, require_unique
from pyspark.sql import functions as F

args, context, spark, job = start_job("source_data_lake_bucket", "rds_connection")
connection = context.extract_jdbc_conf(args["rds_connection"])
url = connection["fullUrl"]
for table, schema in tables_schema.items():
    # Read JSON and cast dates and decimals deliberately.
    raw = spark.read.json(f"s3://{args['source_data_lake_bucket']}/mysql/{table}.jsonl")
    df = raw.select(*(F.col(field.name).cast(field.dataType).alias(field.name) for field in schema))
    require_unique(df, PRIMARY_KEYS[table], table)
    # This is a disposable fixture database; replacing these tables is intentional.
    df.coalesce(1).write.format("jdbc").option("url", url).option(
        "dbtable", table
    ).option("user", connection["user"]).option("password", connection["password"]).option(
        "driver", "com.mysql.cj.jdbc.Driver"
    ).mode("overwrite").save()
    print(f"Seeded {table}")
job.commit()
