"""Extract the eight relational tables from RDS to the landing zone as CSV."""
from common import start_job, tables_schema

args, context, spark, job = start_job("data_lake_bucket", "rds_connection")
bucket = args["data_lake_bucket"]
for table in tables_schema:
    source_data = context.create_dynamic_frame.from_options(
        connection_type="mysql",
        connection_options={"useConnectionProperties": "true", "dbtable": table,
                            "connectionName": args["rds_connection"]},
        transformation_ctx=f"source_{table}",
    ).toDF()
    if not source_data.limit(1).count():
        raise ValueError(f"Empty MySQL table: {table}")
    source_data.write.mode("overwrite").option("header", "true").option(
        "sep", ";"
    ).csv(f"s3://{bucket}/landing_zone/rds/{table}/")
    print(f"Landed {table}")
job.commit()
