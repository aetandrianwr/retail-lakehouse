"""Enforce the relational schema, add lineage and publish curated Parquet."""
import boto3
from common import start_job, tables_schema, PRIMARY_KEYS, require_unique
from pyspark.sql import functions as F


def enforce_schema(source_df, schema):
    """Cast using Spark; ANSI mode rejects invalid values instead of inventing zeros."""
    missing = set(schema.names) - set(source_df.columns)
    if missing:
        raise ValueError(f"Missing columns: {sorted(missing)}")
    return source_df.select(*(F.col(field.name).cast(field.dataType).alias(field.name.lower()) for field in schema))


def add_metadata(df):
    """Attach UTC ingestion time and source-system lineage."""
    return df.withColumn("ingest_ts", F.current_timestamp()).withColumn("source", F.lit("classic_models_mysql"))


def register_parquet(glue, database, table, df, path):
    table_input = {
        "Name": table, "TableType": "EXTERNAL_TABLE",
        "Parameters": {"classification": "parquet", "EXTERNAL": "TRUE"},
        "StorageDescriptor": {
            "Columns": [{"Name": f.name, "Type": f.dataType.simpleString()} for f in df.schema],
            "Location": path, "InputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
            "OutputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat",
            "SerdeInfo": {"SerializationLibrary": "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"},
        },
        "PartitionKeys": [],
    }
    try:
        glue.create_table(DatabaseName=database, TableInput=table_input)
    except glue.exceptions.AlreadyExistsException:
        glue.update_table(DatabaseName=database, TableInput=table_input)


def transform(spark, lake, register):
    for table, schema in tables_schema.items():
        raw = spark.read.option("header", "true").option("sep", ";").option(
            "multiLine", "true"
        ).option("mode", "FAILFAST").csv(f"{lake}/landing_zone/rds/{table}/")
        curated = add_metadata(enforce_schema(raw, schema))
        require_unique(curated, [key.lower() for key in PRIMARY_KEYS[table]], table)
        path = f"{lake}/curated_zone/{table}/"
        curated.write.mode("overwrite").option("compression", "snappy").parquet(path)
        register(table, curated, path)
        print(f"Curated and cataloged {table}")


def main():
    args, context, spark, job = start_job("data_lake_bucket", "database_name")
    bucket, database = args["data_lake_bucket"], args["database_name"]
    glue = boto3.client("glue")
    transform(spark, "s3://" + bucket,
              lambda table, df, path: register_parquet(glue, database, table, df, path))
    job.commit()


if __name__ == "__main__":
    main()
