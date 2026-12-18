"""Shared Glue job context and the Classic Models source contract."""
import sys
from pyspark.sql import functions as F
from pyspark.sql.types import (StructType, StructField, StringType, IntegerType,
                               DecimalType, DateType, TimestampType)

tables_schema = {
    "customers": StructType([
        StructField("customerNumber", IntegerType(), True),
        StructField("customerName", StringType(), True),
        StructField("contactLastName", StringType(), True),
        StructField("contactFirstName", StringType(), True),
        StructField("phone", StringType(), True),
        StructField("addressLine1", StringType(), True),
        StructField("addressLine2", StringType(), True),
        StructField("city", StringType(), True),
        StructField("state", StringType(), True),
        StructField("postalCode", StringType(), True),
        StructField("country", StringType(), True),
        StructField("salesRepEmployeeNumber", IntegerType(), True),
        StructField("creditLimit", DecimalType(15, 2), True)
    ]),
    "employees": StructType([
        StructField("employeeNumber", IntegerType(), True),
        StructField("lastName", StringType(), True),
        StructField("firstName", StringType(), True),
        StructField("extension", StringType(), True),
        StructField("email", StringType(), True),
        StructField("officeCode", StringType(), True),
        StructField("reportsTo", IntegerType(), True),
        StructField("jobTitle", StringType(), True)
    ]),
    "offices": StructType([
        StructField("officeCode", StringType(), True),
        StructField("city", StringType(), True),
        StructField("phone", StringType(), True),
        StructField("addressLine1", StringType(), True),
        StructField("addressLine2", StringType(), True),
        StructField("state", StringType(), True),
        StructField("country", StringType(), True),
        StructField("postalCode", StringType(), True),
        StructField("territory", StringType(), True)
    ]),
    "orderdetails": StructType([
        StructField("orderNumber", IntegerType(), True),
        StructField("productCode", StringType(), True),
        StructField("quantityOrdered", IntegerType(), True),
        StructField("priceEach", DecimalType(15, 2), True),
        StructField("orderLineNumber", IntegerType(), True)
    ]),
    "orders": StructType([
        StructField("orderNumber", IntegerType(), True),
        StructField("orderDate", DateType(), True),
        StructField("requiredDate", DateType(), True),
        StructField("shippedDate", DateType(), True),
        StructField("status", StringType(), True),
        StructField("comments", StringType(), True),
        StructField("customerNumber", IntegerType(), True)
    ]),
    "payments": StructType([
        StructField("customerNumber", IntegerType(), True),
        StructField("checkNumber", StringType(), True),
        StructField("paymentDate", DateType(), True),
        StructField("amount", DecimalType(15, 2), True)
    ]),
    "productlines": StructType([
        StructField("productLine", StringType(), True),
        StructField("textDescription", StringType(), True),
        StructField("htmlDescription", StringType(), True),
        StructField("image", StringType(), True)
    ]),
    "products": StructType([
        StructField("productCode", StringType(), True),
        StructField("productName", StringType(), True),
        StructField("productLine", StringType(), True),
        StructField("productScale", StringType(), True),
        StructField("productVendor", StringType(), True),
        StructField("productDescription", StringType(), True),
        StructField("quantityInStock", IntegerType(), True),
        StructField("buyPrice", DecimalType(15, 2), True),
        StructField("MSRP", DecimalType(15, 2), True)
    ])
}


PRIMARY_KEYS = {
    "customers": ["customerNumber"], "employees": ["employeeNumber"],
    "offices": ["officeCode"], "orderdetails": ["orderNumber", "productCode"],
    "orders": ["orderNumber"], "payments": ["customerNumber", "checkNumber"],
    "productlines": ["productLine"], "products": ["productCode"],
}


def start_job(*parameters):
    from awsglue.context import GlueContext
    from awsglue.job import Job
    from awsglue.utils import getResolvedOptions
    from pyspark.context import SparkContext

    args = getResolvedOptions(sys.argv, ["JOB_NAME", *parameters])
    context = GlueContext(SparkContext.getOrCreate())
    spark = context.spark_session
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.ansi.enabled", "true")
    job = Job(context)
    job.init(args["JOB_NAME"], args)
    return args, context, spark, job


def require_unique(df, keys, label):
    missing = F.lit(False)
    for key in keys:
        missing = missing | F.col(key).isNull()
    if df.where(missing).limit(1).count():
        raise ValueError(f"{label}: null business key")
    if df.groupBy(*keys).count().where(F.col("count") > 1).limit(1).count():
        raise ValueError(f"{label}: duplicate business key {keys}")
    if not df.limit(1).count():
        raise ValueError(f"{label}: empty input")


def iceberg_name(database, table):
    return f"glue_catalog.{database}.{table}"


def iceberg_exists(database, table):
    import boto3
    glue = boto3.client("glue")
    try:
        glue.get_table(DatabaseName=database, Name=table)
    except glue.exceptions.EntityNotFoundException:
        return False
    return True
