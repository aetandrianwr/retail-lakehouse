locals {
  jobs = {
    seed_mysql = {
      script = "seed_mysql.py", jdbc = true, iceberg = false
      arguments = { "--rds_connection" = aws_glue_connection.mysql.name }
    }
    batch_ingress = {
      script = "batch_ingress.py", jdbc = true, iceberg = false
      arguments = { "--rds_connection" = aws_glue_connection.mysql.name }
    }
    json_ingress = {
      script = "json_ingress.py", jdbc = false, iceberg = false
      arguments = { "--ratings_prefix" = "ratings" }
    }
    batch_transform = {
      script = "batch_transform.py", jdbc = false, iceberg = false
      arguments = {}
    }
    ratings_to_iceberg = {
      script = "ratings_to_iceberg.py", jdbc = false, iceberg = true
      arguments = {}
    }
    json_transform = {
      script = "json_transform.py", jdbc = false, iceberg = true
      arguments = {}
    }
    alter_ratings_table = {
      script = "alter_ratings_table.py", jdbc = false, iceberg = true
      arguments = {}
    }
  }
}
resource "aws_glue_job" "pipeline" {
  for_each          = local.jobs
  name              = "${var.project}-${replace(each.key, "_", "-")}"
  role_arn          = aws_iam_role.glue.arn
  glue_version      = "4.0"
  connections       = each.value.jdbc ? [aws_glue_connection.mysql.name] : []
  worker_type       = "G.1X"
  number_of_workers = 2
  timeout           = 15
  max_retries       = 0
  execution_property { max_concurrent_runs = 1 }
  command {
    name            = "glueetl"
    script_location = "s3://${aws_s3_bucket.project["scripts"].id}/etl/${each.value.script}"
    python_version  = "3"
  }
  default_arguments = merge({
    "--job-language"           = "python"
    "--enable-job-insights"    = "true"
    "--job-bookmark-option"    = "job-bookmark-disable"
    "--data_lake_bucket"       = aws_s3_bucket.project["lake"].id
    "--source_data_lake_bucket" = aws_s3_bucket.project["source"].id
    "--database_name"          = local.curated_db
    "--TempDir"                = "s3://${aws_s3_bucket.project["lake"].id}/tmp/"
    "--extra-py-files"         = "s3://${aws_s3_bucket.project["scripts"].id}/etl/common.py"
    }, each.value.arguments, each.value.iceberg ? {
    "--datalake-formats" = "iceberg"
    "--conf" = "spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions --conf spark.sql.catalog.glue_catalog=org.apache.iceberg.spark.SparkCatalog --conf spark.sql.catalog.glue_catalog.warehouse=s3://${aws_s3_bucket.project["lake"].id}/curated_zone/ --conf spark.sql.catalog.glue_catalog.catalog-impl=org.apache.iceberg.aws.glue.GlueCatalog --conf spark.sql.catalog.glue_catalog.io-impl=org.apache.iceberg.aws.s3.S3FileIO"
  } : {})
  depends_on = [aws_s3_object.etl, aws_s3_object.fixture, aws_iam_role_policy.glue_data, aws_iam_role_policy_attachment.glue_service, aws_vpc_endpoint.api, aws_vpc_endpoint.s3]
}
