resource "aws_s3_bucket" "project" {
  for_each      = toset(["lake", "source", "scripts", "results"])
  bucket        = "${local.prefix}-${each.key}"
  force_destroy = true # Disposable project buckets only; destroy removes all data.
}
resource "aws_s3_bucket_public_access_block" "project" {
  for_each                = aws_s3_bucket.project
  bucket                  = each.value.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}
resource "aws_s3_bucket_server_side_encryption_configuration" "project" {
  for_each = aws_s3_bucket.project
  bucket   = each.value.id
  rule {
    apply_server_side_encryption_by_default { sse_algorithm = "AES256" }
  }
}
resource "aws_s3_object" "etl" {
  for_each    = fileset("${path.module}/../etl", "*.py")
  bucket      = aws_s3_bucket.project["scripts"].id
  key         = "etl/${each.value}"
  source      = "${path.module}/../etl/${each.value}"
  source_hash = filemd5("${path.module}/../etl/${each.value}")
}
resource "aws_s3_object" "fixture" {
  for_each    = fileset("${path.module}/../data", "**/*.jsonl")
  bucket      = aws_s3_bucket.project["source"].id
  key         = each.value
  source      = "${path.module}/../data/${each.value}"
  source_hash = filemd5("${path.module}/../data/${each.value}")
}
resource "aws_athena_workgroup" "project" {
  for_each      = toset(["engineering", "ml"])
  name          = "${var.project}-${each.key}"
  force_destroy = true
  configuration {
    enforce_workgroup_configuration = true
    bytes_scanned_cutoff_per_query  = 1073741824
    engine_version { selected_engine_version = "Athena engine version 3" }
    result_configuration {
      output_location = "s3://${aws_s3_bucket.project[each.key == "ml" ? "results" : "lake"].id}/athena/${each.key}/"
      encryption_configuration { encryption_option = "SSE_S3" }
    }
  }
}
