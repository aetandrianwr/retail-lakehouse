resource "aws_iam_role" "glue" {
  name = "${var.project}-glue"
  assume_role_policy = jsonencode({
    Version = "2012-10-17", Statement = [{ Effect = "Allow", Action = "sts:AssumeRole", Principal = { Service = "glue.amazonaws.com" } }]
  })
}
resource "aws_iam_role_policy_attachment" "glue_service" {
  role       = aws_iam_role.glue.name
  policy_arn = "arn:${data.aws_partition.current.partition}:iam::aws:policy/service-role/AWSGlueServiceRole"
}
resource "aws_iam_role_policy" "glue_data" {
  name = "project-data"
  role = aws_iam_role.glue.id
  policy = jsonencode({
    Version = "2012-10-17", Statement = [
      { Effect = "Allow", Action = ["s3:ListBucket", "s3:GetBucketLocation"], Resource = [for key in ["lake", "source", "scripts"] : aws_s3_bucket.project[key].arn] },
      { Effect = "Allow", Action = ["s3:GetObject"], Resource = ["${aws_s3_bucket.project["source"].arn}/*", "${aws_s3_bucket.project["scripts"].arn}/*"] },
      { Effect = "Allow", Action = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"], Resource = "${aws_s3_bucket.project["lake"].arn}/*" },
      { Effect = "Allow", Action = ["lakeformation:GetDataAccess"], Resource = "*" }
    ]
  })
}
resource "aws_iam_role" "ml_data_lake_user" {
  name = "${var.project}-ml_data_lake_user"
  assume_role_policy = jsonencode({
    Version = "2012-10-17", Statement = [{ Effect = "Allow", Action = "sts:AssumeRole", Principal = { AWS = var.operator_arn } }]
  })
}
resource "aws_iam_role_policy" "ml_data_lake_user" {
  name = "athena-read-only"
  role = aws_iam_role.ml_data_lake_user.id
  policy = jsonencode({
    Version = "2012-10-17", Statement = [
      { Effect = "Allow", Action = ["athena:StartQueryExecution", "athena:GetQueryExecution", "athena:GetQueryResults", "athena:StopQueryExecution", "athena:GetWorkGroup"], Resource = aws_athena_workgroup.project["ml"].arn },
      { Effect = "Allow", Action = ["athena:GetDataCatalog"], Resource = "arn:${data.aws_partition.current.partition}:athena:${var.region}:${local.account}:datacatalog/AwsDataCatalog" },
      { Effect = "Allow", Action = ["glue:GetDatabase", "glue:GetDatabases", "glue:GetTable", "glue:GetTables", "glue:GetPartitions", "glue:GetPartition", "glue:BatchGetPartition"], Resource = ["arn:${data.aws_partition.current.partition}:glue:${var.region}:${local.account}:catalog", "arn:${data.aws_partition.current.partition}:glue:${var.region}:${local.account}:database/${local.presentation_db}", "arn:${data.aws_partition.current.partition}:glue:${var.region}:${local.account}:table/${local.presentation_db}/*", "arn:${data.aws_partition.current.partition}:glue:${var.region}:${local.account}:database/default"] },
      { Effect = "Allow", Action = ["lakeformation:GetDataAccess"], Resource = "*" },
      { Effect = "Allow", Action = ["s3:GetBucketLocation", "s3:ListBucket", "s3:ListBucketMultipartUploads"], Resource = aws_s3_bucket.project["results"].arn },
      { Effect = "Allow", Action = ["s3:GetObject", "s3:PutObject", "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"], Resource = "${aws_s3_bucket.project["results"].arn}/athena/ml/*" }
    ]
  })
}
