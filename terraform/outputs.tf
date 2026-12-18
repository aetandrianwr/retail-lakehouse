output "project_config" {
  value = {
    project                 = var.project
    region                  = var.region
    account_id              = local.account
    operator_arn            = var.operator_arn
    glue_role_arn           = aws_iam_role.glue.arn
    ml_arn                  = aws_iam_role.ml_data_lake_user.arn
    lake_bucket             = aws_s3_bucket.project["lake"].id
    source_bucket           = aws_s3_bucket.project["source"].id
    scripts_bucket          = aws_s3_bucket.project["scripts"].id
    ml_results_bucket       = aws_s3_bucket.project["results"].id
    curated_database        = local.curated_db
    presentation_database   = local.presentation_db
    engineering_workgroup   = aws_athena_workgroup.project["engineering"].name
    ml_workgroup            = aws_athena_workgroup.project["ml"].name
    jobs                    = { for key, job in aws_glue_job.pipeline : key => job.name }
  }
}
