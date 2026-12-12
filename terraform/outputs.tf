output "bucket_name" {
  value = aws_s3_bucket.events.id
}

output "region" {
  value = var.region
}

output "prefix" {
  value = var.prefix
}

output "runtime_role_arn" {
  value = aws_iam_role.airflow.arn
}
