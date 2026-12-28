output "state_bucket_name" {
  description = "S3 bucket used by the infrastructure backend."
  value       = aws_s3_bucket.tf_state.bucket
}
