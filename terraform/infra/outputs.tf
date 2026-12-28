output "raw_bucket_name" {
  description = "Destination bucket for bronze Parquet files."
  value       = aws_s3_bucket.raw.bucket
}
