resource "aws_iam_user" "airbyte" {
  name = "cdebites-airbyte"
}

resource "aws_iam_policy" "airbyte_raw_write" {
  name = "cdebites-airbyte-raw-write"
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["s3:ListBucket", "s3:GetBucketLocation", "s3:ListBucketMultipartUploads"]
        Resource = aws_s3_bucket.raw.arn
      },
      {
        Effect   = "Allow"
        Action   = ["s3:PutObject", "s3:GetObject", "s3:DeleteObject", "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"]
        Resource = "${aws_s3_bucket.raw.arn}/*"
      }
    ]
  })
}

resource "aws_iam_user_policy_attachment" "airbyte_raw_write" {
  user       = aws_iam_user.airbyte.name
  policy_arn = aws_iam_policy.airbyte_raw_write.arn
}