resource "aws_s3_bucket" "a" {
  bucket        = "tf-b2"
  force_destroy = true
  tags          = { a = "b" }
}
resource "aws_s3_bucket_versioning" "v" {
  bucket = aws_s3_bucket.a.id
  versioning_configuration { status = "Enabled" }
}
resource "aws_s3_bucket_public_access_block" "p" {
  bucket            = aws_s3_bucket.a.id
  block_public_acls = true
}
resource "aws_s3_object" "o" {
  bucket  = aws_s3_bucket.a.id
  key     = "k"
  content = "hi"
}
resource "aws_s3_bucket_server_side_encryption_configuration" "e" {
  bucket = aws_s3_bucket.a.id
  rule {
    apply_server_side_encryption_by_default { sse_algorithm = "AES256" }
  }
}
resource "aws_s3_bucket_lifecycle_configuration" "l" {
  bucket = aws_s3_bucket.a.id
  rule {
    id     = "x"
    status = "Enabled"
    filter {}
    expiration { days = 3 }
  }
}
