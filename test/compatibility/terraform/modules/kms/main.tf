resource "aws_kms_key" "k" {
  description         = "d"
  enable_key_rotation = true
}
resource "aws_kms_alias" "a" {
  name          = "alias/tf"
  target_key_id = aws_kms_key.k.key_id
}
