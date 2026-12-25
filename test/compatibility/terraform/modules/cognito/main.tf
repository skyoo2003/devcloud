resource "aws_cognito_user_pool" "p" { name = "tf-p" }
resource "aws_cognito_user_pool_client" "c" {
  name         = "c"
  user_pool_id = aws_cognito_user_pool.p.id
}
