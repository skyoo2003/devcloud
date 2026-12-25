resource "aws_secretsmanager_secret" "s" {
  name                    = "tf-s"
  recovery_window_in_days = 0
}
resource "aws_secretsmanager_secret_version" "v" {
  secret_id     = aws_secretsmanager_secret.s.id
  secret_string = "x"
}
