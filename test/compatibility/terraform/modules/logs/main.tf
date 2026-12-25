resource "aws_cloudwatch_log_group" "g" {
  name              = "/tf/g"
  retention_in_days = 7
  tags              = { a = "b" }
}
