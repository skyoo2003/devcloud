resource "aws_ssm_parameter" "s" {
  name  = "/tf/s"
  type  = "SecureString"
  value = "v"
}
