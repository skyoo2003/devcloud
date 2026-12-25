resource "aws_apigatewayv2_api" "a" {
  name          = "tf-h"
  protocol_type = "HTTP"
}
resource "aws_apigatewayv2_stage" "s" {
  api_id      = aws_apigatewayv2_api.a.id
  name        = "$default"
  auto_deploy = true
}
