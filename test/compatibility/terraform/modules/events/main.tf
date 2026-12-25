resource "aws_cloudwatch_event_rule" "r" {
  name                = "tf-r"
  schedule_expression = "rate(5 minutes)"
}
resource "aws_sqs_queue" "q" { name = "tf-evq" }
resource "aws_cloudwatch_event_target" "t" {
  rule = aws_cloudwatch_event_rule.r.name
  arn  = aws_sqs_queue.q.arn
}
resource "aws_cloudwatch_event_bus" "b" { name = "tf-bus" }
