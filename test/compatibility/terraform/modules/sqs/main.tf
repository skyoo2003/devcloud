resource "aws_sqs_queue" "d" { name = "tf-dlq" }
resource "aws_sqs_queue" "q" {
  name                       = "tf-q"
  visibility_timeout_seconds = 45
  redrive_policy             = jsonencode({ deadLetterTargetArn = "arn:aws:sqs:us-east-1:000000000000:tf-dlq", maxReceiveCount = 3 })
  tags                       = { a = "b" }
}
