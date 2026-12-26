resource "aws_sns_topic" "t" { name = "tf-t" }
resource "aws_sqs_queue" "q" { name = "tf-snsq" }
resource "aws_sns_topic_subscription" "s" {
  topic_arn = aws_sns_topic.t.arn
  protocol  = "sqs"
  endpoint  = aws_sqs_queue.q.arn
}
