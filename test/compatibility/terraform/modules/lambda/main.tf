resource "aws_iam_role" "r" {
  name               = "tf-role-lam"
  assume_role_policy = jsonencode({ Version = "2012-10-17", Statement = [{ Effect = "Allow", Principal = { Service = "lambda.amazonaws.com" }, Action = "sts:AssumeRole" }] })
}
resource "aws_lambda_function" "f" {
  function_name    = "tf-f"
  role             = aws_iam_role.r.arn
  handler          = "f.handler"
  runtime          = "python3.12"
  filename         = "function.zip"
  source_code_hash = filebase64sha256("function.zip")
  environment { variables = { A = "1" } }
}
resource "aws_lambda_permission" "p" {
  statement_id  = "s"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.f.function_name
  principal     = "events.amazonaws.com"
}
resource "aws_sqs_queue" "q" { name = "tf-esm" }
resource "aws_lambda_event_source_mapping" "m" {
  event_source_arn = aws_sqs_queue.q.arn
  function_name    = aws_lambda_function.f.arn
}
