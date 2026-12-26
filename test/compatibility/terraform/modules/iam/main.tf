resource "aws_iam_role" "r" {
  name               = "tf-role-iam"
  assume_role_policy = jsonencode({ Version = "2012-10-17", Statement = [{ Effect = "Allow", Principal = { Service = "lambda.amazonaws.com" }, Action = "sts:AssumeRole" }] })
}
resource "aws_iam_policy" "p" {
  name   = "tf-p"
  policy = jsonencode({ Version = "2012-10-17", Statement = [{ Effect = "Allow", Action = "s3:GetObject", Resource = "*" }] })
}
resource "aws_iam_role_policy_attachment" "a" {
  role       = aws_iam_role.r.name
  policy_arn = aws_iam_policy.p.arn
}
resource "aws_iam_role_policy" "i" {
  name   = "inl"
  role   = aws_iam_role.r.id
  policy = aws_iam_policy.p.policy
}
resource "aws_iam_instance_profile" "ip" {
  name = "tf-ip"
  role = aws_iam_role.r.name
}
resource "aws_iam_user" "u" { name = "tf-u" }
