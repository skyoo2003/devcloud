resource "aws_kinesis_stream" "s" {
  name        = "tf-k"
  shard_count = 1
}
