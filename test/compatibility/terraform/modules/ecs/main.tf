resource "aws_ecs_cluster" "c" { name = "tf-c" }
resource "aws_ecs_task_definition" "t" {
  family                = "tf-t"
  container_definitions = jsonencode([{ name = "a", image = "nginx", memory = 128, essential = true }])
}
