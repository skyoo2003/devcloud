# Terraform

CI runs `terraform apply`, then `terraform plan -detailed-exitcode`, then
`terraform destroy` against DevCloud on every push. A resource is supported if all
three succeed and the plan in between finds no difference.

## Setup

Set `AWS_ENDPOINT_URL=http://localhost:4747` and use dummy credentials:

```hcl
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  s3_use_path_style           = true
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
}
```

CI pins Terraform 1.16.4 and `hashicorp/aws` 6.66.0. Other versions are not tested.

## Supported resources

Only the arguments in the
[test configurations](../test/compatibility/terraform/modules) are tested. Another
argument of the same resource can still show a difference in the next plan.

| Service | Resources |
|---|---|
| Cognito | `aws_cognito_user_pool`, `aws_cognito_user_pool_client` |
| DynamoDB | `aws_dynamodb_table` |
| ECR | `aws_ecr_repository` |
| ECS | `aws_ecs_cluster`, `aws_ecs_task_definition` |
| EventBridge | `aws_cloudwatch_event_bus`, `aws_cloudwatch_event_rule`, `aws_cloudwatch_event_target` |
| HTTP API | `aws_apigatewayv2_api`, `aws_apigatewayv2_stage` |
| IAM | `aws_iam_instance_profile`, `aws_iam_policy`, `aws_iam_role`, `aws_iam_role_policy`, `aws_iam_role_policy_attachment`, `aws_iam_user` |
| Kinesis | `aws_kinesis_stream` |
| KMS | `aws_kms_alias`, `aws_kms_key` |
| Lambda | `aws_lambda_event_source_mapping`, `aws_lambda_function`, `aws_lambda_permission` |
| CloudWatch Logs | `aws_cloudwatch_log_group` |
| S3 | `aws_s3_bucket`, `aws_s3_bucket_lifecycle_configuration`, `aws_s3_bucket_public_access_block`, `aws_s3_bucket_server_side_encryption_configuration`, `aws_s3_bucket_versioning`, `aws_s3_object` |
| Secrets Manager | `aws_secretsmanager_secret`, `aws_secretsmanager_secret_version` |
| SNS | `aws_sns_topic`, `aws_sns_topic_subscription` |
| SQS | `aws_sqs_queue` |
| SSM | `aws_ssm_parameter` |
| Step Functions | `aws_sfn_state_machine` |

Supported means that Terraform can manage the resource. It does not mean that
DevCloud acts on every setting. For example, lifecycle rules, encryption and key
rotation are stored only.

## Known to fail

These were tried and do not work yet: VPC, EC2 instances, load balancers, RDS,
Route 53 zones, CloudFormation stacks, REST APIs (`aws_api_gateway_*`), and
CloudWatch alarms. Resources in neither list are untested.

## Adding a resource

Add a directory with a `main.tf` under `test/compatibility/terraform/modules` and
the resource to the table above. A test compares the two. All modules share one
server, so give each resource a name that no other module uses.
