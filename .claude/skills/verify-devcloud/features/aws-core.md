# AWS core services

A user points the aws CLI or an AWS SDK at DevCloud and stores objects, passes messages and writes table items as they would on AWS.

## Sub-features

- `s3-roundtrip` creates a bucket, uploads, downloads and deletes an object.
- `sqs-roundtrip` sends, receives and deletes a message.
- `dynamodb-roundtrip` creates a table, then writes and reads an item.
- `sts-identity` returns the local account identity.

## How to get to it (user POV)

- `aws --endpoint-url http://localhost:4747 ...` with any credentials.
- An AWS SDK, such as boto3, with `endpoint_url` set.
- Terraform with the endpoint overridden.

## Driving it with ctl

Preconditions:

- The baseline in [README.md](./README.md).

- **Identity.** Run `FEATURE=sts-identity ctl aws sts get-caller-identity`. `Account` is `000000000000`.
- **Create a bucket.** Run `FEATURE=s3-roundtrip ctl aws s3 mb s3://verify-bucket`. Prints `make_bucket: verify-bucket`.
- **Upload.** Run `FEATURE=s3-roundtrip ctl aws s3 cp README.md s3://verify-bucket/docs/readme.md`. Prints `upload:`.
- **Read back.** Run `FEATURE=s3-roundtrip ctl aws s3 cp s3://verify-bucket/docs/readme.md - | cmp README.md -`. `cmp` prints nothing and exits 0.
- **Stored on disk.** Run `FEATURE=s3-roundtrip ctl files s3`. Lists the object's file and the metadata database.
- **Delete the object.** Run `FEATURE=s3-roundtrip ctl aws s3 rm s3://verify-bucket/docs/readme.md`. Prints `delete:`.
- **Confirm it is gone.** Run `! FEATURE=s3-roundtrip ctl aws s3api head-object --bucket verify-bucket --key docs/readme.md`. The CLI reports `404`.
- **Create a queue.** Run `FEATURE=sqs-roundtrip ctl aws sqs create-queue --queue-name verify-queue`. `QueueUrl` ends in `/000000000000/verify-queue`.
- **Send.** Run `FEATURE=sqs-roundtrip ctl aws sqs send-message --queue-url $(ctl url)/000000000000/verify-queue --message-body hello-sqs`. Returns a `MessageId`.
- **Receive and delete.** Run `H=$(FEATURE=sqs-roundtrip ctl aws sqs receive-message --queue-url $(ctl url)/000000000000/verify-queue --query "Messages[?Body=='hello-sqs']|[0].ReceiptHandle" --output text) && test "$H" != None && FEATURE=sqs-roundtrip ctl aws sqs delete-message --queue-url $(ctl url)/000000000000/verify-queue --receipt-handle "$H"`. Exits 0, so the body matched.
- **Queue is empty.** Run `FEATURE=sqs-roundtrip ctl aws sqs get-queue-attributes --queue-url $(ctl url)/000000000000/verify-queue --attribute-names All`. `ApproximateNumberOfMessages` and `ApproximateNumberOfMessagesNotVisible` are `"0"`.
- **Create a table.** Run `FEATURE=dynamodb-roundtrip ctl aws dynamodb create-table --table-name verify-table --attribute-definitions AttributeName=id,AttributeType=S --key-schema AttributeName=id,KeyType=HASH --billing-mode PAY_PER_REQUEST`. Returns a `TableDescription`.
- **Write an item.** Run `FEATURE=dynamodb-roundtrip ctl aws dynamodb put-item --table-name verify-table --item '{"id":{"S":"1"},"v":{"S":"hello-ddb"}}'`. Exits 0.
- **Read it back.** Run `FEATURE=dynamodb-roundtrip ctl aws dynamodb get-item --table-name verify-table --key '{"id":{"S":"1"}}'`. `Item.v.S` is `hello-ddb`.

## Gotchas

- **Known failure (2026-12-24, commit a935d65): `Read back` fails.** `aws s3 cp` uploads with `aws-chunked` framing and DevCloud stores the framing as part of the object, so the download differs and the stored size is wrong. `aws s3api put-object` and `AWS_REQUEST_CHECKSUM_CALCULATION=when_required` are not affected. Report the failure; do not switch to those to make it pass. Delete this entry once `Read back` passes.
- SDK and Terraform entry points are not driven here. `test/compatibility` covers them; say so if you skip them.
- SQS returns queue URLs on `localhost`, not `127.0.0.1`. Both reach the same server.
- A received SQS message stays hidden until its visibility timeout, so an empty second receive does not prove deletion. Check both counters.
- A request DevCloud cannot classify is treated as S3, so a wrong path can return an S3 XML error for a service that has nothing to do with S3.
