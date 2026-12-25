# Lambda

A user uploads a function ZIP and invokes it; the handler really runs, in an AWS runtime container, and its result comes back.

## Sub-features

- `lambda-manage` creates, reads and deletes a function. Needs no container daemon.
- `lambda-invoke` runs the handler and returns its payload. Needs a container daemon.

## How to get to it (user POV)

- `aws lambda create-function` and `aws lambda invoke` with the endpoint overridden.
- An AWS SDK Lambda client.
- An SQS or DynamoDB Streams event source mapping.

## Driving it with ctl

Preconditions:

- The baseline in [README.md](./README.md).
- For `lambda-invoke`: `docker info` exits 0, and `docker image inspect public.ecr.aws/lambda/python:3.12` exits 0. If the image is missing, DevCloud pulls it (hundreds of MB): ask the user first.

- **Package a handler.** Run `mkdir -p /tmp/devcloud-verify-fn && printf 'def handler(event, context):\n    return {"executed": True, "input": event}\n' > /tmp/devcloud-verify-fn/index.py && (cd /tmp/devcloud-verify-fn && zip -q fn.zip index.py)`. Exits 0.
- **Create the function.** Run `FEATURE=lambda-manage ctl aws lambda create-function --function-name verify-fn --runtime python3.12 --handler index.handler --role arn:aws:iam::000000000000:role/test --zip-file fileb:///tmp/devcloud-verify-fn/fn.zip`. `FunctionArn` ends in `:function:verify-fn`.
- **Read it back.** Run `FEATURE=lambda-manage ctl aws lambda get-function --function-name verify-fn`. `Configuration.Handler` is `index.handler`.
- **Invoke.** Run `FEATURE=lambda-invoke ctl aws lambda invoke --function-name verify-fn --cli-binary-format raw-in-base64-out --payload '{"k":"v"}' /dev/stdout`. The output contains `"executed": true` and the input, and no `FunctionError`.
- **Delete it.** Run `FEATURE=lambda-manage ctl aws lambda delete-function --function-name verify-fn`. Exits 0.
- **Confirm it is gone.** Run `! FEATURE=lambda-manage ctl aws lambda get-function --function-name verify-fn`. The CLI reports `ResourceNotFoundException`.
- **Remove scratch.** Run `rm -r /tmp/devcloud-verify-fn`. Exits 0.

## Gotchas

- With no container daemon, invoke fails with `ServiceException ... lambda Docker runtime unavailable`. `docs/services/lambda.md` describes a process-sandbox fallback, but invoke did not use one when this was written (2026-12-24). Report `lambda-invoke` as not verified; do not count `lambda-manage` as proof of it.
- When this map was written no daemon was running, so the successful invoke output above comes from `test/compatibility/test_lambda_runtime.py`, not from an observed run.
- Only Python 3.8 to 3.15 and Node.js 18 to 26 handlers run. Other AWS runtimes can be created but not invoked.
- The event source mapping entry point is not driven here. Report it as skipped.
