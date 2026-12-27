# Lambda

DevCloud stores function metadata in SQLite and function archives on disk. Function invocations execute in OCI containers through Docker, Podman, or nerdctl. Management APIs and control-plane calls run without requiring container engines.

## Workload Execution Engine

DevCloud runs these runtimes in the AWS base image of the same version, inside an OCI container:

- Python: `python3.8` to `python3.15`
- Node.js: `nodejs18.x`, `nodejs20.x`, `nodejs22.x`, `nodejs24.x`, `nodejs26.x`

`CreateFunction` also accepts the other runtimes that AWS accepts for new functions, such as `java21`, `dotnet10`, `ruby3.4`, `provided.al2023` and `nodejs16.x`, so that a template or a test that only creates the function keeps working. DevCloud cannot run them: `StateReason` says so, and every `Invoke`, including `Event` and `DryRun`, returns `InvalidParameterValueException`.

A runtime name that AWS does not accept is rejected with `InvalidParameterValueException`. This includes `go1.x`, `java8`, `provided`, `ruby2.7`, `nodejs14.x` and `python3.7`, which AWS closed to new functions. As on AWS, `UpdateFunctionConfiguration` still accepts those six. The lists follow the [Lambda runtimes](https://docs.aws.amazon.com/lambda/latest/dg/lambda-runtimes.html) and [runtime deprecation](https://docs.aws.amazon.com/lambda/latest/dg/runtime-support-policy.html) pages as of December 2026.

A function is ready at once: `CreateFunction`, `GetFunction`, `PublishVersion` and the update operations return `State: Active` and `LastUpdateStatus: Successful`.

### Container Images

Pull the official AWS runtime images before invoking containerized handlers:

```bash
docker pull public.ecr.aws/lambda/python:3.12
docker pull public.ecr.aws/lambda/nodejs:22
```

The image tag is the version in the runtime name. DevCloud pulls a missing image on the first invocation.

### Runtime Selection

DevCloud uses the first of `podman`, `docker`, and `nerdctl` that it finds on `PATH`. Set `CONTAINER_RUNTIME` to choose one:

```bash
export CONTAINER_RUNTIME=podman
```

There is no fallback without a container engine. `internal/shared/workload` also contains WebAssembly and host process drivers, but Lambda does not call them.

### Network Configuration

An AWS SDK in a handler calls DevCloud, not AWS, without any setup. DevCloud sets `AWS_ENDPOINT_URL` in the container to the first of these that is not empty:

1. `AWS_ENDPOINT_URL` in the function's own `Environment.Variables`
2. `DEVCLOUD_LAMBDA_ENDPOINT_URL` in the environment of the DevCloud server
3. `http://host.docker.internal:<DevCloud port>`

The third one works when DevCloud runs on the host with Docker Desktop, a current Colima, or Docker on Linux, and when DevCloud runs in a container that publishes the same port number, such as `-p 4747:4747`. Set `DEVCLOUD_LAMBDA_ENDPOINT_URL` in the other cases:

| Setup | Value |
|---|---|
| DevCloud in a container with another published port or, on Linux, a port published only on `127.0.0.1` | Set `DEVCLOUD_LAMBDA_NETWORK` to a network that DevCloud is on, and use its name there, such as `http://devcloud:4747` |
| An older Colima, where `host.docker.internal` is the virtual machine | `http://host.lima.internal:4747` |
| Podman or nerdctl, if `host.docker.internal` does not reach the host | The address of the host as containers see it |

If the address is wrong or blocked by a firewall, the SDK call fails with a connection error. It does not go to AWS. On Linux, a host firewall can block the Docker bridge; allow the DevCloud port from it.

`DEVCLOUD_LAMBDA_NETWORK` optionally selects the container network.

DevCloud serves S3 buckets by path, not by host name. In JavaScript, create the S3 client with `forcePathStyle: true`. boto3 needs no change.

These calls can still leave your machine:

- An SDK that ignores `AWS_ENDPOINT_URL`, such as AWS SDK for JavaScript v2. Pass `endpoint: process.env.AWS_ENDPOINT_URL` to each client.
- A function that sets `AWS_IGNORE_CONFIGURED_ENDPOINT_URLS`, or an endpoint in its own code.

Host AWS credentials are never inherited; defaults are `test`/`test` and region `us-east-1`. Explicit function environment variables override these defaults.

## Supported APIs

These are the main `hand-verified` operations. The [fidelity manifest](../fidelity-manifest.md) lists every operation and its tier.

| Operation | Behaviour |
|---|---|
| Invoke | Actual handler result; RequestResponse, Event, DryRun and Tail logs |
| CreateFunction | ZIP archive, inline or from DevCloud S3, and configuration including environment variables |
| ListFunctions / GetFunction / GetFunctionConfiguration | Functions, versions and aliases |
| DeleteFunction | The whole function, or only the version in `Qualifier` |
| UpdateFunctionCode / UpdateFunctionConfiguration | Code, inline or from DevCloud S3, and configuration updates |
| PublishVersion / ListVersionsByFunction | Separate immutable ZIP and configuration snapshots |
| CreateAlias / GetAlias / UpdateAlias / DeleteAlias / ListAliases | Version references |
| CreateEventSourceMapping / GetEventSourceMapping / UpdateEventSourceMapping | SQS and DynamoDB Streams mappings and Enabled state |
| DeleteEventSourceMapping / ListEventSourceMappings | Mapping management lifecycle |
| AddPermission / GetPolicy / RemovePermission | Stored resource policies |
| TagResource / UntagResource / ListTags | Function tags |

### Function code

`S3Bucket` and `S3Key` read the archive from DevCloud S3 when the request arrives. A missing bucket or key, a request without any code, and `S3ObjectVersion` return `InvalidParameterValueException`: DevCloud S3 keeps no object versions. Layers follow the same rules. `UpdateFunctionCode` with `DryRun` checks the source and changes nothing.

A function that was created from S3 with v1.8.0 or earlier has no code, because DevCloud ignored the S3 location. Run `UpdateFunctionCode` again to load it.

## boto3 Example

```python
import io
import zipfile
import boto3

client = boto3.client(
    "lambda",
    endpoint_url="http://localhost:4747",
    aws_access_key_id="test",
    aws_secret_access_key="test",
    region_name="us-east-1",
)

code = io.BytesIO()
with zipfile.ZipFile(code, "w") as archive:
    archive.writestr(
        "index.py",
        "def handler(event, context): return {'executed': True, 'input': event}",
    )

client.create_function(
    FunctionName="my-function",
    Runtime="python3.12",
    Handler="index.handler",
    Role="arn:aws:iam::000000000000:role/test",
    Code={"ZipFile": code.getvalue()},
)

response = client.invoke(
    FunctionName="my-function",
    Payload=b'{"key": "value"}',
)

print("Invoke response:", response["Payload"].read().decode())
```

## Asynchronous invocation

An invocation with `InvocationType=Event` returns 202 and goes into a queue. S3
notifications, EventBridge targets, and CloudWatch Logs subscription filters use
the same queue. DevCloud runs the queued events one at a time, in order.

The queue holds 64 events. When it is full, a new event is rejected with 429, and
the sending service logs a warning and drops it. The queue is in memory, so a
restart loses the events that have not run. DevCloud does not run a failed event
again, while AWS tries two more times.

## Event source mappings

DevCloud polls SQS queues and DynamoDB streams. It stores mappings for other sources, such as Kinesis, but does not poll them.

`FunctionResponseTypes: ["ReportBatchItemFailures"]` turns on partial batch responses, with the [conditions AWS documents](https://docs.aws.amazon.com/lambda/latest/dg/services-sqs-errorhandling.html). For SQS, only the messages in `batchItemFailures` stay in the queue. For a stream, DevCloud retries from the first failed record. A malformed response or an unknown identifier fails the whole batch.

DevCloud v1.8.0 and earlier did not store `FunctionResponseTypes`. Set it again on a mapping from those versions with `UpdateEventSourceMapping`.
