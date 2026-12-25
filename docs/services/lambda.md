# Lambda

DevCloud stores function metadata in SQLite and function archives on disk. Function invocations execute in OCI containers through Docker, Podman, or nerdctl. Management APIs and control-plane calls run without requiring container engines.

## Workload Execution Engine

DevCloud executes Python 3.12 (`python3.12`) and Node.js 22 (`nodejs22.x`) handlers inside OCI containers. Invoking a function with any other runtime returns an error.

### Container Images

Pull the official AWS runtime images before invoking containerized handlers:

```bash
docker pull public.ecr.aws/lambda/python:3.12
docker pull public.ecr.aws/lambda/nodejs:22
```

### Runtime Selection

DevCloud uses the first of `podman`, `docker`, and `nerdctl` that it finds on `PATH`. Set `CONTAINER_RUNTIME` to choose one:

```bash
export CONTAINER_RUNTIME=podman
```

There is no fallback without a container engine. `internal/shared/workload` also contains WebAssembly and host process drivers, but Lambda does not call them.

### Network Configuration

`DEVCLOUD_LAMBDA_NETWORK` optionally selects a container network. Handlers can reach DevCloud using an endpoint passed in `Environment.Variables`:

- With a native Linux host: use `http://host.docker.internal:4747` (containers receive a `host-gateway` entry).
- When DevCloud runs inside a container: attach both containers to the same network and use the service name, such as `http://devcloud:4747`.
- For Colima on macOS: use `http://host.lima.internal:4747`.

Host AWS credentials are never inherited; defaults are `test`/`test` and region `us-east-1`. Explicit function environment variables override these defaults.

## Supported APIs

These 35 operations are hand-verified at the scope exercised by the compatibility test suite:

| Operation | Behaviour |
|---|---|
| Invoke | Actual handler result; RequestResponse, Event, DryRun and Tail logs |
| CreateFunction | ZIP archive and configuration including environment variables |
| ListFunctions / GetFunction / DeleteFunction | Function management lifecycle |
| UpdateFunctionCode / UpdateFunctionConfiguration | Code and configuration updates |
| PublishVersion / ListVersionsByFunction | Separate immutable ZIP and configuration snapshots |
| CreateAlias / GetAlias / UpdateAlias / DeleteAlias / ListAliases | Version references |
| CreateEventSourceMapping / GetEventSourceMapping / UpdateEventSourceMapping | SQS and DynamoDB Streams mappings and Enabled state |
| DeleteEventSourceMapping / ListEventSourceMappings | Mapping management lifecycle |
| AddPermission / GetPolicy / RemovePermission | Stored resource policies |
| TagResource / UntagResource / ListTags | Function tags |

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
