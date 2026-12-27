# Configuration

Configuration is optional. With no flags, DevCloud enables every registered service on port 4747 and stores state under `./data/<service>/` for AWS and `./data/<provider>/<service>/` for Azure and GCP. Defaults are compiled into the binary from `internal/config/default.yaml`.

Configuration precedence follows this order: **environment variables override YAML, which overrides embedded defaults**:

1. `--config <path>`: explicit configuration file path
2. `./devcloud.yaml` in the working directory: auto-detected if present
3. Embedded defaults

## Environment Variables

| Variable | Overrides | Description |
|----------|-----------|-------------|
| `DEVCLOUD_PORT` | `server.port` | HTTP server listening port (default: 4747) |
| `DEVCLOUD_SERVICES` | `services.*.enabled` | Comma-separated list of AWS services, or a tier shortcut |
| `DEVCLOUD_DATA_DIR` | `services.*.data_dir` | Base data directory for persistent services |
| `CONTAINER_RUNTIME` | workload engine | OCI container executable (`podman`, `docker`, `nerdctl`) |
| `DEVCLOUD_LAMBDA_NETWORK` | lambda runtime | Container network for invoked Lambda handlers |
| `DEVCLOUD_LAMBDA_ENDPOINT_URL` | lambda runtime | DevCloud address given to AWS SDKs in Lambda handlers (default: `http://host.docker.internal:<port>`) |

### `DEVCLOUD_SERVICES`

When set, it selects the AWS services that run: only the listed ones start, regardless of YAML `enabled` settings. If unset, each service uses its YAML `enabled` value.

The variable does not affect Azure and GCP services, or the [`identity`](services/federated-identity.md) service, which stores no data. To turn the Azure and GCP services off, add an empty block for each provider to the configuration file:

```yaml
providers:
  azure:
    services: {}
  gcp:
    services: {}
```

| Token | Expands to |
|-------|------------|
| `tier1` | Core services: s3, sqs, dynamodb, iam, sts, lambda, sns, kms, secretsmanager, ssm, cloudwatchlogs, cloudwatch, eventbridge, ec2, ecs, ecr, route53, acm |
| `tier2` | Extended services: cognitoidentityprovider, cognitoidentity, elasticloadbalancingv2, ebs, efs, sfn, apigateway, apigatewayv2, kinesis, firehose, ses, sesv2, rds, cloudformation |
| `tier3` | Analytics and platform: elasticache, cloudfront, wafv2, glue, athena, organizations, cloudtrail, eks, autoscaling, appsync, emr, batch |
| `all` | Disables the env-var filter: the `services` block decides |

Examples:

```bash
DEVCLOUD_SERVICES=s3,sqs ./dist/devcloud
DEVCLOUD_SERVICES=tier1 ./dist/devcloud
DEVCLOUD_SERVICES=tier1,kinesis,firehose ./dist/devcloud
docker run -p 4747:4747 -e DEVCLOUD_SERVICES=tier1 ghcr.io/skyoo2003/devcloud:latest
```

### `DEVCLOUD_DATA_DIR`

Every persistent service places its database and assets under `<DEVCLOUD_DATA_DIR>/<service>`, or `<DEVCLOUD_DATA_DIR>/<provider>/<service>` for Azure and GCP. This is useful in CI pipelines requiring isolated ephemeral storage directories.

Data survives a restart or a crash of DevCloud, except what a service keeps only in memory: SQS queues and messages, Kinesis and DynamoDB Streams records, and everything in Azure Queue Storage, Key Vault and App Configuration, and in GCP Secret Manager and Pub/Sub. A Kinesis stream keeps its settings and shards, also the closed ones until the retention period ends, but every shard is empty after a restart. After a power failure or an operating system crash, the most recent writes can be missing.

```bash
DEVCLOUD_DATA_DIR=/tmp/devcloud-local ./dist/devcloud

docker run -p 4747:4747 \
  -e DEVCLOUD_DATA_DIR=/app/data \
  -v $(pwd)/devcloud-data:/app/data \
  ghcr.io/skyoo2003/devcloud:latest
```

### `DEVCLOUD_PORT`

```bash
DEVCLOUD_PORT=8080 ./dist/devcloud
docker run -p 8080:8080 -e DEVCLOUD_PORT=8080 ghcr.io/skyoo2003/devcloud:latest
```

## Configuration File

```yaml
server:
  port: 4747

# Optional: Top-level services block (AWS)
services:
  s3:
    enabled: true
    data_dir: ./data/s3
  sqs:
    enabled: true
  dynamodb:
    enabled: true

# Multi-provider namespaces
providers:
  azure:
    services:
      blob:
        enabled: true
        data_dir: ./data/azure/blob
      azurequeue:
        enabled: true
        data_dir: ./data/azure/azurequeue
      azuretable:
        enabled: true
        data_dir: ./data/azure/azuretable
      cosmosdb:
        enabled: true
        data_dir: ./data/azure/cosmosdb
      azurekeyvault:
        enabled: true
      azureappconfig:
        enabled: true
  gcp:
    services:
      gcs:
        enabled: true
        data_dir: ./data/gcp/gcs
      gcpsecrets:
        enabled: true
      gcppubsub:
        enabled: true

admin:
  enabled: false

logging:
  level: info
  format: text
```

| Key | Default | Description |
|-----|---------|-------------|
| `server.port` | `4747` | HTTP server port |
| `services.<name>.enabled` | `false` | Required per entry when the `services` block is explicitly present. |
| `services.<name>.data_dir` | `./data/<name>` | Data directory for persistent storage. For Azure and GCP, the default is `./data/<provider>/<name>`. |
| `storage.data_dir` | `./data` | Directory holding shared DevCloud state and generic CRUD database |
| `admin.enabled` | `false` | Serves the admin REST API at `/devcloud/api/*` |
| `logging.level` | `info` | Logging verbosity: `debug`, `info`, `warn`, `error` |
| `logging.format` | `text` | Log output formatting: `text` or `json` |

The `services` block is optional: omit it to start all registered services automatically.

## Provider Namespacing

DevCloud supports multi-provider configurations under the `providers` map:

- `providers.aws.services`: AWS services. If top-level `services` is also specified, `providers.aws.services` takes precedence.
- `providers.azure.services`: Azure services (`blob`, `azurequeue`, `azuretable`, `cosmosdb`, `azurekeyvault`, `azureappconfig`).
- `providers.gcp.services`: GCP services (`gcs`, `gcpsecrets`, `gcppubsub`).

Data directories for providers are isolated under their respective paths to prevent naming collisions.

## Data Directories

Generic resource fallback persists state in SQLite at `<storage.data_dir>/devcloud.db` (default: `./data/devcloud.db`).

To perform a full reset of all local state, run `devcloud --reset-data` before starting the server, or send `DELETE /devcloud/api/data` while the admin API is enabled.

A reset deletes `devcloud.db` and the directory of each configured service. It leaves any other file in the data directory. It refuses to run if a service directory contains the data directory, the working directory, or your home directory.

Only one DevCloud process can use a data directory at a time. A second server, or `--reset-data` while a server is running, exits with an error. DevCloud holds this lock on `<storage.data_dir>/devcloud.lock`, so it does not cover a service whose `data_dir` is outside `storage.data_dir`.

A reset over HTTP waits up to 10 seconds for requests in progress. If they do not finish, or if a file cannot be deleted, it returns 500, logs the reason, and DevCloud keeps serving. Send the request again after you remove the cause.

## Shutdown

On `SIGTERM` or `SIGINT`, DevCloud stops accepting connections and waits up to 15 seconds for requests in progress. It then gives services 5 seconds to clean up. `docker stop` kills a container after 10 seconds by default, so use `docker stop -t 25` if you send large or slow uploads. A second signal exits at once.

| Service | Default `data_dir` | Backend | Contents |
|---------|-------------------|---------|----------|
| S3 | `./data/s3` | Filesystem + SQLite | Object payloads (`_objects/`), `meta.db` |
| DynamoDB | `./data/dynamodb` | SQLite | `dynamodb.db` (tables, items, TTL, tags) |
| IAM | `./data/iam` | SQLite | `iam.db` (users, roles, access keys) |
| STS | `./data/sts` | Shared with IAM | Stored in IAM database |
| Lambda | `./data/lambda` | SQLite + Filesystem | `lambda.db`, code archives |
| SQS | none | In-memory | Queue state and message buffers |
| Azure Blob | `./data/azure/blob` | Filesystem | Container metadata, block blobs |
| Azure Table | `./data/azure/azuretable` | SQLite | OData tables and entity records |
| Azure Cosmos | `./data/azure/cosmosdb` | SQLite | Databases, collections, documents |
| GCS | `./data/gcp/gcs` | Filesystem | Bucket metadata, object payloads |

## Workload and Container Networking

`DEVCLOUD_LAMBDA_NETWORK` selects the container network for Lambda functions. AWS SDKs in a handler call DevCloud through `AWS_ENDPOINT_URL`. If the default address does not reach DevCloud, set `DEVCLOUD_LAMBDA_ENDPOINT_URL`. See [Lambda network configuration](services/lambda.md#network-configuration).
