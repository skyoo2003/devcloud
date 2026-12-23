# Admin API and data lifecycle

An operator lists running services and their resources, reads recent requests, keeps data across restarts, and wipes it over HTTP or from the command line.

## Sub-features

- `admin-inventory` lists services, their resources and their fidelity tiers.
- `admin-logs` shows recent requests.
- `data-persist` keeps S3 and DynamoDB data across a restart.
- `reset-http` wipes data through the admin API.
- `reset-flag` wipes data with `devcloud --reset-data`.

## How to get to it (user POV)

- `GET /devcloud/api/services`, `/services/{id}/resources`, `/logs`, `/fidelity` and `/unrouted`, with `admin.enabled: true`.
- `DELETE /devcloud/api/data`.
- `devcloud --reset-data` in a terminal.
- Stop and start the server with the same data directory.

## Driving it with ctl

Preconditions:

- The baseline in [README.md](./README.md).

- **List services.** Run `FEATURE=admin-inventory ctl http /devcloud/api/services`. `HTTP 200`, and every entry has `"status":"active"`.
- **Make state.** Run `FEATURE=data-persist ctl aws s3 mb s3://verify-keep && FEATURE=data-persist ctl aws dynamodb create-table --table-name verify-keep --attribute-definitions AttributeName=id,AttributeType=S --key-schema AttributeName=id,KeyType=HASH --billing-mode PAY_PER_REQUEST`. Both exit 0.
- **See it in the inventory.** Run `FEATURE=admin-inventory ctl http /devcloud/api/services/s3/resources`. Contains a `bucket` named `verify-keep`.
- **Fidelity.** Run `FEATURE=admin-inventory ctl http '/devcloud/api/fidelity?service=s3'`. `counts` has a non-zero `hand-verified`.
- **Request log.** Run `FEATURE=admin-logs ctl http '/devcloud/api/logs?limit=5'`. Entries have `method`, `path` and `status`.
- **Restart.** Run `ctl restart`. Prints `ready`.
- **Bucket survived.** Run `FEATURE=data-persist ctl aws s3api head-bucket --bucket verify-keep`. Exits 0.
- **Table survived.** Run `FEATURE=data-persist ctl aws dynamodb describe-table --table-name verify-keep`. `TableName` is `verify-keep`.
- **Reset over HTTP.** Run `FEATURE=reset-http ctl http /devcloud/api/data -X DELETE`. `"reset":true` and `HTTP 200`.
- **Data is gone, server still works.** Run `! FEATURE=reset-http ctl aws s3api head-bucket --bucket verify-keep && FEATURE=reset-http ctl aws s3 mb s3://verify-again`. A `404`, then `make_bucket: verify-again`.
- **Reset with the flag.** Run `ctl stop && FEATURE=reset-flag ctl reset-flag && ctl start`. The log says `local DevCloud data reset`, then `ready`.
- **Data is gone.** Run `! FEATURE=reset-flag ctl aws s3api head-bucket --bucket verify-again`. A `404`.

## Gotchas

- Both resets delete everything in the configured data directory. Only run them through `ctl`: a bare `devcloud --reset-data` in the repo root deletes the user's `./data`.
- The admin API is off by default and then returns 404. `ctl launch` turns it on.
- SQS queues, Key Vault, GCP secrets and Pub/Sub are in memory, so they are gone after a restart. Do not use them to test persistence.
- Request logs do not include calls to the admin API itself, and their `service` field is only the first path segment. It says `s3` for any request to `/`, including SQS and DynamoDB.
