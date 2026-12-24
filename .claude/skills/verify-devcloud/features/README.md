# DevCloud verification map

This directory is the maintained source for verifying the user-facing behaviour of DevCloud. Read this index, then use the matching feature file as the recipe.

## Baseline preconditions

- `ctl` is defined as shown in [SKILL.md](../SKILL.md), and the working directory is the repo root.
- `ctl launch` succeeded for this `RUN_ID` and `ctl doctor` exits 0.
- The data dir is empty. If an earlier recipe ran, use `ctl clean && ctl launch`.
- Never drive an instance that this run did not start.

## Driving conventions

- Commands are literal bash. Run each file's bullets in order; later bullets use what earlier ones made.
- Set `FEATURE=<sub-feature id>` on each command so the evidence file is named after it.
- Every `ctl http` and `ctl gcp` call ends with a line `HTTP <status>`.

## Proof and skip reporting

- Capture the action and a separate read of the resulting state.
- Report an unreachable path with the attempted command and the unmet precondition.
- Do not report a skipped entry point as verified through a different one.

## Feature entry contract

Each file has an H1, one paragraph, and exactly four H2s in this order: `Sub-features`, `How to get to it (user POV)`, `Driving it with ctl`, `Gotchas`. Each driving bullet pairs an action with one exact command and the observable result. Keep implementation details out.

## Features

- [AWS core services](./aws-core.md) covers S3, SQS, DynamoDB and STS through the aws CLI.
- [Azure](./azure.md) covers Blob Storage through the SDK and Key Vault over REST.
- [GCP](./gcp.md) covers Cloud Storage, Secret Manager and Pub/Sub over REST.
- [Lambda](./lambda.md) covers function management and real invocation.
- [Admin API and data lifecycle](./admin-and-data.md) covers inventory, logs, restart persistence and both resets.

Not mapped yet: Azure Queue, Table, Cosmos DB and App Configuration; cross-service triggers; Terraform; the Docker image; and the other AWS services.
