# Evaluation against AWS

AWS publishes the
[AWS Emulator Evaluation Suite](https://github.com/aws/aws-emulator-evaluation-suite),
a set of requests with the answers AWS gave. CI replays part of it against DevCloud
and counts the steps whose answer matches. Unlike the tiers in
[coverage.md](coverage.md), this measure was not chosen by DevCloud.

<!-- results -->
| Service | Steps that match AWS | Share |
|---|---|---|
| apigateway | 3 of 242 | 1% |
| cloudformation | 3 of 33 | 9% |
| dynamodb | 144 of 296 | 49% |
| events | 110 of 187 | 59% |
| iam | 83 of 189 | 44% |
| kms | 43 of 155 | 28% |
| lambda | 31 of 194 | 16% |
| logs | 73 of 178 | 41% |
| s3 | 170 of 408 | 42% |
| secretsmanager | 38 of 214 | 18% |
| sns | 78 of 207 | 38% |
| sqs | 100 of 238 | 42% |
| stepfunctions | 101 of 231 | 44% |
| sts | 32 of 121 | 26% |
| **all** | 1,009 of 2,893 | 35% |
<!-- /results -->

## How to read it

- **It is stricter than most apps.** A step fails for a missing optional field, and
  a step that needs an earlier failed step fails with it.
- **It is a sample.** CI runs 25 recorded tests for each of these 14 services. Other
  services are not measured. The suite covers some features better than others, so
  do not rank services by their share.
- **It does not test everything.** The recorded tests seldom check asynchronous
  results, such as whether an event reaches its target.
- **Compare numbers only for the same suite version.** CI pins the suite and uses
  the same tests every time.

## In CI

Each test runs on a fresh server. The job fails if a service matches fewer steps than
in [baseline.json](../test/evaluation/baseline.json). The share does not have to rise.

To run it, or to record a better result with `--update`:

```bash
git clone https://github.com/aws/aws-emulator-evaluation-suite /tmp/suite
git -C /tmp/suite checkout f50b34c641b6bf6672ece25e44e6ac269475d276
CGO_ENABLED=0 go build -o dist/devcloud ./cmd/devcloud
uv run --project /tmp/suite python test/evaluation/run.py /tmp/suite dist/devcloud
```

A change that lowers a count on purpose must commit the new baseline and say why.
