# GCP

A user points a Google Cloud client at DevCloud and stores objects, keeps versioned secrets and passes Pub/Sub messages.

## Sub-features

- `gcs-roundtrip` creates a bucket, then uploads and downloads an object.
- `gcp-secrets` creates a secret, adds a version and reads it.
- `gcp-pubsub` publishes, pulls and acknowledges a message.

## How to get to it (user POV)

- Google Cloud Storage SDK with `STORAGE_EMULATOR_HOST=http://127.0.0.1:4747`.
- REST calls to port 4747 with a bearer token.
- The `gcloud` CLI with endpoint overrides.

## Driving it with ctl

Preconditions:

- The baseline in [README.md](./README.md).

- **Create a bucket.** Run `FEATURE=gcs-roundtrip ctl gcp '/storage/v1/b?project=verify' -H 'Content-Type: application/json' -d '{"name":"verify-gcs"}'`. `HTTP 200` and `kind` is `storage#bucket`.
- **Upload.** Run `FEATURE=gcs-roundtrip ctl gcp '/upload/storage/v1/b/verify-gcs/o?uploadType=media&name=a.txt&project=verify' -H 'Content-Type: text/plain' -d hello-gcs`. `HTTP 200` and `size` is `"9"`.
- **Download.** Run `FEATURE=gcs-roundtrip ctl gcp '/storage/v1/b/verify-gcs/o/a.txt?alt=media&project=verify'`. The body is `hello-gcs`.
- **Create a secret.** Run `FEATURE=gcp-secrets ctl gcp '/v1/projects/verify/secrets?secretId=verify-secret' -H 'Content-Type: application/json' -d '{}'`. `HTTP 200`.
- **Add a version.** Run `FEATURE=gcp-secrets ctl gcp '/v1/projects/verify/secrets/verify-secret:addVersion' -H 'Content-Type: application/json' -d '{"payload":{"data":"aGVsbG8="}}'`. `name` ends in `/versions/1` and `state` is `ENABLED`.
- **Read it.** Run `FEATURE=gcp-secrets ctl gcp '/v1/projects/verify/secrets/verify-secret/versions/latest:access'`. `payload.data` is `aGVsbG8=`.
- **Create a topic.** Run `FEATURE=gcp-pubsub ctl gcp /v1/projects/verify/topics/verify-topic -X PUT -H 'Content-Type: application/json' -d '{}'`. `HTTP 200`.
- **Subscribe.** Run `FEATURE=gcp-pubsub ctl gcp /v1/projects/verify/subscriptions/verify-sub -X PUT -H 'Content-Type: application/json' -d '{"topic":"projects/verify/topics/verify-topic"}'`. `HTTP 200`.
- **Publish.** Run `FEATURE=gcp-pubsub ctl gcp /v1/projects/verify/topics/verify-topic:publish -H 'Content-Type: application/json' -d '{"messages":[{"data":"aGVsbG8="}]}'`. One entry in `messageIds`.
- **Pull and acknowledge.** Run `A=$(FEATURE=gcp-pubsub ctl gcp /v1/projects/verify/subscriptions/verify-sub:pull -H 'Content-Type: application/json' -d '{"maxMessages":1}' | sed -n 's/.*"ackId":"\([^"]*\)".*"data":"aGVsbG8=".*/\1/p') && test -n "$A" && FEATURE=gcp-pubsub ctl gcp /v1/projects/verify/subscriptions/verify-sub:acknowledge -H 'Content-Type: application/json' -d "{\"ackIds\":[\"$A\"]}"`. `HTTP 200`, so the pulled data matched.

## Gotchas

- Subscribe before publishing; a subscription only gets messages published after it exists.
- Secret Manager and Pub/Sub are in memory: a restart loses them. Cloud Storage persists.
- The SDK and `gcloud` entry points are not driven here. Report them as skipped.
