---
name: verify-devcloud
description: Launch a disposable DevCloud server (the local AWS/Azure/GCP emulator in this repo) and drive its HTTP API with the real aws CLI, the Azure SDK and curl, capturing evidence. Use to prove a change works in the running app, to reproduce a reported behaviour, or when asked to verify S3, SQS, DynamoDB, Lambda, Azure, GCP, admin API, persistence or reset behaviour.
---

# Verify DevCloud

DevCloud is one Go binary that serves AWS, Azure and GCP APIs on one HTTP port. Users touch it with cloud CLIs and SDKs; there is no web UI. Secondary surfaces are the opt-in admin REST API and the `--reset-data` flag.

Everything goes through `scripts/ctl`. Shell functions do not survive between tool calls, so start each call, from the repo root, with:

```bash
ctl() { .claude/skills/verify-devcloud/scripts/ctl "$@"; }
```

Needs `go`, `aws` (v2), `curl`, `lsof` and `python3`. The Azure Blob journey also needs `azure-storage-blob` (pinned in `test/compatibility/requirements.txt`).

## Launch

```bash
ctl launch
```

Builds the current source, picks a free port, writes a config with the admin API on, and starts from an empty data dir. No migrations or seed data are needed. It prints `ready http://127.0.0.1:<port>` once the server answers over HTTP. The first build on a cold Go cache can take minutes; later ones take seconds.

Do not use the log line `DevCloud ready` as the signal: it is written before the port is bound and also appears when the bind fails.

Instances are isolated by `RUN_ID` (default `default`): `RUN_ID=b ctl launch` runs a second one with its own port and data. Set the same `RUN_ID` on every later call. Never drive a server on 4747 or touch `./data`: those belong to the user.

## Doctor

```bash
ctl doctor
```

Read-only. Checks that our process is alive and owns the port, the binary was built from the current source, no service failed to init, and test credentials work. Exit 1 on any `FAIL`. After editing code, `built from current source` fails: run `ctl clean && ctl launch`, because `restart` reuses the old binary.

## Drive

| Command | Does |
|---|---|
| `ctl aws <args>` | the real `aws` CLI against this instance, with test credentials and the user's AWS config ignored |
| `ctl gcp <path> [curl args]` | a GCP REST call with a bearer token |
| `ctl http <path> [curl args]` | any other HTTP call: admin API, Azure REST |
| `ctl blob put\|get\|list\|rm <container> [name] [text]` | the Azure Blob SDK |
| `ctl files <service>` | lists the files that service wrote in the data dir |
| `ctl restart` / `ctl stop` / `ctl start` | same binary, same data dir |
| `ctl reset-flag` | `devcloud -reset-data` on this run's data; the server must be stopped |
| `ctl url` | the base URL, for any other client |

Pick the recipe from [features/README.md](features/README.md). For a service that has no recipe, use its client the same way, and find its request shapes in `test/compatibility/test_<service>.py`.

The pytest suite in `test/compatibility` is the regression check, not a replacement for driving. To run one file against this instance: `DEVCLOUD_EXTERNAL=1 DEVCLOUD_URL=$(ctl url) python3 -m pytest test/compatibility/test_s3.py -q`.

## Evidence

`aws`, `gcp`, `http`, `blob`, `files` and `reset-flag` append the command, stdout, stderr and exit code to `.claude/verify-evidence/<RUN_ID>-<timestamp>/$FEATURE.log`. Set `FEATURE` to the feature ID, for example `FEATURE=s3-roundtrip ctl aws s3 ls`. `clean` adds `server.log`. `launch` writes a `.gitignore` there, so evidence never shows up in `git status`.

Proof standards:

- Use the client a user would use. Do not prove a feature with Go unit tests or by writing to the data dir.
- Capture the action and the state after it: a create needs a separate read, a delete needs a read that fails.
- Check side effects too: `ctl files s3` for stored objects, the admin API for resource counts, `ctl restart` for persistence.
- A 200 is not proof. Many of the 441 services are generic generated CRUD; `GET /devcloud/api/fidelity?service=<id>` gives each operation's tier. Assert on returned content.
- Do not mock anything. Lambda needs a real container daemon; if there is none, report the invoke as not verified.

## Cleanup

```bash
ctl clean
```

Stops only the process this run started, deletes `/tmp/devcloud-verify-<uid>-<RUN_ID>`, and keeps the evidence directory, whose path it prints. Run it after failed attempts too.
