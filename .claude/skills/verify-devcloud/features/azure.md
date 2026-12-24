# Azure

A user points an Azure SDK or REST client at DevCloud and stores blobs in the `devstoreaccount1` account, or keeps versioned secrets in Key Vault.

## Sub-features

- `azure-blob` uploads, lists and downloads a blob, then deletes the container.
- `azure-keyvault` sets a secret, reads it, and adds a second version.

## How to get to it (user POV)

- Azure Blob SDK with account URL `http://localhost:4747/devstoreaccount1` and the well-known development key.
- Key Vault REST calls to port 4747 with a `Host` header such as `myvault.vault.azure.net`.
- The `az` CLI with a connection string.

## Driving it with ctl

Preconditions:

- The baseline in [README.md](./README.md).
- `python3 -c 'import azure.storage.blob'` exits 0.

- **Upload a blob.** Run `FEATURE=azure-blob ctl blob put verify-container docs/a.txt hello-azure`. Prints `uploaded docs/a.txt`.
- **List.** Run `FEATURE=azure-blob ctl blob list verify-container`. Prints `['docs/a.txt']`.
- **Download.** Run `FEATURE=azure-blob ctl blob get verify-container docs/a.txt`. Prints `hello-azure`.
- **Delete the container.** Run `FEATURE=azure-blob ctl blob rm verify-container`. Prints `deleted verify-container`.
- **Confirm it is gone.** Run `! FEATURE=azure-blob ctl blob list verify-container`. The SDK raises `ResourceNotFoundError`.
- **Set a secret.** Run `FEATURE=azure-keyvault ctl http '/secrets/verify-secret?api-version=7.4' -X PUT -H 'Host: myvault.vault.azure.net' -H 'Content-Type: application/json' -d '{"value":"one"}'`. `HTTP 200` and `value` is `one`.
- **Set a second version.** Run `FEATURE=azure-keyvault ctl http '/secrets/verify-secret?api-version=7.4' -X PUT -H 'Host: myvault.vault.azure.net' -H 'Content-Type: application/json' -d '{"value":"two"}'`. `HTTP 200`, with a different version at the end of `id`.
- **Read the latest.** Run `FEATURE=azure-keyvault ctl http '/secrets/verify-secret?api-version=7.4' -H 'Host: myvault.vault.azure.net'`. `value` is `two`.
- **List versions.** Run `FEATURE=azure-keyvault ctl http '/secrets/verify-secret/versions?api-version=7.4' -H 'Host: myvault.vault.azure.net'`. Two entries.

## Gotchas

- Key Vault is selected by the `Host` header. Without it the request goes to another service.
- Key Vault is in memory: a restart loses its secrets. That is documented behaviour, not a bug.
- The `az` CLI entry point is not driven here. Report it as skipped.
