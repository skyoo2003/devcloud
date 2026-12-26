# Systems Manager Parameter Store

## Parameters

- `PutParameter` with `Overwrite` keeps the type and the description that the
  request leaves out. An empty description clears it.
- `GetParameter` and `GetParameters` accept `name:version` and `name:label`. A
  label is on one version at a time, so labelling another version moves it. ARNs
  are not accepted as names.
- `GetParametersByPath` matches whole levels: `/app` returns `/app/x`, not
  `/application/x`. It returns lower levels only with `Recursive`.
- Deleting a parameter also deletes its history, labels and tags.

## SecureString

A read without `WithDecryption` returns a placeholder in base64, where AWS
returns ciphertext. This applies to `GetParameter`, `GetParameters`,
`GetParametersByPath` and `GetParameterHistory`. DevCloud does not encrypt the
stored value, ignores `KeyId`, and KMS cannot decrypt the placeholder.

## Upgrades

Up to v1.8.0, the history of a deleted parameter stayed, and a parameter created
again with the same name showed the old values. The first start of a later
release removes that history.
