# Secrets Manager

## Versions and staging labels

Each value is a version. `CreateSecret`, `PutSecretValue` and `UpdateSecret` use
`ClientRequestToken` as the `VersionId`; DevCloud generates one when the request
has none. The same token with the same value changes nothing, and with another
value it fails with `ResourceExistsException`.

A staging label is on one version at a time. A new version gets `AWSCURRENT`
unless `VersionStages` names other labels, and the version that loses
`AWSCURRENT` gets `AWSPREVIOUS`. To move a label with `UpdateSecretVersionStage`,
name its present version in `RemoveFromVersionId`, as AWS requires. DevCloud
refuses a label that contains a comma, which AWS accepts.

A secret created without a value has no version, so `GetSecretValue` fails with
`ResourceNotFoundException`. A secret that is scheduled for deletion cannot be
read or changed until `RestoreSecret`.

## Rotation

`RotateSecret` calls the rotation function in the local [Lambda](lambda.md)
service, once for each step: `createSecret`, `setSecret`, `testSecret` and
`finishSecret`. Running a function needs a container runtime. As on AWS, the call
returns before the steps run, and only the function writes the new value and
moves `AWSCURRENT` to it. When a step fails, the rotation stops, the server log
says why, and the current value stays as it was.

- The function must exist, or `RotateSecret` fails with `AccessDeniedException`.
  DevCloud does not check the permissions of the function.
- When a failed rotation leaves a value labelled `AWSPENDING`, remove the label
  before you rotate again.
- DevCloud stores `RotationRules` but never rotates on a schedule. With
  `RotateImmediately=false` it stores the configuration and does not run the
  `testSecret` step.

## Upgrades

Up to v1.8.0, `RotateSecret` replaced the value with an empty version. The first
start of a later release deletes versions without a value and makes the newest
version that has one `AWSCURRENT` again. Binary values that older releases stored
read back correctly.
