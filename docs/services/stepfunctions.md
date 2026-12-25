# Step Functions

## Overview

DevCloud stores Step Functions state machines, versions, aliases, activities and
tags. It has no executor, so **a state machine never runs**. Operations that need
one fail with `NotImplemented` (501), which the AWS SDKs do not retry.

Use the standard boto3 `stepfunctions` client against the DevCloud endpoint.

## Supported APIs

These 25 operations are `hand-verified`, implemented by the provider, not by the
[CRUD engine](../crud-engine.md).

| Resource | Operations |
|----------|------------|
| State machines | CreateStateMachine, DescribeStateMachine, ListStateMachines, UpdateStateMachine, DeleteStateMachine, ValidateStateMachineDefinition |
| Versions | PublishStateMachineVersion, ListStateMachineVersions, DeleteStateMachineVersion |
| Aliases | CreateStateMachineAlias, DescribeStateMachineAlias, ListStateMachineAliases, UpdateStateMachineAlias, DeleteStateMachineAlias |
| Activities | CreateActivity, DescribeActivity, ListActivities, DeleteActivity |
| Stored executions | DescribeExecution, ListExecutions, DescribeStateMachineForExecution, ListMapRuns |
| Tags | TagResource, UntagResource, ListTagsForResource |

## Operations that need an executor

These 12 operations are `unimplemented`:

- StartExecution, StartSyncExecution, StopExecution, RedriveExecution, GetExecutionHistory
- TestState
- GetActivityTask, SendTaskSuccess, SendTaskFailure, SendTaskHeartbeat
- DescribeMapRun, UpdateMapRun

boto3 sends `StartSyncExecution` and `TestState` to a host with a `sync-` prefix,
such as `sync-localhost`. The client then fails after a few seconds with
`EndpointConnectionError`. Create it with
`config=Config(inject_host_prefix=False)` to get the `NotImplemented` error.

### Upgrading from v1.6.0

DevCloud v1.6.0 and earlier answered these calls without running anything.
`StartExecution` stored `SUCCEEDED` with the output `{}`, even for a state machine
that only had a `Fail` state. **A test that relied on that answer now fails.** Such
a test never checked the state machine; run it against AWS, or skip it on DevCloud.

`ListExecutions` and `DescribeExecution` still return the executions those versions
stored. Their `SUCCEEDED` status does not mean that anything ran.

## Definition checks

`CreateStateMachine` and `UpdateStateMachine` reject a broken
[Amazon States Language](https://states-language.net/spec.html) definition with
`InvalidDefinition`. `ValidateStateMachineDefinition` runs the same checks and
returns the first problem as an `ERROR` diagnostic. The checks cover JSONPath and
JSONata definitions, and each Parallel branch and Map processor:

- The definition is a JSON object with a non-empty `States` object.
- `StartAt`, `Next`, `Default` and the `Next` of each `Choices` and `Catch` entry
  name a state in the same scope.
- Every state has a known `Type`. A Task, Pass, Wait, Parallel or Map state has
  `Next` or `"End": true`.
- A Choice state has at least one rule, a Parallel state has `Branches`, and a Map
  state has `ItemProcessor` or `Iterator`.

DevCloud does not check the other fields, such as `Resource`, paths, JSONata
expressions and `Retry`. AWS can reject a definition that DevCloud accepts.

A state machine stored by v1.6.0 with a broken definition stays readable. An update
that sends only a new `roleArn` still works.
