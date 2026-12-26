# EventBridge

## Overview
DevCloud supports EventBridge rules and local SQS, SNS and Lambda targets, partner
event sources, reusable connections and event bus resource policies. Requests use
the standard boto3 `events` client against the DevCloud endpoint. The local
account is `000000000000`.

## Supported APIs

These 45 operations are `hand-verified`, implemented by the provider, not by the CRUD engine.

| Operation | Description |
|-----------|-------------|
| CreateEventBus / DeleteEventBus / ListEventBuses / DescribeEventBus | Manage custom event buses |
| PutPermission / RemovePermission | Resource-based policies for event buses |
| PutRule / DescribeRule / DeleteRule / ListRules / EnableRule / DisableRule | Event routing rules |
| PutTargets / RemoveTargets / ListTargetsByRule | Manage rule targets (supports local SQS, SNS, and Lambda targets) |
| PutEvents | Send custom events to the rules they match |
| CreatePartnerEventSource / DeletePartnerEventSource / DescribePartnerEventSource / ListPartnerEventSources / ListPartnerEventSourceAccounts / DescribeEventSource / ListEventSources / ActivateEventSource / DeactivateEventSource | Manage partner event sources |
| PutPartnerEvents | Dispatch events from partner sources |
| CreateConnection / DescribeConnection / ListConnections / UpdateConnection / DeleteConnection / DeauthorizeConnection | API destination connection configurations |
| CreateArchive / DescribeArchive / ListArchives / UpdateArchive / DeleteArchive | Event archive lifecycle management |
| StartReplay / DescribeReplay / ListReplays / CancelReplay | Event replay lifecycle |
| TagResource / UntagResource / ListTagsForResource | Resource tagging |
| TestEventPattern | Evaluate an event pattern the way PutEvents does |

## Events, patterns and targets

`PutEvents` and `PutPartnerEvents` wrap each entry in the EventBridge envelope:
`version`, `id`, `detail-type`, `source`, `account`, `time`, `region`,
`resources` and `detail` as an object. Rules match that envelope, and SQS, SNS
and Lambda targets receive it. `id` is the `EventId` of the response.

A pattern matches on every field it names. Supported operators are `prefix`,
`suffix`, `equals-ignore-case`, `anything-but` (also with `prefix`, `suffix`,
`equals-ignore-case` or `wildcard`), `numeric`, `exists`, `cidr`, `wildcard` and
`$or`. Values compare by JSON type, and plain numbers by their text, so `300` does
not match `300.0`; use `numeric` for that. PutRule, CreateArchive, UpdateArchive
and TestEventPattern answer an invalid pattern with `InvalidEventPatternException`.

A target can set one of `Input`, `InputPath` or `InputTransformer`. JSON paths
support dot notation, array indices and `*`. A template variable whose path is not
in the event becomes an empty string. If `InputPath` is not in the event, nothing
is delivered and the server logs a warning.

A FIFO queue target needs `SqsParameters.MessageGroupId`, and the queue needs
`ContentBasedDeduplication`, as on AWS.

An entry without Source, DetailType or Detail fails with `InvalidArgument`, and one
whose Detail is not a JSON object fails with `MalformedDetail`. The other entries of
the request are still sent, and the response keeps the order of the request.

## Missing and existing resources

Rule and target operations on a missing bus or rule answer
`ResourceNotFoundException`. Deleting a missing rule succeeds, as on AWS.
Creating an event bus, archive or replay whose name is taken answers
`ResourceAlreadyExistsException`. `StartReplay` needs an existing archive.

## Partner event sources

`CreatePartnerEventSource` creates a PENDING source. Names follow
`aws.partner/<partner>/<source>`, for example `aws.partner/devcloud/orders`.
The Account parameter must name the local account. `DescribePartnerEventSource`,
`DescribeEventSource`, and the source/account list APIs read the same stored row.
Source timestamps are SDK datetimes. Lists support prefixes, Limit 1-100 and
NextToken; a token belongs to its original list operation and filters.

Create a bus with matching Name and EventSourceName to bind the source and make
it ACTIVE. `DeactivateEventSource` changes it to PENDING; `ActivateEventSource`
restores ACTIVE on a bound source. Repeated transitions succeed. Rules and targets
remain stored through either transition.

`PutPartnerEvents` accepts 1-20 entries. Each entry requires Source, DetailType and
a Detail string that holds a JSON object. An ACTIVE bound source sends matching events through the
existing local target delivery path. PENDING or missing sources fail individually;
the response keeps the original entry order and reports FailedEntryCount. EventId
acknowledges admission; target delivery is asynchronous and failures are logged.
A matching target requires a configured local server endpoint.

Deleting a source preserves its bus. Deleting a bus unbinds the source and returns
it to PENDING. DevCloud does not run background source expiration or partner
account onboarding workflows.

## Connections

Create, describe, list, update and delete operations share durable connection
state. API_KEY and BASIC credentials become AUTHORIZED locally when their required
fields are provided. OAuth client credentials are retained as configuration with
state DEAUTHORIZED; DevCloud does not contact the authorization endpoint or issue
and refresh tokens.

`DeauthorizeConnection` removes the stored AuthParameters and sets DEAUTHORIZED.
It preserves the ARN, creation time, description and previous authorization time.
Updating with valid credentials allows reuse of the same connection. Updates that
omit AuthParameters preserve them; invalid supplied authentication fails without
changing the existing row. Deleting returns DELETING and removes the row.

Partial credential and invocation-parameter updates retain omitted fields. After
deauthorization or when changing authorization type, reauthorization requires
complete credentials for that type.

Describe responses omit passwords, API key values, OAuth client secrets and HTTP
parameter values marked IsValueSecret. CreationTime, LastModifiedTime and
LastAuthorizedTime decode as SDK datetimes. KmsKeyIdentifier and connectivity
parameters are stored metadata; they do not enable KMS encryption, VPC networking
or external API destination execution.

## Bus policies

`PutPermission` accepts either statement fields (StatementId, Action, Principal
and optional Condition) or a full JSON Policy string. A policy's Statement may be
an object or array and must contain unique, addressable Sid values. A repeated Sid
replaces that statement. `DescribeEventBus` returns Policy as a JSON string.

`RemovePermission` requires one StatementId or RemoveAllPermissions=true. Removing
the last statement omits Policy from subsequent descriptions. Missing buses and
statement IDs return ResourceNotFoundException. Custom and default bus policies
are isolated, and deleting a bus removes its policy. Stored resource policies do
not perform IAM authorization of event admission.

## Existing data and verification

EventBridge adds schema migration 1001 without altering older tables. On startup
it imports addressable legacy generic CRUD records once, preserving their ARN,
timestamps and original JSON. Canonical EventBridge rows take precedence. Import
markers prevent deleted resources from being restored on restart. Conflicting or
malformed records fail the import transaction; ambiguous permissions and
unaddressable rows are retained without inventing resources or grants.

Rules and targets stored by v1.6.0 are kept. A stored pattern that AWS would refuse
matches nothing and logs a warning. A stored rule with neither a pattern nor a
schedule still receives every event, although PutRule no longer accepts one.
Migration 1003 creates the bus of each stored rule whose bus does not exist, because
versions up to v1.8.0 accepted such rules.

Go tests cover upgrades, rollback, import retries and concurrent policy mutations.
The boto3 compatibility suite verifies all four newly supported operations,
typed dates, empty Unit responses, connection reuse and real partner delivery to
SQS with Unicode and punctuation intact. See [Coverage](../coverage.md) for the
whole AWS surface and [Lambda](lambda.md) for Docker runtime requirements.


## boto3 Examples

```python
import boto3

client = boto3.client('events', endpoint_url='http://localhost:4747', region_name='us-east-1')

# Create an event bus and rule
client.create_event_bus(Name='my-bus')
client.put_rule(Name='my-rule', EventBusName='my-bus', EventPattern='{"source": ["my.app"]}')
client.put_targets(
    Rule='my-rule',
    EventBusName='my-bus',
    Targets=[{'Id': '1', 'Arn': 'arn:aws:sqs:us-east-1:000000000000:my-queue'}]
)

# Dispatch an event
client.put_events(Entries=[{
    'Source': 'my.app',
    'DetailType': 'test',
    'Detail': '{"key": "value"}',
    'EventBusName': 'my-bus'
}])
```

## AWS CLI Examples

```bash
aws --endpoint-url=http://localhost:4747 events create-event-bus --name my-bus
aws --endpoint-url=http://localhost:4747 events put-events --entries '[{"Source": "my.app", "DetailType": "test", "Detail": "{\"key\": \"value\"}", "EventBusName": "my-bus"}]'
```

## Known Limitations
- **Deleting a rule deletes its targets**: AWS refuses to delete a rule that still has targets.
- **Scheduled rules do not fire**: `ScheduleExpression` (`rate` and `cron`) is stored and returned, but nothing runs on the schedule.
- **Archives and replays**: Only their configuration is stored. Events are not archived, and a replay sends nothing.
- **Wildcard complexity**: AWS rejects patterns whose wildcards are too complex; DevCloud accepts them.
- **External targets are not supported**: Target delivery is restricted to DevCloud's own SQS, SNS, and Lambda services.
- **Connection credentials (`OAuth`)**: Credentials are stored but not actively authorized with external identity providers.
- **Bus policies**: Policies are stored for round-trip compatibility but not actively evaluated by IAM.
