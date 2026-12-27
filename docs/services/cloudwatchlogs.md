# CloudWatch Logs

The service ID in DevCloud is `cloudwatchlogs`. Log groups, streams, events and
filters are stored in SQLite and survive a restart.

## Supported APIs

| Area | Operations |
|---|---|
| Log groups and streams | Create, delete and describe |
| Events | `PutLogEvents`, `GetLogEvents`, `FilterLogEvents` |
| Retention | `PutRetentionPolicy`, `DeleteRetentionPolicy` |
| Metric filters | Put, delete and describe |
| Subscription filters | Put, delete and describe |
| Tags | `TagResource`, `UntagResource`, `ListTagsForResource` and the older `*LogGroup` calls |

`TestMetricFilter` and `TestTransformer` are not implemented. The
[CRUD engine](../crud-engine.md) answers the other operations.

## Events

- `PutLogEvents` needs an existing group and stream. For a missing one, it
  returns `ResourceNotFoundException`. It does not refuse events that are too
  old, too new or out of order.
- `GetLogEvents` returns the latest events first in pages, unless
  `startFromHead` is set. Its `endTime` is exclusive.
- `FilterLogEvents` applies log stream names, the name prefix, the limit and the
  page token. It names the log stream of each event.

## Filter patterns

Searches, metric filters and subscription filters read the same
[AWS pattern syntax](https://docs.aws.amazon.com/AmazonCloudWatch/latest/logs/FilterAndPatternSyntax.html):
terms, `%regex%`, `{ $.level = "ERROR" }` for JSON, and `[ip, user, status = 5*]`
for space-delimited messages. An invalid pattern returns
`InvalidParameterException`.

- **Metric filters** send one CloudWatch value for each event that matches.
- **Subscription filters** invoke a Lambda function
  [asynchronously](lambda.md#asynchronous-invocation), with the compressed
  payload that AWS sends. DevCloud stores other destinations, such as Kinesis,
  but delivers nothing to them.

## Upgrades

Up to v1.8.0, `PutLogEvents` accepted events for a stream that did not exist. The
first start of a later release creates these streams, so the events stay
readable. New calls must create the stream first.
