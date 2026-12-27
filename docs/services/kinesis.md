# Kinesis Data Streams

The service ID in DevCloud is `kinesis`. Streams, shards and consumers are stored
in SQLite. Records are **only in memory**: after a restart, a stream keeps its
settings and shards, but every shard is empty.

## Supported APIs

| Area | Operations |
|---|---|
| Streams | Create, delete, describe and list; retention period, encryption setting, stream mode |
| Records | `PutRecord`, `PutRecords`, `GetShardIterator`, `GetRecords` |
| Shards | `ListShards`, `SplitShard`, `MergeShards`, `UpdateShardCount` |
| Consumers | Register, deregister, describe and list |
| Tags | Stream tags and resource tags |

`SubscribeToShard` always returns `InvalidArgumentException`. Use `GetRecords` to
read a stream. Resource policies, account settings, limits, `UpdateMaxRecordSize`
and `UpdateStreamWarmThroughput` are `stub`s: they answer, but store nothing and
look nothing up. The queue record operations, such as `ReceiveQueueRecords`, are not
implemented.

## Shards

- A partition key maps to a shard by its MD5 hash, as on AWS.
  `ExplicitHashKey` overrides the hash.
- `SplitShard` and `MergeShards` change the shards that you name. They and
  `UpdateShardCount` close the old shards and create new ones.
- A closed shard keeps its unread records until the retention period ends.
  `GetRecords` returns its child shards when you reach the end.
- `ListShards` applies `ShardFilter`.

## Limits

[Lambda event source mappings](lambda.md#event-source-mappings) store a Kinesis
source but do not poll it.

## Upgrades

A stream from v1.8.0 or earlier gets its shards at the first start of a later
release. A partition key can then map to another shard than before.
