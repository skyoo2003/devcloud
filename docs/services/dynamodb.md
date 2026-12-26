# DynamoDB

## Overview

DevCloud DynamoDB persists tables and items in SQLite (`dynamodb.db` under the
service's `data_dir`), with table metadata also held in an in-memory index
guarded by an RWMutex.

All ten AttributeValue types are supported: S, N, B, BOOL, NULL, L (List),
M (Map), and the SS / NS / BS sets.

## Supported APIs

These 33 operations are `hand-verified`, implemented by the provider, not by
the [CRUD engine](../crud-engine.md). Everything else DynamoDB models is served
at a lower tier or not at all; [fidelity-manifest.md](../fidelity-manifest.md)
is the per-operation answer.

| Operation | Description |
|-----------|-------------|
| CreateTable | Create table with partition key (HASH), optional sort key (RANGE), GSIs, LSIs and a StreamSpecification |
| UpdateTable / DescribeTable / DeleteTable / ListTables | Manage and inspect tables. `UpdateTable` creates, fills, changes and deletes global indexes; replicas, witnesses and vector indexes are refused |
| PutItem | Insert or overwrite an item; honours `ConditionExpression` and `ReturnValues` |
| GetItem | Retrieve an item by primary key; honours `ProjectionExpression` |
| UpdateItem | Apply an `UpdateExpression` to one item; honours `ConditionExpression` and `ReturnValues` |
| DeleteItem | Delete an item by primary key; honours `ConditionExpression` and `ReturnValues` |
| Query | Query by partition key and an optional sort key condition, against the table or a named `IndexName`; honours `FilterExpression`, `ProjectionExpression`, `ScanIndexForward`, `Limit` and `ExclusiveStartKey` |
| Scan | Full table scan; honours `FilterExpression`, `ProjectionExpression`, `Limit` and `ExclusiveStartKey` |
| BatchGetItem / BatchWriteItem | Multi-item reads and writes; reads honour `ProjectionExpression` |
| TransactGetItems / TransactWriteItems | Transactional reads and writes; reads honour `ProjectionExpression`, writes honour `ClientRequestToken` for 10 minutes, as does ExecuteTransaction |
| UpdateTimeToLive / DescribeTimeToLive | Store and read back a table's TTL configuration |
| DescribeContinuousBackups / UpdateContinuousBackups | Point-in-time recovery setting (stored only) |
| CreateBackup / DescribeBackup / ListBackups / DeleteBackup | On-demand backups of a table, its indexes and its items |
| RestoreTableFromBackup / RestoreTableToPointInTime | Create a table from a backup, or from the current state of another table |
| TagResource / UntagResource / ListTagsOfResource | Manage table tags |

Every write to a table with `StreamEnabled`, also from a batch, a transaction or
PartiQL, is published to the `dynamodbstreams` service once it is committed,
which is what makes DynamoDB Streams -> Lambda event
source mappings fire.

## Number keys

A number key has one spelling: `1`, `1.0` and `1e0` are the same item. Up to
v1.8.0 each spelling was its own item. The first start after an upgrade corrects
the stored keys. If a table holds an item for more than one spelling of a number,
all of them stay. `Scan` returns them all, and `GetItem`, `UpdateItem` and
`DeleteItem` reach each one by exactly the spelling it was written with, but
`Query` on the number finds only one. To clean up, delete the ones you do not
need.

Responses return a number as it was written, while DynamoDB trims leading and
trailing zeros.

## Expressions

Update, condition, filter, projection and key expressions follow the DynamoDB
grammar and share one parser.

- A dot or `[n]` steps into a map or a list: `SET m.a = :v` changes `a` inside
  `m`. To name an attribute that has a dot in its name, use a placeholder. Items
  written by v1.6.0 or older can hold such attributes, because `SET m.a = :v`
  created one called `m.a`. Remove it with `REMOVE #x` and `{"#x": "m.a"}`.
- `SET` takes paths, `+`, `-`, `if_not_exists` and `list_append`; `ADD` and
  `DELETE` work on numbers and sets. Every action reads the item as it was
  before the update.
- Arithmetic and comparisons are exact to 38 significant digits.
- A failed condition returns the item with
  `ReturnValuesOnConditionCheckFailure=ALL_OLD`, and a cancelled transaction
  lists its `CancellationReasons`.
- A syntax error, an undefined or unused placeholder, overlapping paths, an
  update of a key attribute, or a path whose parent does not exist is a
  `ValidationException`.

## boto3 Examples

### Create a table and write items

```python
import boto3

dynamodb = boto3.client(
    "dynamodb",
    endpoint_url="http://localhost:4747",
    aws_access_key_id="test",
    aws_secret_access_key="test",
    region_name="us-east-1",
)

# Create table
dynamodb.create_table(
    TableName="users",
    KeySchema=[
        {"AttributeName": "pk", "KeyType": "HASH"},
        {"AttributeName": "sk", "KeyType": "RANGE"},
    ],
    AttributeDefinitions=[
        {"AttributeName": "pk", "AttributeType": "S"},
        {"AttributeName": "sk", "AttributeType": "S"},
    ],
    BillingMode="PAY_PER_REQUEST",
)

# Put item
dynamodb.put_item(
    TableName="users",
    Item={
        "pk": {"S": "user#123"},
        "sk": {"S": "profile"},
        "name": {"S": "Alice"},
        "age": {"N": "30"},
    },
)

# Get item
response = dynamodb.get_item(
    TableName="users",
    Key={"pk": {"S": "user#123"}, "sk": {"S": "profile"}},
)
print(response["Item"])
```

### Query and scan

```python
# Query by partition key
response = dynamodb.query(
    TableName="users",
    KeyConditionExpression="pk = :pk",
    ExpressionAttributeValues={":pk": {"S": "user#123"}},
)
for item in response["Items"]:
    print(item)

# Full table scan
response = dynamodb.scan(TableName="users")
for item in response["Items"]:
    print(item)
```

## AWS CLI Examples

```bash
# Create table
aws --endpoint-url http://localhost:4747 dynamodb create-table \
  --table-name my-table \
  --key-schema AttributeName=pk,KeyType=HASH \
  --attribute-definitions AttributeName=pk,AttributeType=S \
  --billing-mode PAY_PER_REQUEST

# Put item
aws --endpoint-url http://localhost:4747 dynamodb put-item \
  --table-name my-table \
  --item '{"pk": {"S": "key1"}, "data": {"S": "value1"}}'

# Get item
aws --endpoint-url http://localhost:4747 dynamodb get-item \
  --table-name my-table \
  --key '{"pk": {"S": "key1"}}'
```

## Known Limitations

- **TTL is configuration only.** `UpdateTimeToLive` stores the attribute name
  and echoes it back; nothing sweeps expired items, so a row past its TTL is
  still returned.
- **Pages end only at `Limit`.** `Query`/`Scan` do not apply DynamoDB's 1 MB page
  size, so without a `Limit` they return the whole matching set and no
  `LastEvaluatedKey`. `Scan` ignores `IndexName` and `Segment`, and the legacy
  `KeyConditions` parameter is not supported.
- **Item limits are not enforced.** Key types, empty keys, the 400 KB item size,
  reserved words, batch sizes, and the range and precision of numbers that no
  expression uses are not checked. The legacy `AttributeUpdates`, `Expected` and
  `AttributesToGet` parameters are not supported.
- **No capacity reporting.** Responses carry no `ConsumedCapacity`.
- **PartiQL subset only.** `ExecuteStatement`, `ExecuteTransaction` and
  `BatchExecuteStatement` support single-table `SELECT`, `INSERT`, `UPDATE` and
  `DELETE`. `WHERE` takes comparisons, `BETWEEN`, `begins_with`, `contains`,
  `AND`, `OR`, `NOT` and parentheses. An `UPDATE` or `DELETE`, and a `SELECT` in
  a batch or transaction, needs an equality on every key attribute. Anything else, such as
  `IN`, `IS MISSING`, `ORDER BY`, `RETURNING`, an index, a set constant, `set_add`
  or `set_delete`, is a `ValidationException`. `SELECT` returns whole items,
  whatever attributes it lists. Up to v1.8.0, `INSERT` stored number and boolean
  constants as strings; such items keep those values.
- **No table history.** `RestoreTableToPointInTime` restores the current state of
  the source table, also if point-in-time recovery is off, and refuses a
  `RestoreDateTime`. Backups made by v1.8.0 or older hold no items: they are not
  listed, and restoring one is a `BackupNotFoundException`.
- **No export or import.** `ExportTableToPointInTime` and `ImportTable` return a
  `ValidationException`.
- **Global tables answer from the CRUD engine.** `CreateGlobalTable` and its
  neighbours return stored, plausible shapes with no behaviour behind them.
- **No Kinesis active replication.** `EnableKinesisStreamingDestination` and `DisableKinesisStreamingDestination` persist configuration, but write events are not actively replicated to Kinesis streams.
- No provisioned-throughput accounting or throttling; `BillingMode` is recorded,
  never enforced
- Single account model (account ID: `000000000000`)
