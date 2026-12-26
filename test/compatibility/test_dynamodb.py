import pytest
from botocore.exceptions import ClientError


def test_create_table(dynamodb_client):
    response = dynamodb_client.create_table(
        TableName="test-table",
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    assert response["TableDescription"]["TableName"] == "test-table"
    assert response["TableDescription"]["TableStatus"] == "ACTIVE"


def test_put_and_get_item(dynamodb_client):
    dynamodb_client.create_table(
        TableName="test-items",
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    dynamodb_client.put_item(
        TableName="test-items",
        Item={"pk": {"S": "key1"}, "data": {"S": "hello"}},
    )
    response = dynamodb_client.get_item(
        TableName="test-items",
        Key={"pk": {"S": "key1"}},
    )
    assert response["Item"]["pk"]["S"] == "key1"
    assert response["Item"]["data"]["S"] == "hello"


def test_delete_item(dynamodb_client):
    dynamodb_client.create_table(
        TableName="test-del-items",
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    dynamodb_client.put_item(
        TableName="test-del-items",
        Item={"pk": {"S": "key1"}, "data": {"S": "bye"}},
    )
    dynamodb_client.delete_item(
        TableName="test-del-items",
        Key={"pk": {"S": "key1"}},
    )
    response = dynamodb_client.get_item(
        TableName="test-del-items",
        Key={"pk": {"S": "key1"}},
    )
    assert "Item" not in response


def test_list_tables(dynamodb_client):
    dynamodb_client.create_table(
        TableName="test-list-t1",
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    response = dynamodb_client.list_tables()
    assert "test-list-t1" in response["TableNames"]


def test_scan(dynamodb_client):
    dynamodb_client.create_table(
        TableName="test-scan",
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    dynamodb_client.put_item(TableName="test-scan", Item={"pk": {"S": "a"}})
    dynamodb_client.put_item(TableName="test-scan", Item={"pk": {"S": "b"}})
    response = dynamodb_client.scan(TableName="test-scan")
    assert response["Count"] >= 2


def test_describe_nonexistent_table(dynamodb_client):
    with pytest.raises(ClientError) as exc:
        dynamodb_client.describe_table(TableName="no-such-table")
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"


def test_update_item(dynamodb_client):
    dynamodb_client.create_table(
        TableName="test-update",
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    dynamodb_client.put_item(
        TableName="test-update", Item={"pk": {"S": "u1"}, "count": {"N": "1"}}
    )
    dynamodb_client.update_item(
        TableName="test-update",
        Key={"pk": {"S": "u1"}},
        UpdateExpression="SET #c = #c + :inc",
        ExpressionAttributeNames={"#c": "count"},
        ExpressionAttributeValues={":inc": {"N": "5"}},
    )
    resp = dynamodb_client.get_item(TableName="test-update", Key={"pk": {"S": "u1"}})
    assert resp["Item"]["count"]["N"] == "6"


def test_query(dynamodb_client):
    dynamodb_client.create_table(
        TableName="test-query",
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
    dynamodb_client.put_item(
        TableName="test-query", Item={"pk": {"S": "user1"}, "sk": {"S": "a"}}
    )
    dynamodb_client.put_item(
        TableName="test-query", Item={"pk": {"S": "user1"}, "sk": {"S": "b"}}
    )
    dynamodb_client.put_item(
        TableName="test-query", Item={"pk": {"S": "user2"}, "sk": {"S": "c"}}
    )
    resp = dynamodb_client.query(
        TableName="test-query",
        KeyConditionExpression="pk = :pk",
        ExpressionAttributeValues={":pk": {"S": "user1"}},
    )
    assert resp["Count"] == 2


def test_batch_write_item(dynamodb_client):
    dynamodb_client.create_table(
        TableName="test-batch",
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    dynamodb_client.batch_write_item(
        RequestItems={
            "test-batch": [
                {"PutRequest": {"Item": {"pk": {"S": "b1"}}}},
                {"PutRequest": {"Item": {"pk": {"S": "b2"}}}},
                {"PutRequest": {"Item": {"pk": {"S": "b3"}}}},
            ]
        }
    )
    resp = dynamodb_client.scan(TableName="test-batch")
    assert resp["Count"] >= 3


def test_create_table_invalid_schema(dynamodb_client):
    with pytest.raises(ClientError) as exc:
        dynamodb_client.create_table(
            TableName="bad-schema",
            KeySchema=[
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "sk", "KeyType": "RANGE"},
            ],
            AttributeDefinitions=[
                {"AttributeName": "pk", "AttributeType": "S"},
            ],
            BillingMode="PAY_PER_REQUEST",
        )
    assert exc.value.response["Error"]["Code"] == "ValidationException"


def test_filter_expression(dynamodb_client):
    dynamodb_client.create_table(
        TableName="filter-table",
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    dynamodb_client.put_item(
        TableName="filter-table", Item={"pk": {"S": "1"}, "age": {"N": "25"}}
    )
    dynamodb_client.put_item(
        TableName="filter-table", Item={"pk": {"S": "2"}, "age": {"N": "35"}}
    )
    resp = dynamodb_client.scan(
        TableName="filter-table",
        FilterExpression="age > :min",
        ExpressionAttributeValues={":min": {"N": "30"}},
    )
    assert resp["Count"] == 1
    assert resp["Items"][0]["pk"]["S"] == "2"


def test_projection_expression(dynamodb_client):
    dynamodb_client.create_table(
        TableName="proj-table",
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    dynamodb_client.put_item(
        TableName="proj-table",
        Item={"pk": {"S": "1"}, "name": {"S": "Alice"}, "age": {"N": "30"}},
    )
    resp = dynamodb_client.get_item(
        TableName="proj-table",
        Key={"pk": {"S": "1"}},
        ProjectionExpression="pk, #n",
        ExpressionAttributeNames={"#n": "name"},
    )
    assert "name" in resp["Item"]
    assert "age" not in resp["Item"]


def test_condition_expression(dynamodb_client):
    dynamodb_client.create_table(
        TableName="cond-table",
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    dynamodb_client.put_item(
        TableName="cond-table", Item={"pk": {"S": "1"}, "v": {"N": "10"}}
    )
    with pytest.raises(ClientError) as exc:
        dynamodb_client.put_item(
            TableName="cond-table",
            Item={"pk": {"S": "1"}, "v": {"N": "20"}},
            ConditionExpression="attribute_not_exists(pk)",
        )
    assert "ConditionalCheckFailed" in exc.value.response["Error"]["Code"]


def test_update_item_remove(dynamodb_client):
    dynamodb_client.create_table(
        TableName="remove-table",
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    dynamodb_client.put_item(
        TableName="remove-table",
        Item={"pk": {"S": "1"}, "extra": {"S": "bye"}},
    )
    dynamodb_client.update_item(
        TableName="remove-table",
        Key={"pk": {"S": "1"}},
        UpdateExpression="REMOVE extra",
    )
    resp = dynamodb_client.get_item(TableName="remove-table", Key={"pk": {"S": "1"}})
    assert "extra" not in resp["Item"]


def test_batch_get_item(dynamodb_client):
    dynamodb_client.create_table(
        TableName="bget-table",
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    dynamodb_client.put_item(
        TableName="bget-table", Item={"pk": {"S": "a"}, "v": {"S": "1"}}
    )
    dynamodb_client.put_item(
        TableName="bget-table", Item={"pk": {"S": "b"}, "v": {"S": "2"}}
    )
    resp = dynamodb_client.batch_get_item(
        RequestItems={"bget-table": {"Keys": [{"pk": {"S": "a"}}, {"pk": {"S": "b"}}]}},
    )
    assert len(resp["Responses"]["bget-table"]) == 2


def test_transact_write_items(dynamodb_client):
    dynamodb_client.create_table(
        TableName="tx-table",
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    dynamodb_client.transact_write_items(
        TransactItems=[
            {
                "Put": {
                    "TableName": "tx-table",
                    "Item": {"pk": {"S": "t1"}, "v": {"S": "a"}},
                }
            },
            {
                "Put": {
                    "TableName": "tx-table",
                    "Item": {"pk": {"S": "t2"}, "v": {"S": "b"}},
                }
            },
        ],
    )
    r1 = dynamodb_client.get_item(TableName="tx-table", Key={"pk": {"S": "t1"}})
    r2 = dynamodb_client.get_item(TableName="tx-table", Key={"pk": {"S": "t2"}})
    assert r1["Item"]["v"]["S"] == "a"
    assert r2["Item"]["v"]["S"] == "b"


def test_tag_resource(dynamodb_client):
    dynamodb_client.create_table(
        TableName="tag-ddb",
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    desc = dynamodb_client.describe_table(TableName="tag-ddb")
    arn = desc["Table"]["TableArn"]
    dynamodb_client.tag_resource(
        ResourceArn=arn, Tags=[{"Key": "env", "Value": "test"}]
    )
    resp = dynamodb_client.list_tags_of_resource(ResourceArn=arn)
    assert any(t["Key"] == "env" for t in resp["Tags"])
    dynamodb_client.untag_resource(ResourceArn=arn, TagKeys=["env"])
    resp2 = dynamodb_client.list_tags_of_resource(ResourceArn=arn)
    assert not any(t["Key"] == "env" for t in resp2["Tags"])


def test_resource_documents_round_trip(dynamodb_client):
    """The resource API parses every response, so a lost type fails here."""
    import boto3
    from boto3.dynamodb.conditions import Attr
    from decimal import Decimal

    dynamodb = boto3.resource(
        "dynamodb",
        endpoint_url=dynamodb_client.meta.endpoint_url,
        region_name="us-east-1",
        aws_access_key_id="test",
        aws_secret_access_key="test",
    )
    table = dynamodb.create_table(
        TableName="doc-table",
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    key = {"pk": "1"}
    table.put_item(
        Item={**key, "m": {"a": 1}, "l": [], "big": Decimal("12345678901234567890")}
    )
    response = table.update_item(
        Key=key,
        UpdateExpression="SET #l = list_append(#l, :x), big = big + :one REMOVE m.a",
        ExpressionAttributeNames={"#l": "l"},
        ExpressionAttributeValues={":x": ["x"], ":one": 1},
        ReturnValues="ALL_NEW",
    )
    want = {**key, "m": {}, "l": ["x"], "big": Decimal("12345678901234567891")}
    assert response["Attributes"] == want
    assert table.scan(FilterExpression=Attr("l").contains("x"))["Items"] == [want]
    with pytest.raises(ClientError) as exc:
        table.put_item(
            Item=key,
            ConditionExpression=Attr("l").not_exists(),
            ReturnValuesOnConditionCheckFailure="ALL_OLD",
        )
    assert exc.value.response["Error"]["Code"] == "ConditionalCheckFailedException"
    # boto3 does not convert the item inside an error
    assert exc.value.response["Item"]["l"] == {"L": [{"S": "x"}]}


def _error_code(call, **kwargs):
    with pytest.raises(ClientError) as failed:
        call(**kwargs)
    return failed.value.response["Error"]["Code"], failed.value.response


def test_partiql_writes_respect_existing_items(dynamodb_client):
    dynamodb_client.create_table(
        TableName="test-partiql",
        KeySchema=[
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"},
        ],
        AttributeDefinitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "N"},
        ],
        BillingMode="PAY_PER_REQUEST",
    )
    run = dynamodb_client.execute_statement
    for sk in (1, 2):
        run(
            Statement=f"INSERT INTO \"test-partiql\" VALUE {{'pk': 'a', 'sk': {sk}, 'v': 1}}"
        )

    assert (
        _error_code(
            run, Statement="INSERT INTO \"test-partiql\" VALUE {'pk': 'a', 'sk': 1}"
        )[0]
        == "DuplicateItemException"
    )
    for statement in (
        "DELETE FROM \"test-partiql\" WHERE pk = 'a' AND sk = 1 AND v = 9",
        "UPDATE \"test-partiql\" SET v = 2 WHERE pk = 'a' AND sk = 3",
    ):
        assert (
            _error_code(run, Statement=statement)[0]
            == "ConditionalCheckFailedException"
        )

    code, response = _error_code(
        dynamodb_client.execute_transaction,
        TransactStatements=[
            {
                "Statement": "UPDATE \"test-partiql\" SET v = 5 WHERE pk = 'a' AND sk = 1"
            },
            {"Statement": "INSERT INTO \"test-partiql\" VALUE {'pk': 'a', 'sk': 2}"},
        ],
    )
    assert code == "TransactionCanceledException"
    assert [r["Code"] for r in response["CancellationReasons"]] == [
        "None",
        "DuplicateItem",
    ]
    batch = dynamodb_client.batch_execute_statement(
        Statements=[
            {"Statement": "INSERT INTO \"test-partiql\" VALUE {'pk': 'a', 'sk': 2}"}
        ]
    )
    assert batch["Responses"][0]["Error"]["Code"] == "DuplicateItem"

    items = run(
        Statement='SELECT * FROM "test-partiql" WHERE pk = ?', Parameters=[{"S": "a"}]
    )["Items"]
    assert [(i["sk"]["N"], i["v"]["N"]) for i in items] == [("1", "1"), ("2", "1")]


def _keyed_table(client, name, key_type="S"):
    client.create_table(
        TableName=name,
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": key_type}],
        BillingMode="PAY_PER_REQUEST",
    )


def test_backup_restores_the_table_it_was_made_from(dynamodb_client):
    _keyed_table(dynamodb_client, "test-backup-source")
    dynamodb_client.put_item(TableName="test-backup-source", Item={"pk": {"S": "a"}})
    arn = dynamodb_client.create_backup(
        TableName="test-backup-source", BackupName="nightly"
    )["BackupDetails"]["BackupArn"]
    dynamodb_client.put_item(
        TableName="test-backup-source", Item={"pk": {"S": "later"}}
    )

    listed = dynamodb_client.list_backups(TableName="test-backup-source")
    assert [b["BackupArn"] for b in listed["BackupSummaries"]] == [arn]
    described = dynamodb_client.describe_backup(BackupArn=arn)["BackupDescription"]
    assert described["SourceTableDetails"]["ItemCount"] == 1

    restored = dynamodb_client.restore_table_from_backup(
        TargetTableName="test-backup-target", BackupArn=arn
    )["TableDescription"]
    assert restored["TableName"] == "test-backup-target"
    items = dynamodb_client.scan(TableName="test-backup-target")["Items"]
    assert items == [{"pk": {"S": "a"}}]
    with pytest.raises(dynamodb_client.exceptions.TableAlreadyExistsException):
        dynamodb_client.restore_table_from_backup(
            TargetTableName="test-backup-target", BackupArn=arn
        )
    dynamodb_client.restore_table_to_point_in_time(
        SourceTableName="test-backup-source",
        TargetTableName="test-pitr-target",
        UseLatestRestorableTime=True,
    )
    assert dynamodb_client.scan(TableName="test-pitr-target")["Count"] == 2

    dynamodb_client.delete_backup(BackupArn=arn)
    with pytest.raises(dynamodb_client.exceptions.BackupNotFoundException):
        dynamodb_client.restore_table_from_backup(
            TargetTableName="test-backup-gone", BackupArn=arn
        )


def test_export_and_import_do_not_claim_success(dynamodb_client):
    with pytest.raises(ClientError):
        dynamodb_client.export_table_to_point_in_time(
            TableArn="arn:aws:dynamodb:us-east-1:000000000000:table/t", S3Bucket="b"
        )
    with pytest.raises(ClientError):
        dynamodb_client.import_table(
            S3BucketSource={"S3Bucket": "b"},
            InputFormat="CSV",
            TableCreationParameters={
                "TableName": "test-imported",
                "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
                "BillingMode": "PAY_PER_REQUEST",
            },
        )
    assert "test-imported" not in dynamodb_client.list_tables()["TableNames"]


def test_update_table_adds_and_removes_an_index(dynamodb_client):
    _keyed_table(dynamodb_client, "test-add-index")
    dynamodb_client.put_item(
        TableName="test-add-index", Item={"pk": {"S": "a"}, "g": {"S": "x"}}
    )
    dynamodb_client.update_table(
        TableName="test-add-index",
        AttributeDefinitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "g", "AttributeType": "S"},
        ],
        GlobalSecondaryIndexUpdates=[
            {
                "Create": {
                    "IndexName": "by-g",
                    "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
                    "Projection": {"ProjectionType": "ALL"},
                }
            }
        ],
    )
    found = dynamodb_client.query(
        TableName="test-add-index",
        IndexName="by-g",
        KeyConditionExpression="g = :g",
        ExpressionAttributeValues={":g": {"S": "x"}},
    )
    assert found["Count"] == 1
    dynamodb_client.update_table(
        TableName="test-add-index",
        GlobalSecondaryIndexUpdates=[{"Delete": {"IndexName": "by-g"}}],
    )
    table = dynamodb_client.describe_table(TableName="test-add-index")["Table"]
    assert "GlobalSecondaryIndexes" not in table


def test_client_request_token_applies_a_transaction_once(dynamodb_client):
    _keyed_table(dynamodb_client, "test-token")

    def add(amount):
        dynamodb_client.transact_write_items(
            ClientRequestToken="same-token",
            TransactItems=[
                {
                    "Update": {
                        "TableName": "test-token",
                        "Key": {"pk": {"S": "a"}},
                        "UpdateExpression": "ADD v :n",
                        "ExpressionAttributeValues": {":n": {"N": amount}},
                    }
                }
            ],
        )

    add("1")
    add("1")
    with pytest.raises(dynamodb_client.exceptions.IdempotentParameterMismatchException):
        add("2")
    item = dynamodb_client.get_item(TableName="test-token", Key={"pk": {"S": "a"}})
    assert item["Item"]["v"]["N"] == "1"


def test_number_key_has_one_spelling(dynamodb_client):
    _keyed_table(dynamodb_client, "test-number-key", "N")
    for spelling in ("1", "1.0"):
        dynamodb_client.put_item(
            TableName="test-number-key", Item={"pk": {"N": spelling}}
        )
    assert dynamodb_client.scan(TableName="test-number-key")["Count"] == 1
