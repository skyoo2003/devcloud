import os

import pytest
from botocore.exceptions import ClientError
from test_upgrade import Server


def test_create_and_describe_stream(kinesis_client):
    kinesis_client.create_stream(StreamName="compat-stream", ShardCount=1)

    resp = kinesis_client.describe_stream(StreamName="compat-stream")
    desc = resp["StreamDescription"]
    assert desc["StreamName"] == "compat-stream"
    assert desc["StreamStatus"] in ("CREATING", "ACTIVE")


def test_list_streams(kinesis_client):
    kinesis_client.create_stream(StreamName="list-stream-1", ShardCount=1)
    resp = kinesis_client.list_streams()
    assert "StreamNames" in resp
    assert "list-stream-1" in resp["StreamNames"]


def test_describe_stream_summary(kinesis_client):
    kinesis_client.create_stream(StreamName="summary-stream", ShardCount=1)
    resp = kinesis_client.describe_stream_summary(StreamName="summary-stream")
    assert "StreamDescriptionSummary" in resp
    assert resp["StreamDescriptionSummary"]["StreamName"] == "summary-stream"


def test_delete_stream(kinesis_client):
    kinesis_client.create_stream(StreamName="del-stream", ShardCount=1)
    kinesis_client.delete_stream(StreamName="del-stream")

    with pytest.raises(ClientError):
        kinesis_client.describe_stream(StreamName="del-stream")


def _keys(client, stream, shard):
    """Read a shard as a consumer does, until it is closed or empty."""
    iterator = client.get_shard_iterator(
        StreamName=stream, ShardId=shard, ShardIteratorType="TRIM_HORIZON"
    )["ShardIterator"]
    keys = []
    while iterator:
        page = client.get_records(ShardIterator=iterator, Limit=3)
        keys += [r["PartitionKey"] for r in page["Records"]]
        iterator = page.get("NextShardIterator")
        if not page["Records"]:
            break
    return keys, iterator


def test_resharding_keeps_unread_records(kinesis_client):
    stream = "reshard-stream"
    kinesis_client.create_stream(StreamName=stream, ShardCount=2)
    kinesis_client.get_waiter("stream_exists").wait(StreamName=stream)
    records = [{"PartitionKey": f"key-{i}", "Data": b"x"} for i in range(20)]
    put = kinesis_client.put_records(StreamName=stream, Records=records)
    assert put["FailedRecordCount"] == 0
    first, second = kinesis_client.list_shards(StreamName=stream)["Shards"]

    kinesis_client.merge_shards(
        StreamName=stream,
        ShardToMerge=first["ShardId"],
        AdjacentShardToMerge=second["ShardId"],
    )
    merged = kinesis_client.list_shards(
        StreamName=stream, ShardFilter={"Type": "AT_LATEST"}
    )["Shards"]
    assert [s["ParentShardId"] for s in merged] == [first["ShardId"]]
    assert merged[0]["AdjacentParentShardId"] == second["ShardId"]
    assert merged[0]["HashKeyRange"] == {
        "StartingHashKey": "0",
        "EndingHashKey": str(2**128 - 1),
    }
    kinesis_client.split_shard(
        StreamName=stream,
        ShardToSplit=merged[0]["ShardId"],
        NewStartingHashKey=str(2**100),
    )
    kinesis_client.update_shard_count(
        StreamName=stream, TargetShardCount=1, ScalingType="UNIFORM_SCALING"
    )

    shards = kinesis_client.describe_stream(StreamName=stream)["StreamDescription"][
        "Shards"
    ]
    closed = [s for s in shards if "EndingSequenceNumber" in s["SequenceNumberRange"]]
    assert (len(shards), len(closed)) == (6, 5)
    read = []
    for shard in closed:
        keys, iterator = _keys(kinesis_client, stream, shard["ShardId"])
        assert iterator is None
        read += keys
    assert sorted(read) == sorted(r["PartitionKey"] for r in records)

    with pytest.raises(kinesis_client.exceptions.InvalidArgumentException):
        kinesis_client.split_shard(
            StreamName=stream, ShardToSplit=first["ShardId"], NewStartingHashKey="5"
        )


def test_stream_accepts_records_after_restart(tmp_path):
    binary = os.environ.get("DEVCLOUD_BIN")
    if not binary:
        pytest.skip("DEVCLOUD_BIN is not set")
    with Server(binary, tmp_path) as server:
        client = server.client("kinesis")
        client.create_stream(StreamName="s", ShardCount=2)
        client.update_shard_count(
            StreamName="s", TargetShardCount=1, ScalingType="UNIFORM_SCALING"
        )
        before = client.list_shards(StreamName="s")["Shards"]
    with Server(binary, tmp_path) as server:
        client = server.client("kinesis")
        assert client.list_shards(StreamName="s")["Shards"] == before
        shard = client.put_record(StreamName="s", PartitionKey="k", Data=b"x")
        assert _keys(client, "s", shard["ShardId"])[0] == ["k"]
