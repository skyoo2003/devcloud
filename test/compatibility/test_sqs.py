import json
import time

import pytest
from botocore.exceptions import ClientError, ParamValidationError


def test_create_queue(sqs_client):
    response = sqs_client.create_queue(QueueName="test-create-queue")
    assert "QueueUrl" in response
    assert "test-create-queue" in response["QueueUrl"]


def test_send_and_receive_message(sqs_client):
    response = sqs_client.create_queue(QueueName="test-msg-queue")
    queue_url = response["QueueUrl"]

    sqs_client.send_message(QueueUrl=queue_url, MessageBody="hello world")

    msgs = sqs_client.receive_message(QueueUrl=queue_url, MaxNumberOfMessages=1)
    assert len(msgs["Messages"]) == 1
    assert msgs["Messages"][0]["Body"] == "hello world"


def test_delete_message(sqs_client):
    response = sqs_client.create_queue(QueueName="test-del-msg-queue")
    queue_url = response["QueueUrl"]

    sqs_client.send_message(QueueUrl=queue_url, MessageBody="to delete")
    msgs = sqs_client.receive_message(QueueUrl=queue_url)
    receipt = msgs["Messages"][0]["ReceiptHandle"]

    sqs_client.delete_message(QueueUrl=queue_url, ReceiptHandle=receipt)


def test_list_queues(sqs_client):
    sqs_client.create_queue(QueueName="test-list-q1")
    sqs_client.create_queue(QueueName="test-list-q2")
    response = sqs_client.list_queues()
    urls = response.get("QueueUrls", [])
    assert any("test-list-q1" in u for u in urls)
    assert any("test-list-q2" in u for u in urls)


def test_delete_queue(sqs_client):
    response = sqs_client.create_queue(QueueName="test-del-queue")
    queue_url = response["QueueUrl"]
    sqs_client.delete_queue(QueueUrl=queue_url)


def test_send_to_nonexistent_queue(sqs_client):
    url = "http://localhost:4747/000000000000/no-such-queue"
    entry = {"Id": "1", "ReceiptHandle": "x"}
    calls = [
        lambda: sqs_client.send_message(QueueUrl=url, MessageBody="test"),
        lambda: sqs_client.send_message_batch(
            QueueUrl=url, Entries=[{"Id": "1", "MessageBody": "test"}]
        ),
        lambda: sqs_client.receive_message(QueueUrl=url),
        lambda: sqs_client.get_queue_url(QueueName="no-such-queue"),
        lambda: sqs_client.delete_message(QueueUrl=url, ReceiptHandle="x"),
        lambda: sqs_client.delete_message_batch(QueueUrl=url, Entries=[entry]),
        lambda: sqs_client.change_message_visibility(
            QueueUrl=url, ReceiptHandle="x", VisibilityTimeout=0
        ),
        lambda: sqs_client.change_message_visibility_batch(
            QueueUrl=url, Entries=[{**entry, "VisibilityTimeout": 0}]
        ),
    ]
    for call in calls:
        with pytest.raises(sqs_client.exceptions.QueueDoesNotExist) as exc:
            call()
        error = exc.value.response["Error"]
        assert error["Code"] == "AWS.SimpleQueueService.NonExistentQueue"
        assert error["QueryErrorCode"] == "QueueDoesNotExist"


def test_get_queue_attributes(sqs_client):
    resp = sqs_client.create_queue(QueueName="attr-queue")
    url = resp["QueueUrl"]
    attrs = sqs_client.get_queue_attributes(QueueUrl=url, AttributeNames=["All"])
    assert "Attributes" in attrs
    assert "QueueArn" in attrs["Attributes"]


def test_set_queue_attributes(sqs_client):
    resp = sqs_client.create_queue(QueueName="setattr-queue")
    url = resp["QueueUrl"]
    sqs_client.set_queue_attributes(
        QueueUrl=url, Attributes={"VisibilityTimeout": "60"}
    )
    attrs = sqs_client.get_queue_attributes(
        QueueUrl=url, AttributeNames=["VisibilityTimeout"]
    )
    assert attrs["Attributes"]["VisibilityTimeout"] == "60"


def test_send_message_with_attributes(sqs_client):
    resp = sqs_client.create_queue(QueueName="msgattr-queue")
    url = resp["QueueUrl"]
    sqs_client.send_message(
        QueueUrl=url,
        MessageBody="with attrs",
        MessageAttributes={"color": {"StringValue": "blue", "DataType": "String"}},
    )
    msgs = sqs_client.receive_message(QueueUrl=url, MessageAttributeNames=["All"])
    assert msgs["Messages"][0]["MessageAttributes"]["color"]["StringValue"] == "blue"


def test_purge_queue(sqs_client):
    resp = sqs_client.create_queue(QueueName="purge-queue")
    url = resp["QueueUrl"]
    sqs_client.send_message(QueueUrl=url, MessageBody="m1")
    sqs_client.send_message(QueueUrl=url, MessageBody="m2")
    sqs_client.purge_queue(QueueUrl=url)
    msgs = sqs_client.receive_message(QueueUrl=url)
    assert msgs.get("Messages", []) == []


def test_create_duplicate_queue(sqs_client):
    def policy(sid, action):
        statement = {"Sid": sid, "Effect": "Allow", "Principal": "*", "Action": action}
        return json.dumps({"Version": "2012-10-17", "Statement": [statement]})

    given = {
        "Attributes": {
            "VisibilityTimeout": "45",
            "DelaySeconds": "3",
            "Policy": policy("a", "sqs:SendMessage"),
        },
        "tags": {"team": "a"},
    }
    url = sqs_client.create_queue(QueueName="dup-queue", **given)["QueueUrl"]
    for same in (
        given,
        {},
        {"Attributes": {"VisibilityTimeout": "45"}},
        {"Attributes": {"MaximumMessageSize": "1048576"}},
        {"Attributes": {"SqsManagedSseEnabled": "true"}},
        {"Attributes": {"Policy": policy("b", "sqs:SendMessage")}},
    ):
        assert sqs_client.create_queue(QueueName="dup-queue", **same)["QueueUrl"] == url
    for different, what in (
        ({"Attributes": {"VisibilityTimeout": "46"}}, "attribute VisibilityTimeout"),
        ({"Attributes": {"DelaySeconds": "0"}}, "attribute DelaySeconds"),
        (
            {"Attributes": {"Policy": policy("a", "sqs:ReceiveMessage")}},
            "attribute Policy",
        ),
        ({"tags": {"team": "b"}}, "tags"),
        ({"tags": {"team": "a", "extra": "x"}}, "tags"),
    ):
        with pytest.raises(sqs_client.exceptions.QueueNameExists) as exc:
            sqs_client.create_queue(QueueName="dup-queue", **different)
        error = exc.value.response["Error"]
        assert error["Code"] == "QueueAlreadyExists"
        assert f"a different value for {what}" in error["Message"]


def test_send_message_batch(sqs_client):
    q = sqs_client.create_queue(QueueName="batch-q")
    url = q["QueueUrl"]
    resp = sqs_client.send_message_batch(
        QueueUrl=url,
        Entries=[
            {"Id": "1", "MessageBody": "msg1"},
            {"Id": "2", "MessageBody": "msg2"},
        ],
    )
    assert len(resp["Successful"]) == 2


def test_delete_message_batch(sqs_client):
    q = sqs_client.create_queue(QueueName="delbatch-q")
    url = q["QueueUrl"]
    sqs_client.send_message(QueueUrl=url, MessageBody="a")
    sqs_client.send_message(QueueUrl=url, MessageBody="b")
    msgs = sqs_client.receive_message(QueueUrl=url, MaxNumberOfMessages=2)["Messages"]
    resp = sqs_client.delete_message_batch(
        QueueUrl=url,
        Entries=[
            {"Id": str(i), "ReceiptHandle": m["ReceiptHandle"]}
            for i, m in enumerate(msgs)
        ],
    )
    assert len(resp["Successful"]) == 2


def test_change_message_visibility(sqs_client):
    q = sqs_client.create_queue(QueueName="vis-q")
    url = q["QueueUrl"]
    sqs_client.send_message(QueueUrl=url, MessageBody="test")
    msgs = sqs_client.receive_message(QueueUrl=url)["Messages"]
    sqs_client.change_message_visibility(
        QueueUrl=url,
        ReceiptHandle=msgs[0]["ReceiptHandle"],
        VisibilityTimeout=0,
    )
    msgs2 = sqs_client.receive_message(QueueUrl=url)
    assert len(msgs2.get("Messages", [])) >= 1


def test_queue_tags(sqs_client):
    q = sqs_client.create_queue(QueueName="tag-q")
    url = q["QueueUrl"]
    sqs_client.tag_queue(QueueUrl=url, Tags={"env": "test"})
    resp = sqs_client.list_queue_tags(QueueUrl=url)
    assert resp["Tags"]["env"] == "test"
    sqs_client.untag_queue(QueueUrl=url, TagKeys=["env"])


def test_fifo_queue(sqs_client):
    q = sqs_client.create_queue(
        QueueName="test.fifo",
        Attributes={"FifoQueue": "true", "ContentBasedDeduplication": "true"},
    )
    url = q["QueueUrl"]
    sqs_client.send_message(
        QueueUrl=url,
        MessageBody="fifo-msg",
        MessageGroupId="group1",
    )
    msgs = sqs_client.receive_message(QueueUrl=url)
    assert len(msgs["Messages"]) == 1
    assert msgs["Messages"][0]["Body"] == "fifo-msg"


def test_fifo_dedup(sqs_client):
    q = sqs_client.create_queue(
        QueueName="dedup.fifo",
        Attributes={"FifoQueue": "true"},
    )
    url = q["QueueUrl"]
    sqs_client.send_message(
        QueueUrl=url,
        MessageBody="msg1",
        MessageGroupId="g1",
        MessageDeduplicationId="dup1",
    )
    sqs_client.send_message(
        QueueUrl=url,
        MessageBody="msg1-dup",
        MessageGroupId="g1",
        MessageDeduplicationId="dup1",
    )
    msgs = sqs_client.receive_message(QueueUrl=url, MaxNumberOfMessages=10)
    assert len(msgs["Messages"]) == 1


def test_fifo_group_waits_for_message_in_flight(sqs_client):
    url = sqs_client.create_queue(
        QueueName="group-order.fifo",
        Attributes={"FifoQueue": "true", "ContentBasedDeduplication": "true"},
    )["QueueUrl"]
    for body in ("1", "2"):
        sqs_client.send_message(QueueUrl=url, MessageBody=body, MessageGroupId="g")
    first = sqs_client.receive_message(
        QueueUrl=url, MessageSystemAttributeNames=["All"]
    )["Messages"][0]
    assert first["Body"] == "1"
    assert first["Attributes"]["ApproximateReceiveCount"] == "1"
    assert not sqs_client.receive_message(QueueUrl=url).get("Messages")

    sqs_client.delete_message(QueueUrl=url, ReceiptHandle=first["ReceiptHandle"])
    second = sqs_client.receive_message(QueueUrl=url)["Messages"]
    assert [m["Body"] for m in second] == ["2"]


def test_fifo_send_without_required_ids(sqs_client):
    url = sqs_client.create_queue(
        QueueName="required-ids.fifo", Attributes={"FifoQueue": "true"}
    )["QueueUrl"]
    good = {"MessageBody": "m", "MessageGroupId": "g", "MessageDeduplicationId": "d"}
    for missing, code in (
        ("MessageGroupId", "MissingParameter"),
        ("MessageDeduplicationId", "InvalidParameterValue"),
    ):
        bad = {k: v for k, v in good.items() if k != missing}
        with pytest.raises(ClientError) as exc:
            sqs_client.send_message(QueueUrl=url, **bad)
        assert exc.value.response["Error"]["Code"] == code
        # A batch fails as a whole: the good entry is not sent either.
        with pytest.raises(ClientError) as exc:
            sqs_client.send_message_batch(
                QueueUrl=url, Entries=[{"Id": "1", **good}, {"Id": "2", **bad}]
            )
        assert exc.value.response["Error"]["Code"] == "InvalidParameterValue"
    assert not sqs_client.receive_message(QueueUrl=url).get("Messages")


def test_long_poll_returns_when_delay_ends(sqs_client):
    url = sqs_client.create_queue(QueueName="delay-queue")["QueueUrl"]
    sent = time.monotonic()
    sqs_client.send_message(QueueUrl=url, MessageBody="later", DelaySeconds=1)
    assert not sqs_client.receive_message(QueueUrl=url).get("Messages")
    msgs = sqs_client.receive_message(QueueUrl=url, WaitTimeSeconds=10)["Messages"]
    assert msgs[0]["Body"] == "later"
    assert 0.9 < time.monotonic() - sent < 5


def _queue_arn(sqs_client, url):
    return sqs_client.get_queue_attributes(QueueUrl=url, AttributeNames=["QueueArn"])[
        "Attributes"
    ]["QueueArn"]


def _wire_to_dlq(sqs_client, src_url, dlq_arn):
    sqs_client.set_queue_attributes(
        QueueUrl=src_url,
        Attributes={
            "RedrivePolicy": json.dumps(
                {"deadLetterTargetArn": dlq_arn, "maxReceiveCount": 1}
            )
        },
    )


def _redrive_pair(sqs_client, src_name, dlq_name):
    """Create a source queue wired to a DLQ (maxReceiveCount=1); return (src_url, dlq_url, dlq_arn)."""
    src = sqs_client.create_queue(QueueName=src_name)["QueueUrl"]
    dlq = sqs_client.create_queue(QueueName=dlq_name)["QueueUrl"]
    dlq_arn = _queue_arn(sqs_client, dlq)
    _wire_to_dlq(sqs_client, src, dlq_arn)
    return src, dlq, dlq_arn


def test_list_dead_letter_source_queues(sqs_client):
    src, dlq, _ = _redrive_pair(sqs_client, "dlq-src", "dlq-target")
    resp = sqs_client.list_dead_letter_source_queues(QueueUrl=dlq)
    urls = resp["queueUrls"]
    assert any("dlq-src" in u for u in urls)


def test_list_dead_letter_source_queues_no_sources(sqs_client):
    # A queue that exists but is not used as a DLQ returns an empty list.
    url = sqs_client.create_queue(QueueName="dlsq-no-sources")["QueueUrl"]
    resp = sqs_client.list_dead_letter_source_queues(QueueUrl=url)
    assert resp["queueUrls"] == []


def test_list_dead_letter_source_queues_nonexistent(sqs_client):
    with pytest.raises(ClientError) as exc:
        sqs_client.list_dead_letter_source_queues(
            QueueUrl="http://localhost:4747/000000000000/no-such-dlq"
        )
    assert (
        exc.value.response["Error"]["Code"] == "AWS.SimpleQueueService.NonExistentQueue"
    )


def test_list_dead_letter_source_queues_missing_queue_url(sqs_client):
    # QueueUrl is a required member, so omitting it is caught client-side by botocore; an
    # empty string passes that check and exercises the handler's MissingParameter path.
    with pytest.raises(ClientError) as exc:
        sqs_client.list_dead_letter_source_queues(QueueUrl="")
    assert exc.value.response["Error"]["Code"] == "MissingParameter"


def test_message_move_task_flow(sqs_client):
    src, dlq, dlq_arn = _redrive_pair(sqs_client, "mmt-src", "mmt-dlq")

    sqs_client.send_message(QueueUrl=src, MessageBody="redrive-me")
    # Exceed maxReceiveCount so the message is moved to the DLQ.
    sqs_client.receive_message(QueueUrl=src, VisibilityTimeout=0)
    sqs_client.receive_message(QueueUrl=src, VisibilityTimeout=0)

    handle = sqs_client.start_message_move_task(SourceArn=dlq_arn)["TaskHandle"]
    assert handle

    tasks = sqs_client.list_message_move_tasks(SourceArn=dlq_arn)["Results"]
    assert len(tasks) >= 1
    assert tasks[0]["SourceArn"] == dlq_arn

    # The synchronous redrive already completed, so there is no RUNNING task to cancel
    # (AWS only cancels running tasks).
    with pytest.raises(ClientError) as exc:
        sqs_client.cancel_message_move_task(TaskHandle=handle)
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"


def test_message_move_task_destination_routing(sqs_client):
    # Two sources share a DLQ; an explicit DestinationArn routes deterministically.
    src1, dlq, dlq_arn = _redrive_pair(sqs_client, "mmt-route-src1", "mmt-route-dlq")
    src2 = sqs_client.create_queue(QueueName="mmt-route-src2")["QueueUrl"]
    _wire_to_dlq(sqs_client, src2, dlq_arn)
    src2_arn = _queue_arn(sqs_client, src2)

    sqs_client.send_message(QueueUrl=dlq, MessageBody="to-src2")

    resp = sqs_client.start_message_move_task(
        SourceArn=dlq_arn, DestinationArn=src2_arn
    )
    assert "TaskHandle" in resp

    msgs = sqs_client.receive_message(QueueUrl=src2, MaxNumberOfMessages=10)
    assert len(msgs.get("Messages", [])) == 1
    assert msgs["Messages"][0]["Body"] == "to-src2"


def test_message_move_task_ambiguous_destination(sqs_client):
    # Two sources share a DLQ and no DestinationArn is given -> ambiguous.
    src1, dlq, dlq_arn = _redrive_pair(sqs_client, "mmt-amb-src1", "mmt-amb-dlq")
    src2 = sqs_client.create_queue(QueueName="mmt-amb-src2")["QueueUrl"]
    _wire_to_dlq(sqs_client, src2, dlq_arn)

    with pytest.raises(ClientError) as exc:
        sqs_client.start_message_move_task(SourceArn=dlq_arn)
    assert exc.value.response["Error"]["Code"] == "InvalidParameterValue"


def test_start_message_move_task_unsupported_source(sqs_client):
    # SourceArn must be a DLQ; a plain queue is rejected.
    url = sqs_client.create_queue(QueueName="mmt-not-a-dlq")["QueueUrl"]
    arn = _queue_arn(sqs_client, url)
    with pytest.raises(ClientError) as exc:
        sqs_client.start_message_move_task(SourceArn=arn)
    assert (
        exc.value.response["Error"]["Code"]
        == "AWS.SimpleQueueService.UnsupportedOperation"
    )


def test_start_message_move_task_requires_source_arn(sqs_client):
    # SourceArn is a required member, so botocore rejects the call client-side.
    with pytest.raises(ParamValidationError):
        sqs_client.start_message_move_task(
            DestinationArn="arn:aws:sqs:us-east-1:000000000000:x"
        )


def test_cancel_message_move_task_missing_handle(sqs_client):
    # An empty TaskHandle passes client validation and reaches the server handler.
    with pytest.raises(ClientError) as exc:
        sqs_client.cancel_message_move_task(TaskHandle="")
    assert exc.value.response["Error"]["Code"] == "MissingParameter"


def test_cancel_message_move_task_unknown_handle(sqs_client):
    with pytest.raises(ClientError) as exc:
        sqs_client.cancel_message_move_task(TaskHandle="does-not-exist")
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"


def test_list_message_move_tasks_requires_source_arn(sqs_client):
    # SourceArn is a required member, so botocore rejects the call client-side.
    with pytest.raises(ParamValidationError):
        sqs_client.list_message_move_tasks()


def test_list_message_move_tasks_max_results_semantics(sqs_client):
    _, _, dlq_arn = _redrive_pair(sqs_client, "mmt-max-src", "mmt-max-dlq")

    # Start more tasks than the per-source cap (each start succeeds even with an empty DLQ).
    for _ in range(15):
        sqs_client.start_message_move_task(SourceArn=dlq_arn)

    def count(**kw):
        return len(
            sqs_client.list_message_move_tasks(SourceArn=dlq_arn, **kw)["Results"]
        )

    # Default and non-positive values fall back to AWS's documented default of 1.
    assert count() == 1
    assert count(MaxResults=0) == 1
    assert count(MaxResults=-5) == 1
    # A positive value below the cap is honored; above it is clamped.
    assert count(MaxResults=7) == 7
    assert count(MaxResults=25) == 10


ATTRIBUTES = {
    "Author": {"DataType": "String", "StringValue": "Jane Doe"},
    "Count": {"DataType": "Number", "StringValue": "42"},
    "Blob": {"DataType": "Binary", "BinaryValue": b"\x00\x01\x02\x03\xff"},
    "Kind": {"DataType": "String.invoice", "StringValue": "résumé"},
}


def test_message_attributes_round_trip(sqs_client):
    url = sqs_client.create_queue(
        QueueName="attributes", Attributes={"VisibilityTimeout": "0"}
    )["QueueUrl"]
    # Digests recorded from AWS.
    digest = "3c3fb8b2413970989955f399ac946779"
    sent = sqs_client.send_message(
        QueueUrl=url, MessageBody="m", MessageAttributes=ATTRIBUTES
    )
    assert sent["MD5OfMessageAttributes"] == digest

    def receive(*names):
        return sqs_client.receive_message(
            QueueUrl=url, MessageAttributeNames=list(names)
        )["Messages"][0]

    for names in (["All"], [".*"], list(ATTRIBUTES)):
        message = receive(*names)
        assert message["MessageAttributes"] == ATTRIBUTES
        assert message["MD5OfMessageAttributes"] == digest
    for names in ([], ["Other"], ["count"]):
        message = receive(*names)
        assert "MessageAttributes" not in message
        assert "MD5OfMessageAttributes" not in message
    assert set(receive("Blob", "Auth.*")["MessageAttributes"]) == {"Blob", "Author"}

    sqs_client.purge_queue(QueueUrl=url)
    batch = sqs_client.send_message_batch(
        QueueUrl=url,
        Entries=[
            {
                "Id": "1",
                "MessageBody": "b",
                "MessageAttributes": {
                    "Count": {"DataType": "Number", "StringValue": "7"},
                    "Blob": {"DataType": "Binary", "BinaryValue": b"\xff"},
                },
            }
        ],
    )
    digest = "c672ab3c9518fc521ab7a30470b97de8"
    assert batch["Successful"][0]["MD5OfMessageAttributes"] == digest
    assert receive("All")["MD5OfMessageAttributes"] == digest


def test_delete_with_old_or_used_receipt_handle(sqs_client):
    url = sqs_client.create_queue(QueueName="old-handles")["QueueUrl"]
    sqs_client.send_message(QueueUrl=url, MessageBody="m")
    old, new = (
        sqs_client.receive_message(QueueUrl=url, VisibilityTimeout=0)["Messages"][0][
            "ReceiptHandle"
        ]
        for _ in range(2)
    )
    sqs_client.delete_message(QueueUrl=url, ReceiptHandle=old)
    assert sqs_client.receive_message(QueueUrl=url, VisibilityTimeout=0)["Messages"]
    current = sqs_client.receive_message(QueueUrl=url)["Messages"][0]["ReceiptHandle"]
    for _ in range(2):
        sqs_client.delete_message(QueueUrl=url, ReceiptHandle=current)
    batch = sqs_client.delete_message_batch(
        QueueUrl=url,
        Entries=[
            {"Id": "used", "ReceiptHandle": current},
            {"Id": "old", "ReceiptHandle": new},
            {"Id": "forged", "ReceiptHandle": "AQEBnot-a-real-handle"},
        ],
    )
    assert [e["Id"] for e in batch["Successful"]] == ["used", "old"]
    assert [e["Code"] for e in batch["Failed"]] == ["ReceiptHandleIsInvalid"]

    with pytest.raises(ClientError) as exc:
        sqs_client.change_message_visibility(
            QueueUrl=url, ReceiptHandle=current, VisibilityTimeout=0
        )
    assert exc.value.response["Error"]["Code"] == "InvalidParameterValue"
    other = sqs_client.create_queue(QueueName="old-handles-other")["QueueUrl"]
    forged = current[:-1] + ("0" if current[-1] != "0" else "1")
    for queue, handle in ((url, "forged"), (url, forged), (other, current)):
        for call in (
            lambda **kw: sqs_client.delete_message(**kw),
            lambda **kw: sqs_client.change_message_visibility(
                VisibilityTimeout=0, **kw
            ),
        ):
            with pytest.raises(sqs_client.exceptions.ReceiptHandleIsInvalid) as exc:
                call(QueueUrl=queue, ReceiptHandle=handle)
            assert exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 404


def test_fifo_receipt_handle_expires(sqs_client):
    url = sqs_client.create_queue(
        QueueName="handle-expiry.fifo",
        Attributes={"FifoQueue": "true", "ContentBasedDeduplication": "true"},
    )["QueueUrl"]
    sqs_client.send_message(QueueUrl=url, MessageBody="m", MessageGroupId="g")

    def receive():
        return sqs_client.receive_message(QueueUrl=url)["Messages"][0]["ReceiptHandle"]

    old = receive()
    sqs_client.change_message_visibility(
        QueueUrl=url, ReceiptHandle=old, VisibilityTimeout=0
    )
    for received_again in (False, True):
        current = receive() if received_again else None
        with pytest.raises(ClientError) as exc:
            sqs_client.delete_message(QueueUrl=url, ReceiptHandle=old)
        error = exc.value.response["Error"]
        assert error["Code"] == "InvalidParameterValue"
        assert "The receipt handle has expired." in error["Message"]
    for _ in range(2):
        sqs_client.delete_message(QueueUrl=url, ReceiptHandle=current)


def test_empty_redrive_policy_turns_dead_lettering_off(sqs_client):
    dlq = sqs_client.create_queue(QueueName="policy-off-dlq")["QueueUrl"]
    url = sqs_client.create_queue(QueueName="policy-off")["QueueUrl"]
    _wire_to_dlq(sqs_client, url, _queue_arn(sqs_client, dlq))
    sqs_client.set_queue_attributes(QueueUrl=url, Attributes={"RedrivePolicy": ""})
    attributes = sqs_client.get_queue_attributes(QueueUrl=url, AttributeNames=["All"])
    assert "RedrivePolicy" not in attributes["Attributes"]
    assert not sqs_client.list_dead_letter_source_queues(QueueUrl=dlq)["queueUrls"]
    sqs_client.send_message(QueueUrl=url, MessageBody="stays")
    for _ in range(3):
        messages = sqs_client.receive_message(QueueUrl=url, VisibilityTimeout=0)
        assert [m["Body"] for m in messages["Messages"]] == ["stays"]

    with pytest.raises(sqs_client.exceptions.InvalidAttributeValue):
        sqs_client.set_queue_attributes(
            QueueUrl=url, Attributes={"RedrivePolicy": "not-json"}
        )


def test_message_attributes_survive_dead_lettering(sqs_client):
    dlq = sqs_client.create_queue(QueueName="attributes-dlq")["QueueUrl"]
    url = sqs_client.create_queue(QueueName="attributes-source")["QueueUrl"]
    _wire_to_dlq(sqs_client, url, _queue_arn(sqs_client, dlq))
    sqs_client.send_message(QueueUrl=url, MessageBody="m", MessageAttributes=ATTRIBUTES)
    while sqs_client.receive_message(QueueUrl=url, VisibilityTimeout=0).get("Messages"):
        pass
    moved = sqs_client.receive_message(
        QueueUrl=dlq, MessageAttributeNames=["All"], VisibilityTimeout=0
    )["Messages"][0]
    assert moved["MessageAttributes"] == ATTRIBUTES
