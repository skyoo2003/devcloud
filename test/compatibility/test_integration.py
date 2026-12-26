"""Cross-service integration tests: S3 → SQS/Lambda, SQS → Lambda."""

import json
import time


def test_s3_to_sqs_notification(s3_client, sqs_client):
    """Test that S3 events reach SQS when notification is configured."""
    q = sqs_client.create_queue(QueueName="s3-events")
    queue_url = q["QueueUrl"]
    queue_arn = "arn:aws:sqs:us-east-1:000000000000:s3-events"

    s3_client.create_bucket(Bucket="notify-bucket")
    s3_client.put_bucket_notification_configuration(
        Bucket="notify-bucket",
        NotificationConfiguration={
            "QueueConfigurations": [
                {
                    "QueueArn": queue_arn,
                    "Events": ["s3:ObjectCreated:*"],
                }
            ],
        },
    )

    # PutObject should trigger a notification.
    s3_client.put_object(Bucket="notify-bucket", Key="test.txt", Body=b"hello")

    # Poll SQS for the notification message (allow up to 3s for delivery).
    msgs = None
    for _ in range(6):
        time.sleep(0.5)
        result = sqs_client.receive_message(
            QueueUrl=queue_url, MaxNumberOfMessages=1, WaitTimeSeconds=0
        )
        if result.get("Messages"):
            msgs = result["Messages"]
            break

    assert msgs is not None, "No notification message received in SQS"
    body = msgs[0]["Body"]
    payload = json.loads(body)
    records = payload.get("Records", [])
    assert len(records) >= 1
    record = records[0]
    assert record["eventSource"] == "aws:s3"
    assert "ObjectCreated" in record["eventName"]
    assert record["s3"]["bucket"]["name"] == "notify-bucket"
    assert record["s3"]["object"]["key"] == "test.txt"


def test_s3_delete_notification(s3_client, sqs_client):
    """Test that S3 DeleteObject emits an ObjectRemoved notification."""
    q = sqs_client.create_queue(QueueName="s3-delete-events")
    queue_url = q["QueueUrl"]
    queue_arn = "arn:aws:sqs:us-east-1:000000000000:s3-delete-events"

    s3_client.create_bucket(Bucket="notify-delete-bucket")
    s3_client.put_bucket_notification_configuration(
        Bucket="notify-delete-bucket",
        NotificationConfiguration={
            "QueueConfigurations": [
                {
                    "QueueArn": queue_arn,
                    "Events": ["s3:ObjectRemoved:*"],
                }
            ],
        },
    )

    # Create then delete an object.
    s3_client.put_object(Bucket="notify-delete-bucket", Key="del.txt", Body=b"bye")
    s3_client.delete_object(Bucket="notify-delete-bucket", Key="del.txt")

    msgs = None
    for _ in range(6):
        time.sleep(0.5)
        result = sqs_client.receive_message(
            QueueUrl=queue_url, MaxNumberOfMessages=5, WaitTimeSeconds=0
        )
        # Filter for delete events specifically.
        for msg in result.get("Messages", []):
            payload = json.loads(msg["Body"])
            for rec in payload.get("Records", []):
                if "ObjectRemoved" in rec.get("eventName", ""):
                    msgs = [msg]
                    break
            if msgs:
                break

    assert msgs is not None, "No ObjectRemoved notification received in SQS"


def _s3_events(sqs_client, queue_url, count):
    """Return the (event name, key) pairs that arrive, after the expected count."""
    events = []
    for _ in range(20):
        received = sqs_client.receive_message(
            QueueUrl=queue_url, MaxNumberOfMessages=10, WaitTimeSeconds=0
        )
        for message in received.get("Messages", []):
            for record in json.loads(message["Body"])["Records"]:
                events.append((record["eventName"], record["s3"]["object"]["key"]))
        if len(events) >= count:
            break
        time.sleep(0.25)
    return sorted(events)


def test_s3_notification_event_names_and_filters(s3_client, sqs_client):
    bucket = "notify-filter-bucket"
    urls, configurations = {}, []
    for name, event, rules in (
        ("s3-exact", "s3:ObjectCreated:Put", {}),
        ("s3-filtered", "s3:ObjectCreated:*", {"prefix": "images/", "suffix": ".jpg"}),
        ("s3-removed", "s3:ObjectRemoved:Delete", {}),
    ):
        urls[name] = sqs_client.create_queue(QueueName=name)["QueueUrl"]
        configuration = {
            "Id": name,
            "QueueArn": f"arn:aws:sqs:us-east-1:000000000000:{name}",
            "Events": [event],
        }
        if rules:
            filter_rules = [{"Name": n, "Value": v} for n, v in rules.items()]
            configuration["Filter"] = {"Key": {"FilterRules": filter_rules}}
        configurations.append(configuration)
    s3_client.create_bucket(Bucket=bucket)
    s3_client.put_bucket_notification_configuration(
        Bucket=bucket,
        NotificationConfiguration={"QueueConfigurations": configurations},
    )
    stored = s3_client.get_bucket_notification_configuration(Bucket=bucket)
    assert stored["QueueConfigurations"] == configurations

    keys = ["images/red flower+é.jpg", "images/a.png", "logs/a.jpg"]
    for key in keys:
        s3_client.put_object(Bucket=bucket, Key=key, Body=b"x")
    s3_client.copy_object(
        Bucket=bucket, Key="images/copy.jpg", CopySource=f"{bucket}/logs/a.jpg"
    )
    s3_client.delete_objects(
        Bucket=bucket,
        Delete={"Objects": [{"Key": key} for key in keys + ["absent"]]},
    )

    encoded = ["images/red+flower%2B%C3%A9.jpg", "images/a.png", "logs/a.jpg"]
    assert _s3_events(sqs_client, urls["s3-removed"], 3) == sorted(
        ("ObjectRemoved:Delete", key) for key in encoded
    )
    assert _s3_events(sqs_client, urls["s3-exact"], 3) == sorted(
        ("ObjectCreated:Put", key) for key in encoded
    )
    assert _s3_events(sqs_client, urls["s3-filtered"], 2) == [
        ("ObjectCreated:Copy", "images/copy.jpg"),
        ("ObjectCreated:Put", encoded[0]),
    ]


def test_s3_to_sns_notification(s3_client, sns_client, sqs_client):
    topic = sns_client.create_topic(Name="s3-topic")["TopicArn"]
    queue_url = sqs_client.create_queue(QueueName="s3-topic-queue")["QueueUrl"]
    sns_client.subscribe(
        TopicArn=topic,
        Protocol="sqs",
        Endpoint="arn:aws:sqs:us-east-1:000000000000:s3-topic-queue",
        Attributes={"RawMessageDelivery": "true"},
    )
    s3_client.create_bucket(Bucket="notify-topic-bucket")
    s3_client.put_bucket_notification_configuration(
        Bucket="notify-topic-bucket",
        NotificationConfiguration={
            "TopicConfigurations": [
                {"TopicArn": topic, "Events": ["s3:ObjectCreated:Put"]}
            ]
        },
    )
    s3_client.put_object(Bucket="notify-topic-bucket", Key="k & v", Body=b"x")
    assert _s3_events(sqs_client, queue_url, 1) == [("ObjectCreated:Put", "k+%26+v")]
