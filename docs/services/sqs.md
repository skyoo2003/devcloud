# SQS (Simple Queue Service)

## Overview

DevCloud SQS provides in-memory message queues. Queues are stored in memory with thread-safe access (sync.RWMutex). Data is **not persisted**: all queues and messages are lost on server restart.

SQS supports dual protocol: legacy Query protocol (form-encoded with XML responses) and modern JSON 1.0 protocol (used by boto3 1.42+). The protocol is auto-detected based on the Content-Type header.

## Supported APIs

All 23 SQS operations are handled over the JSON 1.0 protocol.

| Operation | Description |
|-----------|-------------|
| CreateQueue | Create a new queue (returns the existing one if name and settings match); supports FIFO + attributes |
| ListQueues | List queues with optional name prefix filter |
| GetQueueUrl | Resolve queue name to its URL |
| DeleteQueue | Delete a queue and all its messages |
| PurgeQueue | Remove all messages from a queue |
| SendMessage / SendMessageBatch | Send one or many messages (computes MD5 hash), with an optional delay |
| ReceiveMessage | Receive messages with visibility timeout, MaxNumberOfMessages and long polling (`WaitTimeSeconds`, or the queue's `ReceiveMessageWaitTimeSeconds`) |
| DeleteMessage / DeleteMessageBatch | Delete one or many messages by receipt handle |
| ChangeMessageVisibility / ChangeMessageVisibilityBatch | Adjust message visibility timeout |
| GetQueueAttributes / SetQueueAttributes | Read/write queue attributes (incl. RedrivePolicy) |
| TagQueue / UntagQueue / ListQueueTags | Manage queue tags |
| ListDeadLetterSourceQueues | List queues that use a queue as their dead-letter target |
| StartMessageMoveTask / ListMessageMoveTasks / CancelMessageMoveTask | Redrive messages out of a dead-letter queue |
| AddPermission / RemovePermission | Accepted (no-op; permissions are not enforced) |

## Delivery Rules

- **FIFO order:** while a message of a group is hidden, no later message of that group is received.
  It is free again when the message is deleted, its visibility timeout ends or
  `ChangeMessageVisibility` sets it to 0. One receive can return several messages of a group, in order.
- **FIFO sends:** `MessageGroupId` is required, and so is `MessageDeduplicationId` unless the queue has
  `ContentBasedDeduplication`. If one entry of a batch lacks them, the whole batch is refused.
- **Delays:** `DelaySeconds` (0 to 900) hides a new message, and overrides the queue's own
  `DelaySeconds`. FIFO queues take a delay only from the queue. An invalid delay in one entry of a batch
  refuses the whole batch.
- **Visibility:** a receive without `VisibilityTimeout` uses the queue's, which is 30 seconds by default.
- **Receive attributes:** `MessageSystemAttributeNames` (or `AttributeNames`) returns
  `ApproximateReceiveCount`, `ApproximateFirstReceiveTimestamp`, `SentTimestamp`, `SenderId`,
  `MessageGroupId`, `MessageDeduplicationId` and `SequenceNumber`.
- **Message attributes:** a receive returns only those that `MessageAttributeNames` asks for: a name, a
  prefix such as `bar.*`, or `All`. `MD5OfMessageAttributes` covers the attributes in the answer.
- **Receipt handles:** deleting with an old handle, or again with a used one, succeeds without a change. On a
  FIFO queue, a handle expires when the visibility timeout ends. A handle that the queue never issued is
  refused.
- **Existing queues:** `CreateQueue` with another value for an attribute or for the tags is refused.
- **Dead-letter queues:** an empty `RedrivePolicy` turns dead-lettering off. A moved message
  keeps its group, order and receive count. On a FIFO queue the move resets `SentTimestamp` and replaces the deduplication ID with the message ID, as on AWS.

S3 notifications carry no `MessageGroupId`, so a FIFO queue refuses them and DevCloud logs a warning. S3
does not support FIFO queues on AWS either.

## boto3 Examples

### Send and receive messages

```python
import boto3

sqs = boto3.client(
    "sqs",
    endpoint_url="http://localhost:4747",
    aws_access_key_id="test",
    aws_secret_access_key="test",
    region_name="us-east-1",
)

# Create queue
response = sqs.create_queue(QueueName="my-queue")
queue_url = response["QueueUrl"]

# Send message
sqs.send_message(QueueUrl=queue_url, MessageBody="Hello from DevCloud!")

# Receive messages
messages = sqs.receive_message(QueueUrl=queue_url, MaxNumberOfMessages=10)
for msg in messages.get("Messages", []):
    print(msg["Body"])
    sqs.delete_message(QueueUrl=queue_url, ReceiptHandle=msg["ReceiptHandle"])
```

### List queues

```python
response = sqs.list_queues()
for url in response.get("QueueUrls", []):
    print(url)
```

## AWS CLI Examples

```bash
# Create queue
aws --endpoint-url http://localhost:4747 sqs create-queue --queue-name my-queue

# Send message
aws --endpoint-url http://localhost:4747 sqs send-message \
  --queue-url http://localhost:4747/000000000000/my-queue \
  --message-body "hello"

# Receive messages
aws --endpoint-url http://localhost:4747 sqs receive-message \
  --queue-url http://localhost:4747/000000000000/my-queue
```

## Known Limitations

- In-memory only: no persistence across restarts
- Dead-letter redrive (message move tasks) runs synchronously: tasks complete immediately,
  so there is no `RUNNING` status and `MaxNumberOfMessagesPerSecond` is not throttled
- `AddPermission`/`RemovePermission` are accepted but not enforced (no access-policy checks)
- Queue attribute values are not validated
- `SenderId` is always the ID that STS `GetCallerIdentity` returns
- No message retention/expiry enforcement
