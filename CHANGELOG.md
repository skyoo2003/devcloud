## [v1.9.1](https://github.com/skyoo2003/devcloud/releases/tag/v1.9.1) - 2026-12-28
### Fixed
* `DEVCLOUD_SERVICES=tier2` starts Cognito and Step Functions, and Docker Compose takes `DEVCLOUD_SERVICES` from the shell. Before, both were ignored. ([#275](https://github.com/skyoo2003/devcloud/issues/275))
### Security
* A GCS `project` can no longer delete another project's buckets, and a Lambda layer name can no longer write outside the data directory. ([#282](https://github.com/skyoo2003/devcloud/issues/282))
## [v1.9.0](https://github.com/skyoo2003/devcloud/releases/tag/v1.9.0) - 2026-12-27
### Fixed
* Azure Blob refuses calls it does not support, such as set tier, lease, snapshot and tags. Before, each one reported success and emptied the blob. ([#256](https://github.com/skyoo2003/devcloud/issues/256))
* DynamoDB PartiQL writes no longer overwrite, delete or create an item that a key or `WHERE` condition should protect, and `SELECT` by partition key returns every match. ([#266](https://github.com/skyoo2003/devcloud/issues/266))
* A fault inside a service is now logged with its stack trace, and the client gets a valid error in its own format. Before, nothing was logged and the body could be invalid. ([#258](https://github.com/skyoo2003/devcloud/issues/258))
* Lambda `DeleteFunction` with a `Qualifier` deletes only that version, and refuses `$LATEST` and a version that an alias uses. Before, it deleted the whole function. ([#257](https://github.com/skyoo2003/devcloud/issues/257))
* S3 refuses object sub-resources it lacks, such as `?acl`, `?retention` and `?legal-hold`. Before, `PutObjectAcl` and similar calls replaced the object and reported success. ([#255](https://github.com/skyoo2003/devcloud/issues/255))
* Secrets Manager `RotateSecret` runs the rotation function. Before, it replaced the secret with an empty value; an upgrade makes the last stored value current again. ([#259](https://github.com/skyoo2003/devcloud/issues/259))
* SQS keeps binary message attributes, returns only the attributes a receive asks for, and adds `MD5OfMessageAttributes`. ([#260](https://github.com/skyoo2003/devcloud/issues/260))
* Secrets Manager `UpdateSecret` stores a new value, and `SecretBinary` reads back as written, also for secrets stored before. Before, the value was ignored or encoded twice. ([#259](https://github.com/skyoo2003/devcloud/issues/259))
* Secrets Manager applies `VersionStages` and `ClientRequestToken`, so an `AWSPENDING` version no longer replaces the current one, and label moves follow the rules of AWS. ([#259](https://github.com/skyoo2003/devcloud/issues/259))
* S3 buckets can have names such as `secrets-backup`, `kv-store` or `identity-docs`: requests with an AWS signature always go to AWS services. ([#258](https://github.com/skyoo2003/devcloud/issues/258))
* Azure Blob copies blobs within the account, sets blob properties and appends to append blobs. Before, these calls emptied or replaced the blob. ([#256](https://github.com/skyoo2003/devcloud/issues/256))
* DynamoDB transactions and PartiQL writes reach streams, streams of different tables no longer mix or erase each other, and deleting a table disables its stream. ([#266](https://github.com/skyoo2003/devcloud/issues/266))
* Lambda loads function and layer code from S3. `UpdateFunctionCode` with an S3 location, with `DryRun`, or without a source no longer replaces working code with an empty or different archive. ([#257](https://github.com/skyoo2003/devcloud/issues/257))
* S3 refuses a version ID it never issued. Before, `DeleteObject` and `DeleteObjects` with one deleted the current object. ([#255](https://github.com/skyoo2003/devcloud/issues/255))
* SQS accepts a delete with an old or used receipt handle, as on AWS. FIFO queues refuse an expired handle. ([#260](https://github.com/skyoo2003/devcloud/issues/260))
* Presigned S3 bucket listings return the objects. ([#255](https://github.com/skyoo2003/devcloud/issues/255))
* Azure SDKs for Blob, Queue and Table reach their own service on one account path, also for containers and blobs with names such as `keys-backup` or `messages`. ([#258](https://github.com/skyoo2003/devcloud/issues/258))
* Azure Blob honours conditional headers on every call, keeps the content type and other headers that SDKs set, and applies `prefix`, `delimiter` and paging to lists. ([#256](https://github.com/skyoo2003/devcloud/issues/256))
* DynamoDB backups hold the table and its items, and a restore uses the backup it names. Before, it copied an arbitrary table. ([#266](https://github.com/skyoo2003/devcloud/issues/266))
* Lambda serves `GetFunctionConfiguration`, so the boto3 waiters `function_active` and `function_updated` finish. Adding a permission statement twice returns `ResourceConflictException`, not a 500. ([#257](https://github.com/skyoo2003/devcloud/issues/257))
* S3 notifications match exact event names such as `s3:ObjectCreated:Put`, apply prefix and suffix filters, and fire for `DeleteObjects`. Object keys in events are URL-encoded. ([#255](https://github.com/skyoo2003/devcloud/issues/255))
* SQS errors name their SDK exception, so `except client.exceptions.QueueDoesNotExist` works. ([#260](https://github.com/skyoo2003/devcloud/issues/260))
* DynamoDB backups made by v1.8.0 or older hold no items and cannot be restored. ([#266](https://github.com/skyoo2003/devcloud/issues/266))
* Azure Table refuses an update or delete with a stale `If-Match`, creates a new entity on `PUT`, `PATCH` or `MERGE`, reads keys that are encoded in the URL, and accepts the merge requests of the Azure SDKs (`POST` with `X-HTTP-Method: MERGE`). ([#256](https://github.com/skyoo2003/devcloud/issues/256))
* DynamoDB `ExportTableToPointInTime` and `ImportTable` return an error. Before, they reported a completed job without doing anything. ([#266](https://github.com/skyoo2003/devcloud/issues/266))
* An unsigned upload with the form content type is stored in S3 even if it contains `Action=`, and the 256 MiB body limit also covers keys that contain `//`. ([#258](https://github.com/skyoo2003/devcloud/issues/258))
* Lambda event source mappings store and apply `ReportBatchItemFailures`, so only failed messages stay in SQS. SQS events carry `attributes`, `messageAttributes`, `md5OfBody` and `awsRegion`. ([#257](https://github.com/skyoo2003/devcloud/issues/257))
* S3 delivers event notifications to the SNS topics in a bucket configuration. Before, it stored the topics and sent nothing. ([#255](https://github.com/skyoo2003/devcloud/issues/255))
* SQS turns dead-lettering off for an empty `RedrivePolicy`, and refuses `CreateQueue` for an existing name with different attributes or tags. ([#260](https://github.com/skyoo2003/devcloud/issues/260))
* Azure Table applies `$filter` and `$top` and returns at most 1,000 entities per page with continuation headers. A filter it cannot evaluate is refused. ([#256](https://github.com/skyoo2003/devcloud/issues/256))
* Browser clients such as AWS SDK for JavaScript v3 pass the CORS preflight with any request header, can use `PATCH`, and can read response headers such as `ETag`. ([#258](https://github.com/skyoo2003/devcloud/issues/258))
* DynamoDB `UpdateTable` creates, fills, changes and deletes global secondary indexes. Before, it reported success and changed nothing. ([#266](https://github.com/skyoo2003/devcloud/issues/266))
* Kinesis streams keep their shards over a restart, so `PutRecord` and `ListShards` work again. The records themselves are still only in memory. ([#267](https://github.com/skyoo2003/devcloud/issues/267))
* S3 `CopyObject` decodes the source key, so keys with spaces, `+` or non-ASCII letters copy. Tags in `x-amz-tagging` are stored, and copies keep the tags of the source. ([#255](https://github.com/skyoo2003/devcloud/issues/255))
* SQS refuses a 51st tag, tags with the reserved `aws:` prefix, and a change of `FifoQueue` on an existing queue. ([#260](https://github.com/skyoo2003/devcloud/issues/260))
* DynamoDB applies a transaction only once when it is sent again with the same `ClientRequestToken` within 10 minutes. ([#266](https://github.com/skyoo2003/devcloud/issues/266))
* Kinesis `MergeShards`, `SplitShard` and `UpdateShardCount` use the shards you name and keep unread records in the closed parents. Partition keys map to shards by MD5, and `ListShards` applies filters. ([#267](https://github.com/skyoo2003/devcloud/issues/267))
* The admin request log names the service that handled the request. Before, `service` was the first part of the path, such as a bucket name. ([#258](https://github.com/skyoo2003/devcloud/issues/258))
* Azure Table, Cosmos DB and the RDS Data API report a failed read instead of a partial list. Cosmos DB refuses a stale `If-Match`. ([#256](https://github.com/skyoo2003/devcloud/issues/256))
* S3 `ListObjects` applies `max-keys` and `marker`. A request for a bucket that does not exist returns `NoSuchBucket`, and `DeleteObject` for a missing key returns 204. ([#255](https://github.com/skyoo2003/devcloud/issues/255))
* Azure Queue supports Update Message and a time to live of -1, requires a pop receipt to delete, and refuses values that are out of range. ([#256](https://github.com/skyoo2003/devcloud/issues/256))
* DynamoDB number keys such as `1` and `1.0` are the same item. An upgrade corrects stored keys and keeps every item of a table that holds both. ([#266](https://github.com/skyoo2003/devcloud/issues/266))
* S3 refuses a wrong `Content-MD5` (`BadDigest`), a wrong part ETag (`InvalidPart`) and parts out of order (`InvalidPartOrder`). Before, it stored the object. ([#255](https://github.com/skyoo2003/devcloud/issues/255))
* Cloud Storage honours generation and metageneration preconditions. Before, an upload with ifGenerationMatch=0 overwrote an existing object. ([#262](https://github.com/skyoo2003/devcloud/issues/262))
* Cloud Storage refuses resumable uploads, which it does not support. Before, it stored the JSON of the request as the object. ([#262](https://github.com/skyoo2003/devcloud/issues/262))
* Cloud Storage downloads honour the Range header, and lists honour delimiter, maxResults, pageToken, startOffset and endOffset. ([#262](https://github.com/skyoo2003/devcloud/issues/262))
* CloudWatch Logs refuses events and reads for a missing log stream, and a group or stream that already exists. Before, it answered with success. ([#263](https://github.com/skyoo2003/devcloud/issues/263))
* `GetLogEvents` returns page tokens and the latest events first, unless `startFromHead` is set. `endTime` is exclusive, as on AWS. ([#263](https://github.com/skyoo2003/devcloud/issues/263))
* CloudWatch Logs reads the documented filter pattern syntax in searches, metric filters and subscription filters, and refuses an invalid pattern. A metric filter counts each match. ([#263](https://github.com/skyoo2003/devcloud/issues/263))
* `FilterLogEvents` applies log stream names, prefixes and `startFromHead`, returns pages, and names the log stream of each event. ([#263](https://github.com/skyoo2003/devcloud/issues/263))
* `DescribeRule` and `ListRules` return the event pattern of a rule, and `ListRules` its schedule and event bus. ([#264](https://github.com/skyoo2003/devcloud/issues/264))
* EventBridge answers `ResourceNotFoundException` for a missing bus or rule, and `ResourceAlreadyExistsException` for a bus, archive or replay name that is taken. ([#264](https://github.com/skyoo2003/devcloud/issues/264))
* EventBridge delivers events to SNS topic targets. Before, delivery failed with HTTP 501. ([#264](https://github.com/skyoo2003/devcloud/issues/264))
* Deleting an EventBridge rule deletes its targets, so a new rule with the same name starts without them. ([#264](https://github.com/skyoo2003/devcloud/issues/264))
* A repeated Route 53 `CreateHealthCheck` returns the existing health check, or `HealthCheckAlreadyExists` if the settings differ. Before, it failed with HTTP 500. ([#265](https://github.com/skyoo2003/devcloud/issues/265))
* Route 53 refuses a hosted zone whose caller reference is taken with `HostedZoneAlreadyExists`, and a key-signing key whose name is taken with `KeySigningKeyAlreadyExists`. ([#265](https://github.com/skyoo2003/devcloud/issues/265))
* Route 53 refuses a string match health check without a search string, and returns an empty search string. ([#265](https://github.com/skyoo2003/devcloud/issues/265))
* SSM returns a `SecureString` value only with `WithDecryption`, and `PutParameter` with `Overwrite` keeps the type and description that the request leaves out. ([#261](https://github.com/skyoo2003/devcloud/issues/261))
* SSM `GetParametersByPath` matches whole path levels, and `GetParameter` accepts `name:version` and `name:label`. A label is on one version at a time. ([#261](https://github.com/skyoo2003/devcloud/issues/261))
* SSM `DeleteParameters` deletes the parameters; before, it only reported success. A parameter created again no longer shows the history and tags of the deleted one. ([#261](https://github.com/skyoo2003/devcloud/issues/261))
* KMS refuses cryptographic operations on disabled keys and keys pending deletion, checks the encryption context, and honours KeySpec and NumberOfBytes for data keys. ([#268](https://github.com/skyoo2003/devcloud/issues/268))
* KMS RSA, NIST ECC and Ed25519 keys are real key pairs, so signatures, public keys and RSA ciphertexts work with other tools. Unsupported key specs fail. ([#268](https://github.com/skyoo2003/devcloud/issues/268))
* KMS keys pending deletion can no longer be enabled or disabled, and CancelKeyDeletion leaves the key disabled, as in AWS. ([#268](https://github.com/skyoo2003/devcloud/issues/268))
* KMS `GenerateMac`, `VerifyMac` and `GenerateRandom` return real MACs and random bytes instead of an empty success. ([#268](https://github.com/skyoo2003/devcloud/issues/268))
## [v1.8.0](https://github.com/skyoo2003/devcloud/releases/tag/v1.8.0) - 2026-12-26
### Added
* KMS keeps the key rotation setting, and Cognito user pools honour deletion protection. ([#249](https://github.com/skyoo2003/devcloud/issues/249))
* S3 stores ten more bucket settings, such as lifecycle, encryption, website and public access block. It does not act on them. ([#249](https://github.com/skyoo2003/devcloud/issues/249))
* CI applies, re-plans and destroys 37 Terraform resources, listed in docs/terraform.md. ([#249](https://github.com/skyoo2003/devcloud/issues/249))
* The fidelity API and `docs/coverage.md` show which `hand-verified` operations a boto3 test calls with success, as `clientVerified`. ([#251](https://github.com/skyoo2003/devcloud/issues/251))
* `docs/evaluation.md` publishes how many steps of the AWS Emulator Evaluation Suite match AWS, per service. CI fails when a service matches fewer. ([#250](https://github.com/skyoo2003/devcloud/issues/250))
### Changed
* Homebrew installs a cask instead of a formula, which GoReleaser deprecated. `brew install skyoo2003/tap/devcloud` is unchanged, and existing installs move over on upgrade. ([#248](https://github.com/skyoo2003/devcloud/issues/248))
* New tier `stub` for 1,404 operations that answer without storing or looking up anything. They were filed as `hand-verified`; their answers are unchanged. ([#251](https://github.com/skyoo2003/devcloud/issues/251))
### Fixed
* SNS topics, SQS queues, log groups, S3 buckets and DynamoDB tables keep the tags given at creation. SQS also applies a RedrivePolicy given there. ([#249](https://github.com/skyoo2003/devcloud/issues/249))
* DynamoDB DescribeTable returns attributes, capacity, billing mode and indexes. Deletion protection and point-in-time recovery settings are kept, and a protected table cannot be deleted. ([#249](https://github.com/skyoo2003/devcloud/issues/249))
* IAM returns the paths, tags, descriptions and session durations it was given, and URL-encodes policy documents as AWS does. A new policy starts at version v1. ([#249](https://github.com/skyoo2003/devcloud/issues/249))
* Lambda ListVersionsByFunction includes $LATEST and fails for a missing function, and event source mapping times are numbers as on AWS. ([#249](https://github.com/skyoo2003/devcloud/issues/249))
* An S3 DELETE for an unsupported bucket setting no longer deletes the bucket. ([#249](https://github.com/skyoo2003/devcloud/issues/249))
* Secrets Manager removes a secret at once with ForceDeleteWithoutRecovery, and reports the deletion date of the others. ([#249](https://github.com/skyoo2003/devcloud/issues/249))
* SNS reports SQS, Lambda and other subscriptions that need no confirmation as confirmed, and returns the default topic policy. ([#249](https://github.com/skyoo2003/devcloud/issues/249))
* SSM `DescribeParameters` applies the filters it is given. It returned every parameter. ([#249](https://github.com/skyoo2003/devcloud/issues/249))
* Database upgrades apply every missing migration. In stores that also hold tags, such as KMS, a migration added after the first release was skipped. ([#249](https://github.com/skyoo2003/devcloud/issues/249))
* S3 keeps and returns user metadata (`x-amz-meta-*`) and headers such as `Cache-Control`, also for copies and multipart uploads. Before, it dropped them. ([#253](https://github.com/skyoo2003/devcloud/issues/253))
* S3 applies `response-*` parameters, so a presigned link can name its download. User metadata over 2 KB is refused. ([#253](https://github.com/skyoo2003/devcloud/issues/253))
* S3 gives an object uploaded without a content type `binary/octet-stream`, as AWS does. It was `application/octet-stream`. ([#253](https://github.com/skyoo2003/devcloud/issues/253))
## [v1.7.0](https://github.com/skyoo2003/devcloud/releases/tag/v1.7.0) - 2026-12-26
### Changed
* Step Functions executions now fail with NotImplemented instead of a false SUCCEEDED, which breaks tests that relied on it. Invalid definitions are rejected with InvalidDefinition. ([#245](https://github.com/skyoo2003/devcloud/issues/245))
### Fixed
* DynamoDB expressions follow document paths, functions and exact 38-digit numbers, and ReturnValues works. Unused placeholders and bad syntax are now a ValidationException. ([#244](https://github.com/skyoo2003/devcloud/issues/244))
* AWS SDKs in a Lambda function now call DevCloud, not real AWS. More Python and Node.js runtimes run, unknown runtime names are rejected, and boto3 waiters work. ([#246](https://github.com/skyoo2003/devcloud/issues/246))
* SQS keeps FIFO group order, applies delays and queue visibility timeouts, and returns receive counts. FIFO sends without a group or deduplication ID now fail. ([#242](https://github.com/skyoo2003/devcloud/issues/242))
* EventBridge rules match the whole event pattern, and targets receive the AWS envelope (lowercase keys, `detail` as an object) or their `Input` settings. Invalid patterns and incomplete entries fail. ([#241](https://github.com/skyoo2003/devcloud/issues/241))
* S3 honours `Range` and conditional headers: large downloads are no longer corrupted, and a conditional write no longer overwrites. ETags are always quoted. ([#240](https://github.com/skyoo2003/devcloud/issues/240))
* SNS applies filter policies, invokes Lambda subscribers, and sends SQS the JSON envelope AWS sends. Set RawMessageDelivery to true to keep getting only the message text. ([#243](https://github.com/skyoo2003/devcloud/issues/243))
* S3 no longer stores chunk headers in files uploaded with `aws s3 cp`. Upload files again if an earlier release stored them. ([#240](https://github.com/skyoo2003/devcloud/issues/240))
## [v1.6.0](https://github.com/skyoo2003/devcloud/releases/tag/v1.6.0) - 2026-12-25
### Changed
* Only one DevCloud process can use a data directory at a time. A second server, or `--reset-data` while a server is running, now exits with an error. ([#232](https://github.com/skyoo2003/devcloud/issues/232))
* S3 stores new objects under random names in `_objects`. Existing objects keep working, but v1.5.0 and earlier cannot read objects written by this version. ([#235](https://github.com/skyoo2003/devcloud/issues/235))
* Azure Blob and GCS containers are converted to a new layout at the first start. v1.5.0 and earlier cannot read them afterwards. ([#237](https://github.com/skyoo2003/devcloud/issues/237))
### Fixed
* S3 keeps a bucket that still has objects and returns 409 `BucketNotEmpty`. Writes to a missing bucket return 404 `NoSuchBucket` instead of succeeding. ([#231](https://github.com/skyoo2003/devcloud/issues/231))
* Concurrent requests that read and then write, such as EC2 start and stop, no longer fail with 500 `database is locked`. ([#231](https://github.com/skyoo2003/devcloud/issues/231))
* A data reset deletes only DevCloud data. It used to delete every other file in the data directory too. ([#232](https://github.com/skyoo2003/devcloud/issues/232))
* Shutdown waits up to 15 seconds for requests in progress instead of cutting off uploads and long polls. ([#233](https://github.com/skyoo2003/devcloud/issues/233))
* DevCloud starts again after it is killed during a database upgrade. ([#233](https://github.com/skyoo2003/devcloud/issues/233))
* A data reset over HTTP gives up after 10 seconds instead of blocking every client, and a failed reset no longer leaves DevCloud without services. ([#233](https://github.com/skyoo2003/devcloud/issues/233))
* S3, EventBridge and CloudWatch Logs invoke Lambda asynchronously, so a burst of up to 64 events waits for capacity instead of being dropped. ([#234](https://github.com/skyoo2003/devcloud/issues/234))
* CloudWatch Logs filters no longer leak a connection for each `PutLogEvents` call. ([#234](https://github.com/skyoo2003/devcloud/issues/234))
* A deeply nested CBOR request no longer ends the process. ([#234](https://github.com/skyoo2003/devcloud/issues/234))
* An upload over the 256 MiB limit returns 400 `EntityTooLarge` instead of a 500 that SDKs retry. ([#234](https://github.com/skyoo2003/devcloud/issues/234))
* S3 keys such as `p` and `p/q`, `Key` and `key`, or `x//y` no longer collide, and a crash no longer leaves an object with the wrong content. ([#235](https://github.com/skyoo2003/devcloud/issues/235))
* An S3 bucket that you delete and create again no longer gets back its old policy, CORS, tags, notifications and uploads. Object tags no longer outlive their object. ([#236](https://github.com/skyoo2003/devcloud/issues/236))
* The official Google Cloud Storage client can upload, download, list and delete objects. Before, only bucket creation worked. ([#237](https://github.com/skyoo2003/devcloud/issues/237))
* Azure Blob and GCS names such as `p` and `p/q`, `Key` and `key`, or `x//y` no longer collide, and names with spaces are listed correctly. ([#237](https://github.com/skyoo2003/devcloud/issues/237))
* On Windows, S3 rename accepts keys with a slash, Azure Queue delivers a new message at once, and a data reset works after SES was used. ([#238](https://github.com/skyoo2003/devcloud/issues/238))
## [v1.5.0](https://github.com/skyoo2003/devcloud/releases/tag/v1.5.0) - 2026-12-25
### Added
* Route the 31 AWS services published since v1.2.0, such as EventBridge v2 and CloudWatch Omni, so every service AWS publishes is answered locally. ([#222](https://github.com/skyoo2003/devcloud/issues/222))
* Wait for messages in SQS `ReceiveMessage` when `WaitTimeSeconds` or the queue's default asks for it; values outside 0 to 20 are now rejected. ([#226](https://github.com/skyoo2003/devcloud/issues/226))
* Page DynamoDB `Query` and `Scan` with `Limit` and `LastEvaluatedKey`. ([#227](https://github.com/skyoo2003/devcloud/issues/227))
### Changed
* Start faster, by creating the OIDC signing key on first use, and read faster under concurrency, by keeping up to 16 idle SQLite connections per database. ([#223](https://github.com/skyoo2003/devcloud/issues/223))
* Serve S3 requests while another client is still uploading. Uploads in flight are held in memory together, so large parallel uploads use more of it. ([#224](https://github.com/skyoo2003/devcloud/issues/224))
* Start faster and use less memory by creating a non-core service's database on first use. Existing databases are still opened, and checked, at startup. ([#225](https://github.com/skyoo2003/devcloud/issues/225))
* Write to SQLite faster by syncing at checkpoints. A power failure can now undo the most recent writes; a crash of DevCloud cannot. ([#228](https://github.com/skyoo2003/devcloud/issues/228))
### Fixed
* Return stored data that contains words like `NotImplemented`; the gateway replaced such successful responses, so DynamoDB `GetItem` could answer 400 for an existing item. ([#223](https://github.com/skyoo2003/devcloud/issues/223))
* Return every object when paging through `ListObjectsV2`, which skipped one entry per page, and match its prefix case-sensitively. ([#224](https://github.com/skyoo2003/devcloud/issues/224))
* Apply sort key conditions and `ScanIndexForward` in DynamoDB `Query`, which ignored both; an unknown index or invalid key condition is now a `ValidationException`. ([#227](https://github.com/skyoo2003/devcloud/issues/227))
## [v1.4.0](https://github.com/skyoo2003/devcloud/releases/tag/v1.4.0) - 2026-12-24
### Added
* Complete Phase 3 Azure Blob Storage pilot with staged block uploads, conditional requests, and custom metadata. ([#192](https://github.com/skyoo2003/devcloud/issues/192))
* Serve Google Cloud Storage, Azure Queue Storage, Table Storage and Cosmos DB, plus a local OIDC issuer with AWS, Azure and GCP token exchange, on port 4747. ([#193](https://github.com/skyoo2003/devcloud/issues/193))
* Serve Azure Key Vault, Azure App Configuration, GCP Secret Manager and GCP Pub/Sub on port 4747. ([#194](https://github.com/skyoo2003/devcloud/issues/194))
* Run Lambda handlers with Podman or nerdctl as well as Docker; Podman is now tried first when installed, and `CONTAINER_RUNTIME` overrides the choice. ([#194](https://github.com/skyoo2003/devcloud/issues/194))
### Fixed
* Make concurrent DynamoDB writes and transactions atomic, evaluate conditions on missing items correctly, and stop SQS ReceiveMessage hanging on self or mutual dead-letter queues. ([#214](https://github.com/skyoo2003/devcloud/issues/214))
## [v1.3.0](https://github.com/skyoo2003/devcloud/releases/tag/v1.3.0) - 2026-10-09
### Added
* Execute Python and Node.js Lambda handlers in Docker and deliver SNS, S3, SQS, Streams and EventBridge events with preserved payloads and failure handling. ([#178](https://github.com/skyoo2003/devcloud/issues/178))
* Add native EventBridge lifecycle, SNS batch/mobile/SMS state, and S3 conditional rename, directory sessions and multipart copying backed by local persisted state. ([#179](https://github.com/skyoo2003/devcloud/issues/179))
* Add native operations across S3, DynamoDB PartiQL, Lambda layers and streaming, and CloudFormation drift and scans to complete Phase 1A core integrations. ([#181](https://github.com/skyoo2003/devcloud/issues/181))
* Add native identity operations for IAM MFA devices, certificates, and simulation, alongside STS WebIdentity, SAML, and federation tokens for Phase 1B. ([#182](https://github.com/skyoo2003/devcloud/issues/182))
* Add ec2Query protocol detection, XML response support, and fallback CRUD routing to promote 498 EC2 operations to auto-crud for Phase 1C. ([#183](https://github.com/skyoo2003/devcloud/issues/183))
* Expand generic CRUD verb classification for lifecycle, association, toggle, and batch actions across the fleet, promoting 2,014 operations to auto-crud. ([#184](https://github.com/skyoo2003/devcloud/issues/184))
* Implement SQLite-backed query execution for RDS Data API and mock inference backends for SageMaker Runtime, promoting 10 operations to hand-verified. ([#185](https://github.com/skyoo2003/devcloud/issues/185))
* Add CBOR encoding, rpcv2Cbor protocol detection, and RPC-v2 routing to activate all 431 registered AWS services and eliminate registered-only stubs. ([#186](https://github.com/skyoo2003/devcloud/issues/186))
* Expand CloudFormation engine with native provisioning for Lambda event mappings, EventBridge rules, SSM parameters, and Secrets Manager secrets. ([#187](https://github.com/skyoo2003/devcloud/issues/187))
### Fixed
* Route unhandled S3 bucket subresources through the CRUD fallback and report failed service resets. ([#174](https://github.com/skyoo2003/devcloud/issues/174))
* Validate Lambda ZIP paths before deriving filesystem paths and omit SQS response bodies and headers from SNS delivery failure logs. ([#178](https://github.com/skyoo2003/devcloud/issues/178))
## [v1.2.0](https://github.com/skyoo2003/devcloud/releases/tag/v1.2.0) - 2026-09-13
### Added
* The 226 AWS services DevCloud does not register now have their Smithy models vendored, so codegen covers all 420 models. No service is registered yet and every published coverage figure is unchanged ([#160](https://github.com/skyoo2003/devcloud/issues/160))
* Eight AWS services the generic CRUD engine cannot classify now have hand-written providers, taking coverage to 213 registered and 209 serving ([#161](https://github.com/skyoo2003/devcloud/issues/161))
* The 218 AWS services with generated routers but no provider package are now registered from the codegen scaffold, taking coverage to 431 registered and 426 serving at least one operation ([#162](https://github.com/skyoo2003/devcloud/issues/162))
* Three figures are now gated against the binary: the coverage page's routing and depth targets, the 45 MiB binary-size ceiling, and that all 431 registered services initialize ([#163](https://github.com/skyoo2003/devcloud/issues/163))
### Changed
* The weekly Smithy sync now re-derives the published coverage figures and commits them into its own pull request, so reviewing it means confirming what moved rather than transcribing failing tests ([#165](https://github.com/skyoo2003/devcloud/issues/165))
* The published fidelity tiers are stated against two denominators :  the services DevCloud promises depth on, and every service it registers :  so the routed long tail no longer reads as a fidelity drop ([#166](https://github.com/skyoo2003/devcloud/issues/166))
### Fixed
* The CRUD engine no longer answers an operation it cannot classify with a broader sibling's route :  chime's AssociatePhoneNumberWithUser was returning UpdateUser's 200 :  and now declines it cleanly ([#162](https://github.com/skyoo2003/devcloud/issues/162))
### Documentation
* The coverage page states routing and depth as two targets :  431 of 431 registered, depth still the 205 services the demand study settled :  so a service count no longer reads as a fidelity promise ([#163](https://github.com/skyoo2003/devcloud/issues/163))
* The five per-service pages now list the operations DevCloud actually serves, derived from the fidelity manifest rather than from memory :  S3 had documented 8 of 37, IAM 6 of 58 ([#167](https://github.com/skyoo2003/devcloud/issues/167))
## [v1.1.1](https://github.com/skyoo2003/devcloud/releases/tag/v1.1.1) - 2026-09-07
### Security
* An S3 object key can no longer leave the bucket that owns it :  a key such as `../victim/secret.txt` stayed under the store base directory and so passed the old containment check, letting one tenant read, overwrite and delete another tenant's objects :  because every user-controlled path component is now guarded with `filepath.IsLocal` ([#155](https://github.com/skyoo2003/devcloud/issues/155))
### Documentation
* Changelog fragments are capped at one sentence, two at most :  stated with a worked example in RELEASE.md, in the pre-flight checklist, in CONTRIBUTING.md and the PR checklist, and enforced by a 400-character body limit `changie new` refuses to exceed. Every entry already in the changelog is rewritten to that limit, and the v1.1.0 and v1.0.0 release notes are republished from their fragment files ([#152](https://github.com/skyoo2003/devcloud/issues/152))
* The documentation no longer publishes the same figure at five different values: six numbers restated across pages now live in docs/coverage.md, which every other page links to. Three claims the code does not back are corrected :  an unregistered `GET /devcloud/api/health`, a Lambda invoke failure blamed on Docker, and codegen outputs no template emits :  and eighteen files are 1,063 lines shorter ([#151](https://github.com/skyoo2003/devcloud/issues/151))
* The documentation is now published as a searchable site at https://skyoo2003.github.io/devcloud/, built with Hugo from the same `docs/*.md` files GitHub renders :  no front matter added and no links rewritten. ([#154](https://github.com/skyoo2003/devcloud/issues/154))
## [v1.1.0](https://github.com/skyoo2003/devcloud/releases/tag/v1.1.0) - 2026-09-06
### Added
* Provider-namespaced configuration: service blocks can be written as `providers.aws.services.*`, forward-compatible with `providers.azure.*`. The top-level `services` block is the same block under its historical name and keeps working ([#135](https://github.com/skyoo2003/devcloud/issues/135))
* Per-provider auth adapters (`internal/auth`) parse SigV4 credentials once and expose the caller's claimed identity to every plugin via `auth.FromContext`, adding a `region` field to `GET /devcloud/api/logs`. Nothing is verified :  DevCloud still accepts any credentials ([#135](https://github.com/skyoo2003/devcloud/issues/135))
* Amazon Comprehend, served by the generic CRUD engine (49 operations auto-crud, 36 unimplemented), where an unimplemented operation returns a clean AWS error rather than a fabricated success ([#136](https://github.com/skyoo2003/devcloud/issues/136))
* All 48 upstream AI/Machine Learning service models are registered, taking DevCloud from 105 to 148 services. 17 are served and the remaining 31 decline with a clean AWS error instead of falling through to real AWS ([#137](https://github.com/skyoo2003/devcloud/issues/137))
* docs/coverage.md, which publishes the registered, serving and registered-only service counts together so the service count is never stated on its own ([#137](https://github.com/skyoo2003/devcloud/issues/137))
* Admin API endpoint `GET /devcloud/api/unrouted` reports which AWS services this DevCloud was asked for and does not register, with per-service counts and first/last seen; it requires `admin.enabled: true`. The figure is a floor :  an unclassifiable request is routed to S3 rather than counted, and a non-zero `droppedServiceIds` means the collector hit its key cap ([#138](https://github.com/skyoo2003/devcloud/issues/138))
* "Service Not Supported" issue form for requesting an AWS service DevCloud does not register yet, which asks which operations you actually call and accepts `/devcloud/api/unrouted` output ([#138](https://github.com/skyoo2003/devcloud/issues/138))
* The generic CRUD engine now serves `rest-json` services, recovering the operation from the request method and path against the route table the model already declares (shared in `internal/shared/httproute`). 28 registered-only services started serving: services with at least one operation went 117 to 145, and `auto-crud` operations 1,415 to 2,200 ([#139](https://github.com/skyoo2003/devcloud/issues/139))
* The 57 AWS services with demonstrated demand are registered, taking DevCloud to 205 services :  199 of which serve at least one operation, for 4,858 engine-served operations. The three that serve nothing are named with their reasons in docs/coverage.md ([#139](https://github.com/skyoo2003/devcloud/issues/139))
* The generic CRUD engine now serves every protocol DevCloud registers: `rest-xml` recovers its operation from method and path, and `query` reads it from the form body's `Action` field. 112 operations move from `unimplemented` to `auto-crud`, so protocol is no longer a reason any registered service serves nothing ([#143](https://github.com/skyoo2003/devcloud/issues/143))
* CI gates the published coverage figure: `go test ./cmd/devcloud/` compares `docs/coverage.md`, `README.md` and `docs/README.md` against the live registry in both directions, so neither the code nor the number can move without the other. The demand set in `docs/demand.md` is checked to still be registered, so the count cannot be held steady by swapping one service for another ([#144](https://github.com/skyoo2003/devcloud/issues/144))
* `scripts/model_churn.py` summarises what a Smithy model sync actually changed, so the weekly sync PR reads as a change rather than a whole-tree regeneration of 194 models ([#147](https://github.com/skyoo2003/devcloud/issues/147))
### Changed
* Codegen now runs through a provider-neutral intermediate representation (`internal/codegen/ir`) behind a `ModelSource` interface, so a second API description format is an added file rather than a rewrite. Smithy is the first source and generated output is byte-identical ([#135](https://github.com/skyoo2003/devcloud/issues/135))
* Service routing aliases are derived from the Smithy models instead of a hand-maintained switch in the gateway, so onboarding a service no longer needs a hand-written routing entry. All 93 previously-routed aliases resolve unchanged, and an alias claimed by more than one service is reported rather than guessed ([#137](https://github.com/skyoo2003/devcloud/issues/137))
* The fidelity manifest records each service's wire protocol, so a registered service that the CRUD engine cannot reach is distinguishable from one whose wiring is broken ([#137](https://github.com/skyoo2003/devcloud/issues/137))
* The AWS coverage target is 205 services, not 431: of the 283 services DevCloud does not register, only 57 have been built by two or more of moto, LocalStack and terraform-provider-aws, and DevCloud has received zero service requests to date. The remaining 226 can still be onboarded on request but are no longer promised :  evidence in docs/demand.md, decision rule in docs/coverage.md ([#138](https://github.com/skyoo2003/devcloud/issues/138))
* `rest-xml` request bodies are still not buffered by the gateway, now by an explicit rule rather than as a side effect of the protocol being unservable: the engine serves `rest-xml` from the path and query alone, so S3's large binary uploads keep streaming. `crud.NeedsBody` is the predicate, and a test fails if the body is read ([#143](https://github.com/skyoo2003/devcloud/issues/143))
* The boto3 compatibility suite exercises every registered service, parametrising over a generated service list (`internal/generated/compat/services.json`) instead of two hand-written name lists. It found 31 of 205 registered services with no boto3 test at all, and grew from 854 to 993 tests ([#144](https://github.com/skyoo2003/devcloud/issues/144))
### Fixed
* Service registration is no longer silently dropped: `scripts/generate-imports.sh` gated on a `register.go` file that no service has, so every run wrote an empty import block and the built binary registered nothing. It now gates on the package actually calling `Register`, and refuses to write a gutted file instead of reporting success ([#136](https://github.com/skyoo2003/devcloud/issues/136))
* A newly scaffolded service now serves its CRUD-shaped operations instead of answering HTTP 500 for everything, because the generated provider declined with an error the gateway never routes to the CRUD engine ([#136](https://github.com/skyoo2003/devcloud/issues/136))
* The fidelity manifest no longer reports `auto-crud` for operations the binary refuses; a tier assigned from CRUD-registry membership alone says an operation is classifiable rather than reachable, and now requires the owning provider to actually hand unimplemented operations to the engine ([#136](https://github.com/skyoo2003/devcloud/issues/136))
* Smithy's non-boxed primitives (PrimitiveLong, PrimitiveBoolean and the other five) are mapped to Go types; models using them previously generated code that did not compile ([#137](https://github.com/skyoo2003/devcloud/issues/137))
* `make codegen` is now byte-identical across runs, where a model bundling two namespaces with colliding shape names produced different output every time because shapes are keyed by short name and the generator iterated a Go map ([#137](https://github.com/skyoo2003/devcloud/issues/137))
* Amazon Rekognition can be onboarded; its `X-Amz-Target` prefix `RekognitionService` was covered by no routing entry, so every call returned `UnknownService` ([#137](https://github.com/skyoo2003/devcloud/issues/137))
* Stale service counts across the docs: README.md advertised 104 services and docs/faq.md 101 when 148 are registered, and docs/fidelity-manifest.md carried outdated per-tier operation totals. Every count now appears with its depth split (148 registered / 117 serving at least one operation), so the number is never read as a capability claim on its own ([#138](https://github.com/skyoo2003/devcloud/issues/138))
* S3 Control requests were served by S3, which signs with the same name and parsed them as a bucket and key :  `CreateAccessPoint` returned 200 and left an object in a bucket named `v20180820`. S3 Control is now split off by its `/v20180820/` path prefix, and its unserved operations return a clean AWS error instead of a fabricated success ([#142](https://github.com/skyoo2003/devcloud/issues/142))
* Eight query-protocol providers (`rds`, `neptune`, `docdb`, `redshift`, `elasticache`, `autoscaling`, `cloudformation`, `elasticloadbalancingv2`) answered any unimplemented operation with HTTP 200 and an empty `<ActionResponse/>`, so a caller was told an operation succeeded when nothing ran :  and botocore raised `KeyError` on the missing `<ActionResult>` wrapper. They now hand the operation to the generic CRUD engine, which serves the 223 CRUD-shaped ones from the real store and refuses the rest with a clean `InvalidAction` ([#145](https://github.com/skyoo2003/devcloud/issues/145))
* The four Amazon Lex services are reachable from boto3, where all four sign as `lex` and no service is called `lex`, so the alias stayed contested and every Lex call died as `UnknownService`. The shared-signing-name split now recognises a signing name that is a group key rather than a member service ID, and answers each request from the sibling whose route table models its method and path ([#146](https://github.com/skyoo2003/devcloud/issues/146))
* `appsync.ListApis`, `eks.ListAccessPolicies` and `opensearch.ListApplications` are reachable: each was implemented, but the provider's hand-written path resolver did not know the route boto3 sends, so the operation arrived empty and the call answered `NotImplemented`. Each provider now falls back to its own model's route table when its resolver recognises nothing ([#146](https://github.com/skyoo2003/devcloud/issues/146))
* The fidelity manifest no longer drops operations with short names, where the hand-verified scan required four characters or more and reported `resourcegroups.Tag` as unimplemented while the code beside it was real. Short dispatch literals are now collected separately and promoted only where the service's own model declares them ([#146](https://github.com/skyoo2003/devcloud/issues/146))
* S3 no longer answers an unimplemented bucket sub-resource with a bucket listing, where `GET /{Bucket}?analytics` and seven siblings fell through to `ListObjects` and botocore read the resulting 200 as a successful call. A bucket-level GET whose query parameter is neither a served sub-resource nor a listing parameter now returns a clean `NotImplemented` ([#146](https://github.com/skyoo2003/devcloud/issues/146))
* The weekly Smithy model sync discarded the changes worth reviewing: its test step ended the job before the pull request was opened, and an upstream model that gains an operation is designed to fail that step. The test result is now recorded rather than gating, the PR is always opened when models moved, and the failure is re-raised afterwards so the cron does not silently go green ([#147](https://github.com/skyoo2003/devcloud/issues/147))
* A release dry run keeps its artifacts; the `Upload assets` step ran when `dry_run` was not set, so it uploaded on a real release :  where GoReleaser has already attached the same files :  and skipped the one path that publishes nothing else ([#150](https://github.com/skyoo2003/devcloud/issues/150))
### Documentation
* Coverage docs state what the compatibility figure excludes and why: two registered services have no boto3 client at all (`sagemakerruntimehttp2`, `transcribestreaming`), and the four Lex services are registered but reachable by no boto3 caller because every Lex client signs as the contested alias `lex` ([#144](https://github.com/skyoo2003/devcloud/issues/144))
* docs/coverage.md now publishes the measured cost of keeping up with upstream :  refreshing all 194 vendored models changed 93 of them, and 32 moved an operation. The reading states its own ceiling: those 93 had been vendored 141 days earlier, so it is an accumulated backlog and not a weekly rate ([#147](https://github.com/skyoo2003/devcloud/issues/147))
* The release procedure moved from `docs/release.md` to `RELEASE.md` at the repo root, and now states three things it never did: the Homebrew formula is published to a separate tap repository through a GitHub App token scoped to that repo alone, a tagged build pushes four `*-alpine` image tags, and `make changelog VERSION=` is the batch-and-merge pair ([#148](https://github.com/skyoo2003/devcloud/issues/148))
* The contributor guide no longer asks for SQLite3 development headers, CGO, or a separately running DevCloud instance :  the driver has been pure Go since v1.0.0, and the compatibility suite starts its own server. docs/getting-started.md also no longer advertises a Next.js frontend on port 3000 that lives in a separate repository ([#149](https://github.com/skyoo2003/devcloud/issues/149))
* The compatibility policy states current figures, having gone stale in five places because nothing gates it: `cmd/devcloud/coverage_test.go` covers docs/coverage.md, README.md and docs/README.md, and docs/compatibility-policy.md is not in that set. It now reads 1,144 tests, 5,193 `auto-crud`, 4,497 hand-verified, 205 registered with 4 serving nothing, and 193/12 model-backed to hand-written ([#150](https://github.com/skyoo2003/devcloud/issues/150))
## [v1.0.0](https://github.com/skyoo2003/devcloud/releases/tag/v1.0.0) - 2026-08-11
### Added
* Add the four SQS dead-letter redrive operations (ListDeadLetterSourceQueues, Start/List/CancelMessageMoveTask), completing SQS at 23 operations ([#94](https://github.com/skyoo2003/devcloud/issues/94))
* Document the `ServicePlugin` API and its v1.x stability policy in docs/plugin-api.md, enforced by a conformance test over every registered service ([#96](https://github.com/skyoo2003/devcloud/issues/96))
* Enable boto3 compatibility tests for CodeConnections, DMS, and Verified Permissions ([#96](https://github.com/skyoo2003/devcloud/issues/96))
* Add 24 core-service operations: EC2 instance lifecycle, region/AZ and tag queries, security group rules, Elastic IP association, and IAM group policy management ([#97](https://github.com/skyoo2003/devcloud/issues/97))
* Serve ~2,200 standard CRUD operations across the 46 JSON-protocol services from a Smithy-driven fallback engine (`internal/shared/crud`); hand-written operations take precedence and unclassifiable ones still return an error. See docs/crud-engine.md ([#98](https://github.com/skyoo2003/devcloud/issues/98))
* Homebrew installation via `brew install skyoo2003/tap/devcloud`, published to the tap on each release ([#121](https://github.com/skyoo2003/devcloud/issues/121))
* Per-operation fidelity manifest declaring every operation as hand-verified, auto-crud or unimplemented, exposed at `GET /devcloud/api/fidelity` and enforced by a build-failing coverage test ([#126](https://github.com/skyoo2003/devcloud/issues/126))
* Real tag support for KMS, CloudWatch and EventBridge :  TagResource, UntagResource and ListTagsForResource/ListResourceTags now persist tags per resource ARN instead of being echoed by the generic CRUD engine ([#126](https://github.com/skyoo2003/devcloud/issues/126))
* A published compatibility policy (docs/compatibility-policy.md) stating what v1.0 guarantees across the 1.x line :  config keys, environment variables, the CLI, admin API response keys, fidelity tier names, and the response shape of hand-verified operations covered by the boto3 compatibility suite :  what it explicitly does not guarantee, and the deprecation procedure that precedes any removal ([#129](https://github.com/skyoo2003/devcloud/issues/129))
### Changed
* Rename `internal/dashboard` to `internal/admin` and the `dashboard.enabled` config key to `admin.enabled`. The old key is honoured for one release with a deprecation warning. ([#111](https://github.com/skyoo2003/devcloud/issues/111))
* Build the request log collector only when `admin.enabled` is set, dropping a per-request mutex lock and ring-buffer write from the AWS request hot path ([#112](https://github.com/skyoo2003/devcloud/issues/112))
* The `services` config block is now optional: omit it and every registered service starts with `data_dir ./data/<service>`; list services and only those start. Replaces 325 lines of identical boilerplate. ([#120](https://github.com/skyoo2003/devcloud/issues/120))
* Release archives now carry the `docs/` tree alongside the binary, so the documentation you unpack :  including the fidelity manifest and the release's compatibility promises :  describes exactly the version you downloaded ([#127](https://github.com/skyoo2003/devcloud/issues/127))
### Removed
* Remove the dead, unregistered STS provider stub (`internal/services/sts`); STS is served by the IAM package ([#96](https://github.com/skyoo2003/devcloud/issues/96))
* Extract the web dashboard to a separate repository. The binary builds and serves no UI, only the opt-in admin API at `/devcloud/api/*`. ([#111](https://github.com/skyoo2003/devcloud/issues/111))
* Remove dead surface found by a repo-wide over-engineering audit: the event bus and admin WebSocket, the `GetMetrics` plugin API and `/devcloud/api/metrics` (resource counts remain on `/devcloud/api/services`), `shared.ResourceStore`, `gateway.ExtractAccountID`, and the `auth.enabled` key :  still read for one release so enabling it warns that credentials are accepted regardless. Drops the `gorilla/websocket` dependency. ([#120](https://github.com/skyoo2003/devcloud/issues/120))
### Fixed
* Route `X-Amz-Target` prefixes that contain dots (CodeConnections, DMS) to the right service; they misrouted to CloudTrail ([#96](https://github.com/skyoo2003/devcloud/issues/96))
* Unimplemented operations return `NotImplemented` (HTTP 501) instead of an empty `200`, so SDKs can tell a not-yet-emulated operation from an invalid one ([#96](https://github.com/skyoo2003/devcloud/issues/96))
* EC2: Describe{SecurityGroups,Tags,Addresses} honor their selectors and Filters instead of returning every resource, unknown IDs raise NotFound, batch Start/Stop is atomic, and duplicate or absent security group rules are rejected ([#97](https://github.com/skyoo2003/devcloud/issues/97))
* DynamoDB: numeric sort keys order by true value over the full 38 digits via a NUMTEXT collation, instead of a float CAST that lost precision past 2^53 ([#97](https://github.com/skyoo2003/devcloud/issues/97))
* Config-time warnings (deprecated `dashboard` key, unknown `DEVCLOUD_SERVICES` tier) now honor `logging.format`/`logging.level` instead of always printing as plain text before the logger is configured ([#113](https://github.com/skyoo2003/devcloud/issues/113))
* The weekly Smithy model sync could never report an update: it skipped every model already in the tree (all of them), and 14 entries of its hand-maintained service list 404'd upstream. The list is now derived from the tree, the workflow re-downloads with `--refresh`, and downloads are atomic so a failed fetch cannot delete a committed model. ([#120](https://github.com/skyoo2003/devcloud/issues/120))
* Codegen now parses operations bound to Smithy resource shapes, recovering 285 operations that were invisible to the generator (bedrock 0 of 101, lambda 19 of 85, ecs 12 of 76, transfer 29 of 71, sso-admin 67 of 79) ([#126](https://github.com/skyoo2003/devcloud/issues/126))
* The fidelity manifest now reads each provider's actual dispatch instead of intersecting with the Smithy model, recovering 226 served operations it had hidden (dynamodbstreams listed 4 of its 22, acm's UpdateCertificate, bedrock's InvokeModelWithResponseStream) and dropping 5 non-operations it had invented (identitystore Description/DisplayName/Emails, pipes DELETE/POST) ([#126](https://github.com/skyoo2003/devcloud/issues/126))
* EventBridge now drops a bus's or rule's tags when it is deleted. ARNs are derived from the name, so recreating a deleted resource reused its ARN and inherited the previous tags ([#126](https://github.com/skyoo2003/devcloud/issues/126))
* Restored CloudWatch's 17 CRUD-engine operations. The gateway picks the protocol from the request, not from the provider, so CloudWatch reaches the engine whenever a client speaks JSON :  filtering the registry by the provider's declared protocol had removed that coverage outright ([#126](https://github.com/skyoo2003/devcloud/issues/126))
* EventBridge rule ARNs now name their event bus, as AWS does. A rule name is unique per bus, so same-named rules on two custom buses previously shared one ARN :  and with it, one tag set, where tagging one rule changed the other's and deleting one wiped the survivor's ([#126](https://github.com/skyoo2003/devcloud/issues/126))
* CloudWatch now drops an alarm's tags when the alarm is deleted, so recreating an alarm under the same name no longer inherits the old one's tags ([#126](https://github.com/skyoo2003/devcloud/issues/126))
* Downloadable binaries now start, where releases built with `CGO_ENABLED=0` against a SQLite driver that required cgo exited at startup :  every tar.gz/zip binary, the Homebrew formula and the versioned `*-alpine` images. The driver is now pure Go, so no build needs a C toolchain or SQLite headers ([#128](https://github.com/skyoo2003/devcloud/issues/128))
* Service selection now matches what the docs promise: an empty `services` block starts nothing rather than every registered service, and `DEVCLOUD_SERVICES` names the running set outright instead of intersecting with the block. Previously `DEVCLOUD_SERVICES=sqs` alongside a block listing only `s3` started nothing at all ([#129](https://github.com/skyoo2003/devcloud/issues/129))
* CloudFront no longer fabricates a success for the 122 operations the fidelity manifest classifies as `unimplemented`, where its dispatch fallback answered HTTP 200 with an empty XML document that boto3 parses as a successful empty result. It now returns `NotImplemented` (HTTP 501), matching the other 32 providers that decline from their own dispatch default ([#129](https://github.com/skyoo2003/devcloud/issues/129))
* Generated routers now honour route patterns that constrain the query string, so operations distinguished only by a query parameter are reachable :  `matchURI` split the whole pattern into path segments, leaving CloudFront `TagResource` and `UntagResource` implemented but unroutable. Query-constrained routes are tried ahead of unconstrained ones, so a bare path cannot shadow a more specific route ([#129](https://github.com/skyoo2003/devcloud/issues/129))
* Released binaries now register their services, where GoReleaser built `cmd/devcloud/main.go` rather than the package and dropped the `imports.go` that blank-imports all 104 services :  every archive, the Homebrew formula and the container images exited at startup with `unknown service: s3`. The release gate now builds with GoReleaser instead of compiling the package, which is why the boto3 suite missed it ([#131](https://github.com/skyoo2003/devcloud/issues/131))
### Documentation
* Corrected what the fidelity manifest says an `unimplemented` operation returns: it claimed JSON and Query services answer `InvalidAction` (HTTP 400), where only the 46 providers falling through to the CRUD engine do and 32 answer `NotImplemented` (HTTP 501) from their own dispatch default. Only the failure itself is stable :  the specific code and status are documented, not guaranteed ([#129](https://github.com/skyoo2003/devcloud/issues/129))
* The roadmap, architecture and governance docs no longer describe DevCloud as pre-1.0. All three ship inside the release archive, so a v1.0 download would have carried a roadmap listing its own release as pending, an architecture overview naming Phase 1 as current, and a governance doc calling the API unstable :  contradicting the compatibility policy packaged beside them ([#130](https://github.com/skyoo2003/devcloud/issues/130))
## [v0.2.0](https://github.com/skyoo2003/devcloud/releases/tag/v0.2.0) - 2026-04-21
### Added
* Add GoReleaser + Changie release pipeline ([#26](https://github.com/skyoo2003/devcloud/issues/26))
### Changed
* Bump dependencies: golangci-lint-action, go-sqlite3, GitHub Actions (setup-python, stale, checkout, release-drafter), web packages (lucide-react, shadcn, react, typescript, base-ui) ([#27](https://github.com/skyoo2003/devcloud/issues/27))
### Fixed
* Fix slice memory allocation with excessive size value (code scanning alerts #19-#22) ([#6](https://github.com/skyoo2003/devcloud/issues/6))
* Remove reference to non-existent devcloud.yaml in Dockerfile ([#25](https://github.com/skyoo2003/devcloud/issues/25))
### Security
* Fix uncontrolled data used in path expression (code scanning alerts #1-#15) ([#23](https://github.com/skyoo2003/devcloud/issues/23))
## [v0.1.0](https://github.com/skyoo2003/devcloud/releases/tag/v0.1.0) - 2026-04-18

First public release of DevCloud :  a local development companion for cloud-native apps. Positioned as an on-ramp to the cloud, not a replacement: iterate locally without cloud bills, then land cleanly on your target CSP.

### Added

**Core runtime**

- Single-binary HTTP gateway on port **4747** with multi-protocol support (REST-XML, JSON 1.0, JSON 1.1, REST-JSON, Query) and middleware chain (error recovery, body limit, CORS, request ID, structured logging).
- Plugin registry with deterministic service initialization order and graceful shutdown.
- Zero-config startup: server runs with embedded default configuration if `devcloud.yaml` is absent.
- Config loader with `Load()` (strict) and `LoadOrDefault()` (graceful fallback to embedded).
- Environment-variable overrides: `DEVCLOUD_SERVICES` (with `tier1` / `tier2` / `tier3` / `all` shortcuts) and `DEVCLOUD_DATA_DIR`.

**AWS service coverage**

- 96 AWS services scaffolded from official Smithy models via an in-tree code generator.
- Big 6 fully implemented: **S3, SQS, DynamoDB, Lambda, IAM, STS**.
- Integration services: SNS, CloudWatch, CloudWatch Logs, KMS, SecretsManager, SSM, EventBridge, ECR, EC2, ECS, Route53, ACM, CloudFormation, and more.
- Cross-service integrations: CloudFormation provisioning, DynamoDB Streams -> Lambda, SQS -> Lambda, S3 -> Lambda, EventBridge -> SQS/SNS/Lambda, SNS -> SQS subscriptions.
- **96% boto3 compatibility** (671/699 tests passing against the official AWS SDK test surface).
- Port-aware URL construction in SQS, ECR, and CloudFormation response paths (opts-based, not hardcoded).

**Code generation pipeline**

- Smithy JSON model parser and template-driven Go generator.
- Weekly auto-sync workflow keeps models current with AWS upstream.
- Generated files (`internal/generated/**`) include SPDX license headers and are marked `DO NOT EDIT`.

**Web dashboard** (optional, gated on `dashboard.enabled`)

- Next.js 16 / React 19 / Tailwind UI served statically by the Go server.
- Service status, resource browser, WebSocket-based live API log stream.

**Docker packaging**

- Multi-stage production Dockerfile (Alpine runtime).
- Dockerfile.dev for hot-reload frontend development.
- `docker-compose.yml` wiring backend (port 4747) and Next.js dev server (port 3000).

**Testing**

- Go unit tests for every service package (108 packages, all green).
- Table-driven port-propagation regression tests in SQS, ECR, CloudFormation.
- Python/boto3 compatibility suite under `test/compatibility/`.

### Known Issues

- `auth.enabled: true` is accepted but SigV4 enforcement is not yet implemented; the server emits a warning at startup to make this visible.
- Lambda function invocation is a stub (accepts registration but does not execute handler code).
- Windows is not in the CI matrix; WSL2 is expected to work.
