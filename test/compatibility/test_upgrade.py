"""Data written by an earlier release still works after an upgrade.

DEVCLOUD_OLD_RELEASES holds one released binary per version, such as
v1.0.0/devcloud. Each creates one resource of each kind, and the binary under
test then opens the same data directory.
"""

import io
import json
import os
import subprocess
import zipfile

import boto3
import pytest
from botocore.config import Config

from conftest import _find_free_port, _wait_for_server

POLICY = json.dumps({"Version": "2012-10-17", "Statement": []})
KEY = {"id": {"S": "1"}}


class Server:
    def __init__(self, binary, data_dir):
        port = _find_free_port()
        self.url = f"http://localhost:{port}"
        self.process = subprocess.Popen(
            [os.path.abspath(binary)],
            cwd=data_dir,
            env=os.environ
            | {"DEVCLOUD_DATA_DIR": str(data_dir), "DEVCLOUD_PORT": str(port)},
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )

    def __enter__(self):
        try:
            _wait_for_server(self.url)
        except RuntimeError:
            self.__exit__()
            raise
        return self

    def __exit__(self, *_):
        self.process.terminate()
        self.process.wait(timeout=20)

    def client(self, service):
        return boto3.client(
            service,
            endpoint_url=self.url,
            region_name="us-east-1",
            aws_access_key_id="test",
            aws_secret_access_key="test",
            config=Config(retries={"max_attempts": 0}),
        )


def seed(server):
    """Create the old data and return the identifiers that AWS would generate."""
    ids = {}

    iam = server.client("iam")
    role = iam.create_role(RoleName="r", AssumeRolePolicyDocument=POLICY)["Role"]
    ids["policy"] = iam.create_policy(PolicyName="p", PolicyDocument=POLICY)["Policy"][
        "Arn"
    ]
    iam.attach_role_policy(RoleName="r", PolicyArn=ids["policy"])
    iam.create_user(UserName="u")

    s3 = server.client("s3")
    s3.create_bucket(Bucket="b")
    s3.put_object(Bucket="b", Key="k", Body=b"old", ContentType="text/plain")
    s3.put_bucket_versioning(Bucket="b", VersioningConfiguration={"Status": "Enabled"})

    sns = server.client("sns")
    ids["topic"] = sns.create_topic(Name="t")["TopicArn"]
    ids["subscription"] = sns.subscribe(
        TopicArn=ids["topic"],
        Protocol="sqs",
        Endpoint="arn:aws:sqs:us-east-1:000000000000:q",
        ReturnSubscriptionArn=True,
    )["SubscriptionArn"]

    kms = server.client("kms")
    ids["key"] = kms.create_key()["KeyMetadata"]["KeyId"]
    ids["cipher"] = kms.encrypt(KeyId=ids["key"], Plaintext=b"old")["CiphertextBlob"]

    ids["pool"] = server.client("cognito-idp").create_user_pool(PoolName="p")[
        "UserPool"
    ]["Id"]
    ids["api"] = server.client("apigatewayv2").create_api(
        Name="a", ProtocolType="HTTP"
    )["ApiId"]

    code = io.BytesIO()
    with zipfile.ZipFile(code, "w") as archive:
        archive.writestr("index.py", "def handler(event, context): return event")
    server.client("lambda").create_function(
        FunctionName="f",
        Runtime="python3.12",
        Role=role["Arn"],
        Handler="index.handler",
        Code={"ZipFile": code.getvalue()},
    )

    dynamodb = server.client("dynamodb")
    dynamodb.create_table(
        TableName="t",
        KeySchema=[{"AttributeName": "id", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "id", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    dynamodb.put_item(TableName="t", Item=KEY | {"v": {"N": "1"}})

    server.client("secretsmanager").create_secret(Name="s", SecretString="old")
    server.client("ecr").create_repository(repositoryName="ee")
    server.client("ssm").put_parameter(Name="/p", Value="old", Type="String")
    logs = server.client("logs")
    logs.create_log_group(logGroupName="g")
    logs.create_log_stream(logGroupName="g", logStreamName="s")
    logs.put_log_events(
        logGroupName="g",
        logStreamName="s",
        logEvents=[{"timestamp": 1767225600000, "message": "old"}],
    )
    return ids


@pytest.fixture(scope="module", params=["v1.0.0", "v1.7.0"])
def upgraded(request, tmp_path_factory):
    old = os.environ.get("DEVCLOUD_OLD_RELEASES")
    new = os.environ.get("DEVCLOUD_BIN")
    if not old or not new:
        if "CI" in os.environ:
            raise RuntimeError("DEVCLOUD_OLD_RELEASES and DEVCLOUD_BIN must be set")
        pytest.skip("DEVCLOUD_OLD_RELEASES or DEVCLOUD_BIN is not set")
    data_dir = tmp_path_factory.mktemp("upgrade")
    with Server(os.path.join(old, request.param, "devcloud"), data_dir) as server:
        ids = seed(server)
    with Server(new, data_dir) as server:
        yield server, ids


def test_iam(upgraded):
    server, ids = upgraded
    iam = server.client("iam")
    role = iam.get_role(RoleName="r")["Role"]
    assert role["MaxSessionDuration"] == 3600
    assert role["AssumeRolePolicyDocument"] == json.loads(POLICY)
    assert iam.get_user(UserName="u")["User"]["Path"] == "/"
    attached = iam.list_attached_role_policies(RoleName="r")["AttachedPolicies"]
    assert [p["PolicyArn"] for p in attached] == [ids["policy"]]

    versions = iam.list_policy_versions(PolicyArn=ids["policy"])["Versions"]
    assert [(v["VersionId"], v["IsDefaultVersion"]) for v in versions] == [("v1", True)]
    added = iam.create_policy_version(PolicyArn=ids["policy"], PolicyDocument=POLICY)
    assert added["PolicyVersion"]["VersionId"] == "v2"


def test_s3(upgraded):
    s3 = upgraded[0].client("s3")
    old = s3.get_object(Bucket="b", Key="k")
    assert (old["Body"].read(), old["ContentType"]) == (b"old", "text/plain")
    assert s3.get_bucket_versioning(Bucket="b")["Status"] == "Enabled"

    s3.put_bucket_accelerate_configuration(
        Bucket="b", AccelerateConfiguration={"Status": "Enabled"}
    )
    assert s3.get_bucket_accelerate_configuration(Bucket="b")["Status"] == "Enabled"


def test_sns(upgraded):
    server, ids = upgraded
    sns, sqs = server.client("sns"), server.client("sqs")
    attributes = sns.get_subscription_attributes(SubscriptionArn=ids["subscription"])
    assert attributes["Attributes"]["PendingConfirmation"] == "false"

    # Queues are in memory, so the subscribed queue has to be created again.
    url = sqs.create_queue(QueueName="q")["QueueUrl"]
    sns.publish(TopicArn=ids["topic"], Message="new")
    received = sqs.receive_message(QueueUrl=url, WaitTimeSeconds=10)["Messages"]
    assert json.loads(received[0]["Body"])["Message"] == "new"


def test_kms(upgraded):
    server, ids = upgraded
    kms = server.client("kms")
    assert kms.decrypt(CiphertextBlob=ids["cipher"])["Plaintext"] == b"old"
    assert not kms.get_key_rotation_status(KeyId=ids["key"])["KeyRotationEnabled"]
    kms.enable_key_rotation(KeyId=ids["key"])
    assert kms.get_key_rotation_status(KeyId=ids["key"])["KeyRotationEnabled"]


def test_new_settings_have_the_aws_default(upgraded):
    server, ids = upgraded
    pool = server.client("cognito-idp").describe_user_pool(UserPoolId=ids["pool"])
    assert pool["UserPool"]["DeletionProtection"] == "INACTIVE"
    api = server.client("apigatewayv2").get_api(ApiId=ids["api"])
    assert api["ApiKeySelectionExpression"] == "$request.header.x-api-key"
    function = server.client("lambda").get_function(FunctionName="f")
    assert function["Configuration"]["Architectures"] == ["x86_64"]


def test_other_stores(upgraded):
    server, _ = upgraded
    dynamodb = server.client("dynamodb")
    assert dynamodb.get_item(TableName="t", Key=KEY)["Item"]["v"] == {"N": "1"}
    assert not dynamodb.describe_table(TableName="t")["Table"][
        "DeletionProtectionEnabled"
    ]
    secrets = server.client("secretsmanager")
    assert secrets.get_secret_value(SecretId="s")["SecretString"] == "old"
    ecr = server.client("ecr")
    assert ecr.describe_repositories()["repositories"][0]["repositoryName"] == "ee"
    ssm = server.client("ssm")
    assert ssm.get_parameter(Name="/p")["Parameter"]["Value"] == "old"
    events = server.client("logs").get_log_events(logGroupName="g", logStreamName="s")
    assert [e["message"] for e in events["events"]] == ["old"]
