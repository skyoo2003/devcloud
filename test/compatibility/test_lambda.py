import base64
import io
import zipfile

import pytest
from botocore.exceptions import ClientError


def _create_test_function(client, name):
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("handler.py", "def handler(event, context): return {}")
    buf.seek(0)
    try:
        client.create_function(
            FunctionName=name,
            Runtime="python3.12",
            Role="arn:aws:iam::000000000000:role/test",
            Handler="handler.handler",
            Code={"ZipFile": buf.read()},
        )
    except client.exceptions.ResourceConflictException:
        pass


def test_create_function(lambda_client):
    code_zip = base64.b64decode("UEsFBgAAAAAAAAAAAAAAAAAAAAAAAA==")  # minimal zip
    response = lambda_client.create_function(
        FunctionName="test-func",
        Runtime="python3.12",
        Handler="index.handler",
        Role="arn:aws:iam::000000000000:role/lambda-role",
        Code={"ZipFile": code_zip},
    )
    assert response["FunctionName"] == "test-func"
    assert "FunctionArn" in response


def test_list_functions(lambda_client):
    code_zip = base64.b64decode("UEsFBgAAAAAAAAAAAAAAAAAAAAAAAA==")
    lambda_client.create_function(
        FunctionName="list-func-1",
        Runtime="python3.12",
        Handler="index.handler",
        Role="arn:aws:iam::000000000000:role/role",
        Code={"ZipFile": code_zip},
    )
    lambda_client.create_function(
        FunctionName="list-func-2",
        Runtime="python3.12",
        Handler="index.handler",
        Role="arn:aws:iam::000000000000:role/role",
        Code={"ZipFile": code_zip},
    )
    response = lambda_client.list_functions()
    names = [f["FunctionName"] for f in response["Functions"]]
    assert "list-func-1" in names
    assert "list-func-2" in names


def test_get_function(lambda_client):
    code_zip = base64.b64decode("UEsFBgAAAAAAAAAAAAAAAAAAAAAAAA==")
    lambda_client.create_function(
        FunctionName="get-func",
        Runtime="python3.12",
        Handler="index.handler",
        Role="arn:aws:iam::000000000000:role/role",
        Code={"ZipFile": code_zip},
    )
    response = lambda_client.get_function(FunctionName="get-func")
    assert response["Configuration"]["FunctionName"] == "get-func"


def test_delete_function(lambda_client):
    code_zip = base64.b64decode("UEsFBgAAAAAAAAAAAAAAAAAAAAAAAA==")
    lambda_client.create_function(
        FunctionName="del-func",
        Runtime="python3.12",
        Handler="index.handler",
        Role="arn:aws:iam::000000000000:role/role",
        Code={"ZipFile": code_zip},
    )
    lambda_client.delete_function(FunctionName="del-func")
    try:
        lambda_client.get_function(FunctionName="del-func")
        assert False, "Expected ResourceNotFoundException"
    except lambda_client.exceptions.ClientError as e:
        assert "ResourceNotFoundException" in str(e) or "404" in str(e)


def test_invoke_dry_run(lambda_client):
    _create_test_function(lambda_client, "invoke-func")
    response = lambda_client.invoke(FunctionName="invoke-func", InvocationType="DryRun")
    assert response["StatusCode"] == 204


def test_invoke_nonexistent_function(lambda_client):
    with pytest.raises(ClientError) as exc:
        lambda_client.invoke(FunctionName="no-such-func")
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"


def test_create_duplicate_function(lambda_client):
    code_zip = base64.b64decode("UEsFBgAAAAAAAAAAAAAAAAAAAAAAAA==")
    lambda_client.create_function(
        FunctionName="dup-func",
        Runtime="python3.12",
        Handler="index.handler",
        Role="arn:aws:iam::000000000000:role/role",
        Code={"ZipFile": code_zip},
    )
    with pytest.raises(ClientError) as exc:
        lambda_client.create_function(
            FunctionName="dup-func",
            Runtime="python3.12",
            Handler="index.handler",
            Role="arn:aws:iam::000000000000:role/role",
            Code={"ZipFile": code_zip},
        )
    assert exc.value.response["Error"]["Code"] == "ResourceConflictException"


def test_update_function_configuration(lambda_client):
    code_zip = base64.b64decode("UEsFBgAAAAAAAAAAAAAAAAAAAAAAAA==")
    lambda_client.create_function(
        FunctionName="update-config-func",
        Runtime="python3.12",
        Handler="index.handler",
        Role="arn:aws:iam::000000000000:role/role",
        Code={"ZipFile": code_zip},
    )
    resp = lambda_client.update_function_configuration(
        FunctionName="update-config-func",
        Handler="index.new_handler",
        MemorySize=256,
    )
    assert resp["Handler"] == "index.new_handler"
    assert resp["MemorySize"] == 256


def test_update_function_code(lambda_client):
    code_zip = base64.b64decode("UEsFBgAAAAAAAAAAAAAAAAAAAAAAAA==")
    lambda_client.create_function(
        FunctionName="update-code-func",
        Runtime="python3.12",
        Handler="index.handler",
        Role="arn:aws:iam::000000000000:role/role",
        Code={"ZipFile": code_zip},
    )
    resp = lambda_client.update_function_code(
        FunctionName="update-code-func",
        ZipFile=code_zip,
    )
    assert resp["FunctionName"] == "update-code-func"


def test_publish_version(lambda_client):
    _create_test_function(lambda_client, "ver-func")
    resp = lambda_client.publish_version(FunctionName="ver-func")
    assert resp["Version"] == "1"
    versions = lambda_client.list_versions_by_function(FunctionName="ver-func")
    assert any(v["Version"] == "1" for v in versions["Versions"])


def test_aliases(lambda_client):
    _create_test_function(lambda_client, "alias-func")
    lambda_client.publish_version(FunctionName="alias-func")
    resp = lambda_client.create_alias(
        FunctionName="alias-func",
        Name="prod",
        FunctionVersion="1",
    )
    assert resp["Name"] == "prod"
    got = lambda_client.get_alias(FunctionName="alias-func", Name="prod")
    assert got["FunctionVersion"] == "1"
    lambda_client.update_alias(
        FunctionName="alias-func",
        Name="prod",
        FunctionVersion="1",
    )
    aliases = lambda_client.list_aliases(FunctionName="alias-func")
    assert any(a["Name"] == "prod" for a in aliases["Aliases"])
    lambda_client.delete_alias(FunctionName="alias-func", Name="prod")


def test_function_tags(lambda_client):
    _create_test_function(lambda_client, "tag-func")
    arn = "arn:aws:lambda:us-east-1:000000000000:function:tag-func"
    lambda_client.tag_resource(Resource=arn, Tags={"env": "test"})
    resp = lambda_client.list_tags(Resource=arn)
    assert resp["Tags"]["env"] == "test"
    lambda_client.untag_resource(Resource=arn, TagKeys=["env"])


def test_waiters_after_create_and_update(lambda_client):
    _create_test_function(lambda_client, "waiter-func")
    fast = {"Delay": 1, "MaxAttempts": 2}
    lambda_client.get_waiter("function_active_v2").wait(
        FunctionName="waiter-func", WaiterConfig=fast
    )
    lambda_client.update_function_configuration(FunctionName="waiter-func", Timeout=5)
    lambda_client.get_waiter("function_updated_v2").wait(
        FunctionName="waiter-func", WaiterConfig=fast
    )


def _zip(source):
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("handler.py", source)
    return buf.getvalue()


def test_active_and_updated_waiters(lambda_client):
    _create_test_function(lambda_client, "configuration-func")
    fast = {"Delay": 1, "MaxAttempts": 2}
    for waiter in ("function_active", "function_updated"):
        lambda_client.get_waiter(waiter).wait(
            FunctionName="configuration-func", WaiterConfig=fast
        )
    version = lambda_client.publish_version(FunctionName="configuration-func")
    lambda_client.get_waiter("published_version_active").wait(
        FunctionName="configuration-func",
        Qualifier=version["Version"],
        WaiterConfig=fast,
    )
    got = lambda_client.get_function_configuration(
        FunctionName="configuration-func", Qualifier="1"
    )
    assert got["Version"] == "1"
    assert got["FunctionArn"].endswith(":configuration-func:1")


def test_delete_one_version_keeps_the_function(lambda_client):
    name = "delete-version-func"
    _create_test_function(lambda_client, name)
    lambda_client.publish_version(FunctionName=name)
    lambda_client.publish_version(FunctionName=name)
    lambda_client.create_alias(FunctionName=name, Name="prod", FunctionVersion="1")

    with pytest.raises(lambda_client.exceptions.ResourceConflictException):
        lambda_client.delete_function(FunctionName=name, Qualifier="1")
    with pytest.raises(lambda_client.exceptions.InvalidParameterValueException):
        lambda_client.delete_function(FunctionName=name, Qualifier="$LATEST")
    lambda_client.delete_function(FunctionName=name, Qualifier="2")

    versions = lambda_client.list_versions_by_function(FunctionName=name)["Versions"]
    assert [v["Version"] for v in versions] == ["$LATEST", "1"]
    alias = lambda_client.get_alias(FunctionName=name, Name="prod")
    assert alias["FunctionVersion"] == "1"


def test_code_from_s3(lambda_client, s3_client):
    old, new = _zip("old = 1"), _zip("handler = 'a longer body'")
    s3_client.create_bucket(Bucket="lambda-code")
    s3_client.put_object(Bucket="lambda-code", Key="a dir/old+1.zip", Body=old)
    s3_client.put_object(
        Bucket="lambda-code", Key="new.zip", Body=new, ContentEncoding="gzip"
    )
    created = lambda_client.create_function(
        FunctionName="s3-func",
        Runtime="python3.12",
        Role="arn:aws:iam::000000000000:role/test",
        Handler="handler.handler",
        Code={"S3Bucket": "lambda-code", "S3Key": "a dir/old+1.zip"},
    )
    assert created["CodeSize"] == len(old)

    def update(**code):
        return lambda_client.update_function_code(FunctionName="s3-func", **code)

    def size():
        return lambda_client.get_function(FunctionName="s3-func")["Configuration"][
            "CodeSize"
        ]

    invalid = lambda_client.exceptions.InvalidParameterValueException
    for code in (
        {},
        {"S3Bucket": "lambda-code", "S3Key": "missing.zip"},
        {"S3Bucket": "no-such-bucket", "S3Key": "new.zip"},
        {"S3Bucket": "lambda-code", "S3Key": "new.zip", "S3ObjectVersion": "1"},
    ):
        with pytest.raises(invalid):
            update(**code)
    update(S3Bucket="lambda-code", S3Key="new.zip", DryRun=True)
    assert size() == len(old)

    update(S3Bucket="lambda-code", S3Key="new.zip")
    assert size() == len(new)


def test_add_permission_twice_is_a_conflict(lambda_client):
    _create_test_function(lambda_client, "permission-func")
    statement = {
        "FunctionName": "permission-func",
        "StatementId": "s3",
        "Action": "lambda:InvokeFunction",
        "Principal": "s3.amazonaws.com",
    }
    lambda_client.add_permission(**statement)
    with pytest.raises(lambda_client.exceptions.ResourceConflictException):
        lambda_client.add_permission(**statement)


def test_unknown_runtime_is_rejected(lambda_client):
    with pytest.raises(ClientError) as exc:
        lambda_client.create_function(
            FunctionName="unknown-runtime",
            Runtime="no-such-runtime",
            Role="arn:aws:iam::000000000000:role/test",
            Handler="handler.handler",
            Code={"ZipFile": b"zip"},
        )
    assert exc.value.response["Error"]["Code"] == "InvalidParameterValueException"


def test_event_source_mapping(lambda_client):
    _create_test_function(lambda_client, "esm-func")
    resp = lambda_client.create_event_source_mapping(
        FunctionName="esm-func",
        EventSourceArn="arn:aws:sqs:us-east-1:000000000000:my-queue",
        BatchSize=5,
    )
    uuid = resp["UUID"]
    assert resp["FunctionArn"].endswith("esm-func")
    got = lambda_client.get_event_source_mapping(UUID=uuid)
    assert got["BatchSize"] == 5
    lambda_client.update_event_source_mapping(UUID=uuid, BatchSize=10)
    updated = lambda_client.get_event_source_mapping(UUID=uuid)
    assert updated["BatchSize"] == 10
    mappings = lambda_client.list_event_source_mappings(FunctionName="esm-func")
    assert any(m["UUID"] == uuid for m in mappings["EventSourceMappings"])
    lambda_client.delete_event_source_mapping(UUID=uuid)


def test_event_source_mapping_response_types(lambda_client):
    _create_test_function(lambda_client, "esm-report-func")
    report = ["ReportBatchItemFailures"]
    created = lambda_client.create_event_source_mapping(
        FunctionName="esm-report-func",
        EventSourceArn="arn:aws:sqs:us-east-1:000000000000:report-queue",
        FunctionResponseTypes=report,
    )
    assert created["FunctionResponseTypes"] == report
    uuid = created["UUID"]
    lambda_client.update_event_source_mapping(UUID=uuid, FunctionResponseTypes=[])
    got = lambda_client.get_event_source_mapping(UUID=uuid)
    assert got["FunctionResponseTypes"] == []
    lambda_client.delete_event_source_mapping(UUID=uuid)


def test_invoke_without_docker_returns_service_error(tmp_path):
    import os
    import subprocess
    from pathlib import Path
    import boto3
    from botocore.config import Config
    from conftest import _find_free_port, _wait_for_server

    binary = os.environ.get("DEVCLOUD_BIN")
    if not binary:
        binary = str(tmp_path / "devcloud")
        subprocess.run(
            ["go", "build", "-o", binary, "./cmd/devcloud"],
            check=True,
            env={**os.environ, "CGO_ENABLED": "0"},
        )
    binary = str(Path(binary).resolve())
    port = _find_free_port()
    endpoint = f"http://localhost:{port}"
    env = {
        **os.environ,
        "PATH": str(tmp_path / "empty-path"),
        "DEVCLOUD_PORT": str(port),
        "DEVCLOUD_DATA_DIR": str(tmp_path / "data"),
    }
    proc = subprocess.Popen(
        [binary], env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
    )
    try:
        _wait_for_server(endpoint)
        client = boto3.client(
            "lambda",
            endpoint_url=endpoint,
            region_name="us-east-1",
            aws_access_key_id="test",
            aws_secret_access_key="test",
            config=Config(retries={"max_attempts": 0}),
        )
        _create_test_function(client, "no-docker")
        with pytest.raises(ClientError) as exc:
            client.invoke(FunctionName="no-docker", Payload=b"{}")
        assert exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 503
        assert exc.value.response["Error"]["Code"] == "ServiceException"
    finally:
        proc.terminate()
        proc.wait(timeout=10)
