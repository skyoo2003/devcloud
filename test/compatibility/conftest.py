import json
import socket
import subprocess
import tempfile
import time
import urllib.request
import shutil
import pytest
import boto3
import os
import signal
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import shlex
import zipfile

from client_tools import resolve_tools, run_command

TERRAFORM_TEMPLATE = Path(__file__).with_name("terraform")


def _devcloud_data_path(server):
    if server is None:
        directory = os.environ.get("DEVCLOUD_DATA_DIR")
        if not directory:
            raise RuntimeError(
                "External SNS outbox verification requires DEVCLOUD_DATA_DIR"
            )
        directory = Path(directory)
    else:
        directory = server.devcloud_data_dir
    if not directory.is_dir() or not os.access(directory, os.R_OK | os.X_OK):
        raise RuntimeError("SNS test data directory must exist and be readable")
    return directory.resolve()


@pytest.fixture(scope="session")
def devcloud_data_dir(devcloud_server):
    return _devcloud_data_path(devcloud_server)


def _find_free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("localhost", 0))
        return s.getsockname()[1]


DEVCLOUD_PORT = int(os.environ.get("DEVCLOUD_PORT", "0"))
if DEVCLOUD_PORT == 0:
    DEVCLOUD_PORT = _find_free_port()
DEVCLOUD_URL = os.environ.get("DEVCLOUD_URL", f"http://localhost:{DEVCLOUD_PORT}")


def _build_devcloud_cmd(project_root, bin_path):
    """Build the devcloud command, conditionally adding -config if devcloud.yaml exists."""
    config_path = os.path.join(project_root, "devcloud.yaml")

    if bin_path:
        cmd = [bin_path]
    else:
        cmd = ["go", "run", "./cmd/devcloud"]

    if os.path.isfile(config_path):
        cmd.extend(["-config", "devcloud.yaml"])

    return cmd


def _start_server_error(cmd, project_root, env):
    """Re-run server with PIPE to capture stderr, then raise with diagnostic info."""
    debug_proc = subprocess.Popen(
        cmd,
        cwd=project_root,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    debug_timeout = 5
    try:
        _wait_for_server(DEVCLOUD_URL, timeout=debug_timeout)
    except RuntimeError:
        pass
    debug_proc.kill()
    debug_proc.wait()
    stderr = debug_proc.stderr.read().decode(errors="replace")
    raise RuntimeError(
        f"devcloud server did not start within {debug_timeout}s (diagnostic re-run).\n"
        f"command: {' '.join(cmd)}\n"
        f"stderr:\n{stderr}"
    ) from None


def _wait_for_server(url, timeout=30, interval=0.5):
    """Poll server until it responds or timeout."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            urllib.request.urlopen(url, timeout=2)
            return True
        except Exception:
            time.sleep(interval)
    raise RuntimeError(f"devcloud server did not start within {timeout}s")


@pytest.fixture(scope="session")
def devcloud_server():
    """Start devcloud server for the test session.

    Modes:
      - DEVCLOUD_EXTERNAL=1: connect to an already-running server (e.g. Docker)
      - DEVCLOUD_BIN=/path: run a pre-built binary
      - (default): run via ``go run``
    """
    if os.environ.get("DEVCLOUD_EXTERNAL"):
        _wait_for_server(DEVCLOUD_URL)
        yield None
        return

    bin_path = os.environ.get("DEVCLOUD_BIN")
    project_root = os.path.join(os.path.dirname(__file__), "../..")

    # Use a fresh temporary directory for each test session so runs never
    # collide with stale data.  The directory is cleaned up after the session.
    data_dir = tempfile.mkdtemp(prefix="devcloud-test-")

    cmd = _build_devcloud_cmd(project_root, bin_path)

    env = os.environ.copy()
    env["CGO_ENABLED"] = "1"
    env["DEVCLOUD_DATA_DIR"] = data_dir
    env["DEVCLOUD_PORT"] = str(DEVCLOUD_PORT)

    proc = subprocess.Popen(
        cmd,
        cwd=project_root,
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    proc.devcloud_data_dir = Path(data_dir)
    try:
        _wait_for_server(DEVCLOUD_URL)
    except RuntimeError:
        proc.kill()
        proc.wait()
        _start_server_error(cmd, project_root, env)
    yield proc
    proc.send_signal(signal.SIGINT)
    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        proc.kill()
    shutil.rmtree(data_dir, ignore_errors=True)


def _make_client(service_name):
    """Create a boto3 client pointing at devcloud."""
    from botocore.config import Config

    config_kwargs = {
        "connect_timeout": 5,
        "read_timeout": 10,
        "retries": {"max_attempts": 0},
    }
    # Newer botocore versions support inject_host_prefix — disable so services
    # like MWAA (api.) and IoT data plane don't prepend subdomains that can't
    # resolve against localhost.
    try:
        config = Config(**config_kwargs, inject_host_prefix=False)
    except TypeError:
        config = Config(**config_kwargs)
    return boto3.client(
        service_name,
        endpoint_url=DEVCLOUD_URL,
        aws_access_key_id="test",
        aws_secret_access_key="test",
        region_name="us-east-1",
        config=config,
    )


@pytest.fixture
def service_client(devcloud_server):
    """Boto3 client factory for any service, by name.

    Every named fixture below wraps this same call. Writing one more of them per
    service is the only step of adding a service that scales with the size of
    the fleet, so a new service gets a test through this factory instead.
    """
    return _make_client


def _client_env():
    env = os.environ.copy()
    env.update(
        {
            "AWS_ACCESS_KEY_ID": "test",
            "AWS_SECRET_ACCESS_KEY": "test",
            "AWS_EC2_METADATA_DISABLED": "true",
            "AWS_PAGER": "",
        }
    )
    return env


@pytest.fixture(scope="session")
def compat_tools():
    root = os.environ.get("DEVCLOUD_COMPAT_TOOLS")
    if not root:
        if "CI" not in os.environ:
            pytest.skip("DEVCLOUD_COMPAT_TOOLS is not set")
        raise RuntimeError("DEVCLOUD_COMPAT_TOOLS must point to pinned client binaries")
    return resolve_tools(Path(root))


@pytest.fixture
def aws_cli(devcloud_server, compat_tools):
    def invoke(command):
        return run_command(
            [
                str(compat_tools.aws),
                "--endpoint-url",
                DEVCLOUD_URL,
                "--region",
                "us-east-1",
                "--output",
                "json",
                *shlex.split(command),
            ],
            env=_client_env(),
        )

    return invoke


@pytest.fixture(scope="session")
def terraform_runs(request, devcloud_server, compat_tools, tmp_path_factory):
    """Run the selected Terraform modules side by side; one future per module.

    Most of the time goes into the fixed waits of the AWS provider, about a
    minute for deleting one SQS queue.
    """
    root = tmp_path_factory.mktemp("terraform")
    env = _client_env() | {
        "AWS_ENDPOINT_URL": DEVCLOUD_URL,
        "TF_DATA_DIR": str(root / "init" / ".terraform"),
    }

    def terraform(workspace, command, *args):
        return run_command(
            [str(compat_tools.terraform), command, "-no-color", "-input=false", *args],
            cwd=workspace,
            env=env,
            timeout=180,
        )

    def workspace(name, *sources):
        path = root / name
        path.mkdir()
        for source in (TERRAFORM_TEMPLATE, *sources):
            for file in source.iterdir():
                if file.is_file():
                    shutil.copy(file, path)
        return path

    def run(module):
        path = workspace(module, TERRAFORM_TEMPLATE / "modules" / module)
        with zipfile.ZipFile(path / "function.zip", "w") as archive:
            archive.writestr("f.py", "def handler(event, context): return event")
        return (
            terraform(path, "apply", "-auto-approve"),
            terraform(path, "plan", "-detailed-exitcode"),
            terraform(path, "destroy", "-auto-approve"),
        )

    result = terraform(workspace("init"), "init", "-lockfile=readonly")
    assert result.returncode == 0, result.stderr

    modules = [
        item.callspec.params["module"]
        for item in request.session.items
        if "terraform_runs" in item.fixturenames
    ]
    with ThreadPoolExecutor(6) as executor:
        yield {module: executor.submit(run, module) for module in modules}


# --- Existing service fixtures ---


@pytest.fixture
def s3_client(devcloud_server):
    return _make_client("s3")


@pytest.fixture
def sqs_client(devcloud_server):
    return _make_client("sqs")


@pytest.fixture
def dynamodb_client(devcloud_server):
    return _make_client("dynamodb")


@pytest.fixture
def iam_client(devcloud_server):
    return _make_client("iam")


@pytest.fixture
def sts_client(devcloud_server):
    return _make_client("sts")


@pytest.fixture
def lambda_client(devcloud_server):
    return _make_client("lambda")


@pytest.fixture
def sns_client(devcloud_server):
    return _make_client("sns")


@pytest.fixture
def kms_client(devcloud_server):
    return _make_client("kms")


@pytest.fixture
def secretsmanager_client(devcloud_server):
    return _make_client("secretsmanager")


@pytest.fixture
def ssm_client(devcloud_server):
    return _make_client("ssm")


@pytest.fixture
def logs_client(devcloud_server):
    return _make_client("logs")


@pytest.fixture
def cloudwatch_client(devcloud_server):
    return _make_client("cloudwatch")


@pytest.fixture
def events_client(devcloud_server):
    return _make_client("events")


@pytest.fixture
def ec2_client(devcloud_server):
    return _make_client("ec2")


@pytest.fixture
def ecs_client(devcloud_server):
    return _make_client("ecs")


@pytest.fixture
def ecr_client(devcloud_server):
    return _make_client("ecr")


@pytest.fixture
def route53_client(devcloud_server):
    return _make_client("route53")


@pytest.fixture
def acm_client(devcloud_server):
    return _make_client("acm")


# --- New service fixtures ---


@pytest.fixture
def rds_client(devcloud_server):
    return _make_client("rds")


@pytest.fixture
def cloudformation_client(devcloud_server):
    return _make_client("cloudformation")


@pytest.fixture
def elasticache_client(devcloud_server):
    return _make_client("elasticache")


@pytest.fixture
def elbv2_client(devcloud_server):
    return _make_client("elbv2")


@pytest.fixture
def redshift_client(devcloud_server):
    return _make_client("redshift")


@pytest.fixture
def ses_client(devcloud_server):
    return _make_client("ses")


@pytest.fixture
def autoscaling_client(devcloud_server):
    return _make_client("autoscaling")


@pytest.fixture
def docdb_client(devcloud_server):
    return _make_client("docdb")


@pytest.fixture
def neptune_client(devcloud_server):
    return _make_client("neptune")


@pytest.fixture
def elasticbeanstalk_client(devcloud_server):
    return _make_client("elasticbeanstalk")


@pytest.fixture
def cloudsearch_client(devcloud_server):
    return _make_client("cloudsearch")


@pytest.fixture
def apigatewayv2_client(devcloud_server):
    return _make_client("apigatewayv2")


@pytest.fixture
def opensearch_client(devcloud_server):
    return _make_client("opensearch")


@pytest.fixture
def waf_client(devcloud_server):
    return _make_client("waf")


@pytest.fixture
def backup_client(devcloud_server):
    return _make_client("backup")


@pytest.fixture
def glue_client(devcloud_server):
    return _make_client("glue")


@pytest.fixture
def sagemaker_client(devcloud_server):
    return _make_client("sagemaker")


@pytest.fixture
def iot_client(devcloud_server):
    return _make_client("iot")


@pytest.fixture
def route53resolver_client(devcloud_server):
    return _make_client("route53resolver")


@pytest.fixture
def sesv2_client(devcloud_server):
    return _make_client("sesv2")


@pytest.fixture
def pinpoint_client(devcloud_server):
    return _make_client("pinpoint")


# --- Extended service fixtures ---


@pytest.fixture
def acmpca_client(devcloud_server):
    return _make_client("acm-pca")


@pytest.fixture
def amplify_client(devcloud_server):
    return _make_client("amplify")


@pytest.fixture
def appconfig_client(devcloud_server):
    return _make_client("appconfig")


@pytest.fixture
def applicationautoscaling_client(devcloud_server):
    return _make_client("application-autoscaling")


@pytest.fixture
def appsync_client(devcloud_server):
    return _make_client("appsync")


@pytest.fixture
def athena_client(devcloud_server):
    return _make_client("athena")


@pytest.fixture
def batch_client(devcloud_server):
    return _make_client("batch")


@pytest.fixture
def bedrock_client(devcloud_server):
    return _make_client("bedrock")


@pytest.fixture
def cloudfront_client(devcloud_server):
    return _make_client("cloudfront")


@pytest.fixture
def cloudtrail_client(devcloud_server):
    return _make_client("cloudtrail")


@pytest.fixture
def codeartifact_client(devcloud_server):
    return _make_client("codeartifact")


@pytest.fixture
def codebuild_client(devcloud_server):
    return _make_client("codebuild")


@pytest.fixture
def codecommit_client(devcloud_server):
    return _make_client("codecommit")


@pytest.fixture
def codedeploy_client(devcloud_server):
    return _make_client("codedeploy")


@pytest.fixture
def codepipeline_client(devcloud_server):
    return _make_client("codepipeline")


@pytest.fixture
def cognitoidentity_client(devcloud_server):
    return _make_client("cognito-identity")


@pytest.fixture
def cognitoidp_client(devcloud_server):
    return _make_client("cognito-idp")


@pytest.fixture
def configservice_client(devcloud_server):
    return _make_client("config")


@pytest.fixture
def costexplorer_client(devcloud_server):
    return _make_client("ce")


@pytest.fixture
def dynamodbstreams_client(devcloud_server):
    return _make_client("dynamodbstreams")


@pytest.fixture
def ebs_client(devcloud_server):
    return _make_client("ebs")


@pytest.fixture
def efs_client(devcloud_server):
    return _make_client("efs")


@pytest.fixture
def eks_client(devcloud_server):
    return _make_client("eks")


@pytest.fixture
def elasticsearch_client(devcloud_server):
    return _make_client("es")


@pytest.fixture
def emr_client(devcloud_server):
    return _make_client("emr")


@pytest.fixture
def firehose_client(devcloud_server):
    return _make_client("firehose")


@pytest.fixture
def fis_client(devcloud_server):
    return _make_client("fis")


@pytest.fixture
def glacier_client(devcloud_server):
    return _make_client("glacier")


@pytest.fixture
def iotdata_client(devcloud_server):
    return _make_client("iot-data")


@pytest.fixture
def iotwireless_client(devcloud_server):
    return _make_client("iotwireless")


@pytest.fixture
def kafka_client(devcloud_server):
    return _make_client("kafka")


@pytest.fixture
def kinesis_client(devcloud_server):
    return _make_client("kinesis")


@pytest.fixture
def kinesisanalyticsv2_client(devcloud_server):
    return _make_client("kinesisanalyticsv2")


@pytest.fixture
def lakeformation_client(devcloud_server):
    return _make_client("lakeformation")


@pytest.fixture
def managedblockchain_client(devcloud_server):
    return _make_client("managedblockchain")


@pytest.fixture
def memorydb_client(devcloud_server):
    return _make_client("memorydb")


@pytest.fixture
def mq_client(devcloud_server):
    return _make_client("mq")


@pytest.fixture
def mwaa_client(devcloud_server):
    return _make_client("mwaa")


@pytest.fixture
def organizations_client(devcloud_server):
    return _make_client("organizations")


@pytest.fixture
def ram_client(devcloud_server):
    return _make_client("ram")


@pytest.fixture
def resourcegroups_client(devcloud_server):
    return _make_client("resource-groups")


@pytest.fixture
def resourcegroupstagging_client(devcloud_server):
    return _make_client("resourcegroupstaggingapi")


@pytest.fixture
def servicediscovery_client(devcloud_server):
    return _make_client("servicediscovery")


@pytest.fixture
def sfn_client(devcloud_server):
    return _make_client("stepfunctions")


@pytest.fixture
def shield_client(devcloud_server):
    return _make_client("shield")


@pytest.fixture
def ssoadmin_client(devcloud_server):
    return _make_client("sso-admin")


@pytest.fixture
def support_client(devcloud_server):
    return _make_client("support")


@pytest.fixture
def swf_client(devcloud_server):
    return _make_client("swf")


@pytest.fixture
def textract_client(devcloud_server):
    return _make_client("textract")


@pytest.fixture
def timestreamwrite_client(devcloud_server):
    return _make_client("timestream-write")


@pytest.fixture
def transcribe_client(devcloud_server):
    return _make_client("transcribe")


@pytest.fixture
def transfer_client(devcloud_server):
    return _make_client("transfer")


@pytest.fixture
def wafv2_client(devcloud_server):
    return _make_client("wafv2")


@pytest.fixture
def xray_client(devcloud_server):
    return _make_client("xray")


@pytest.fixture
def pipes_client(devcloud_server):
    return _make_client("pipes")


@pytest.fixture
def cloudcontrol_client(devcloud_server):
    return _make_client("cloudcontrol")


@pytest.fixture
def account_client(devcloud_server):
    return _make_client("account")


@pytest.fixture
def mediaconvert_client(devcloud_server):
    return _make_client("mediaconvert")


@pytest.fixture
def codeconnections_client(devcloud_server):
    return _make_client("codeconnections")


@pytest.fixture
def dms_client(devcloud_server):
    return _make_client("dms")


@pytest.fixture
def verifiedpermissions_client(devcloud_server):
    return _make_client("verifiedpermissions")


@pytest.fixture
def s3tables_client(devcloud_server):
    return _make_client("s3tables")


@pytest.fixture
def scheduler_client(devcloud_server):
    return _make_client("scheduler")


@pytest.fixture
def identitystore_client(devcloud_server):
    return _make_client("identitystore")


@pytest.fixture
def serverlessrepo_client(devcloud_server):
    return _make_client("serverlessrepo")


# These modules ask every service something. A success there says that a service
# answers, not that the answer was checked.
UNCHECKED_MODULES = {
    "test_handverified_is_reachable",
    "test_no_fabricated_success",
    "test_service_smoke",
    "test_unimplemented_ops",
}
_calls = []
_client_verified = {}


@pytest.fixture(scope="session", autouse=True)
def _record_boto3_calls():
    from botocore.client import BaseClient

    original = BaseClient._make_api_call

    def call(self, operation, params):
        response = original(self, operation, params)
        _calls.append((self.meta.service_model.service_name, operation))
        return response

    BaseClient._make_api_call = call
    yield
    BaseClient._make_api_call = original


def pytest_runtest_logreport(report):
    """Keep the operations that succeeded in a test that passed."""
    if report.when != "call":
        return
    module = Path(report.location[0]).stem
    if report.passed and module not in UNCHECKED_MODULES:
        for client, operation in _calls:
            _client_verified.setdefault(client, set()).add(operation)
    _calls.clear()


def pytest_sessionfinish(exitstatus):
    path = os.environ.get("DEVCLOUD_CLIENT_VERIFIED")
    if not path or exitstatus != 0:
        return
    import _coverage

    manifest = _coverage.load_manifest()
    # "events" is the client of two services; the gateway sends it to eventbridge.
    names = {
        _coverage.boto3_name(service): service
        for service in sorted(manifest, key=lambda s: s != "cloudwatchevents")
    }
    verified = {
        names[client]: sorted(operations)
        for client, operations in _client_verified.items()
        if client in names
    }
    Path(path).write_text(json.dumps(verified, indent=2, sort_keys=True) + "\n")


def pytest_collection_modifyitems(items):
    if os.environ.get("DEVCLOUD_LAMBDA_RUNTIME_TESTS") != "1":
        marker = pytest.mark.skip(
            reason="Set DEVCLOUD_LAMBDA_RUNTIME_TESTS=1 for actual Docker execution"
        )
        for item in items:
            if "lambda_runtime" in item.keywords:
                item.add_marker(marker)


@pytest.fixture(scope="session")
def lambda_runtime_enabled():
    for cmd in (
        ["docker", "info"],
        ["docker", "image", "inspect", "public.ecr.aws/lambda/python:3.12"],
        ["docker", "image", "inspect", "public.ecr.aws/lambda/nodejs:22"],
    ):
        result = subprocess.run(cmd, capture_output=True, text=True)
        assert result.returncode == 0, (
            f"Required Lambda runtime unavailable: {cmd}: {result.stderr}"
        )


@pytest.fixture
def runtime_lambda_client(devcloud_server, lambda_runtime_enabled):
    from botocore.config import Config

    return boto3.client(
        "lambda",
        endpoint_url=DEVCLOUD_URL,
        region_name="us-east-1",
        aws_access_key_id="test",
        aws_secret_access_key="test",
        config=Config(read_timeout=60, retries={"max_attempts": 0}),
    )
