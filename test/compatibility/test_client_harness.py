import json


def test_aws_cli_uses_devcloud_endpoint(aws_cli):
    result = aws_cli("sts get-caller-identity")

    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout)["Account"]
