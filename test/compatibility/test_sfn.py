import json
import pytest
from botocore.exceptions import ClientError


SIMPLE_DEFINITION = json.dumps(
    {
        "StartAt": "Pass",
        "States": {"Pass": {"Type": "Pass", "End": True}},
    }
)


def test_create_and_describe_state_machine(sfn_client):
    resp = sfn_client.create_state_machine(
        name="compat-sm",
        definition=SIMPLE_DEFINITION,
        roleArn="arn:aws:iam::123456789012:role/test",
    )
    sm_arn = resp["stateMachineArn"]
    assert sm_arn

    desc = sfn_client.describe_state_machine(stateMachineArn=sm_arn)
    assert desc["name"] == "compat-sm"


def test_list_state_machines(sfn_client):
    sfn_client.create_state_machine(
        name="list-sm-1",
        definition=SIMPLE_DEFINITION,
        roleArn="arn:aws:iam::123456789012:role/test",
    )
    resp = sfn_client.list_state_machines()
    names = [sm["name"] for sm in resp["stateMachines"]]
    assert "list-sm-1" in names


def test_delete_state_machine(sfn_client):
    resp = sfn_client.create_state_machine(
        name="del-sm",
        definition=SIMPLE_DEFINITION,
        roleArn="arn:aws:iam::123456789012:role/test",
    )
    sm_arn = resp["stateMachineArn"]
    sfn_client.delete_state_machine(stateMachineArn=sm_arn)

    with pytest.raises(ClientError):
        sfn_client.describe_state_machine(stateMachineArn=sm_arn)


def _state_machine(client, name):
    return client.create_state_machine(
        name=name,
        definition=SIMPLE_DEFINITION,
        roleArn="arn:aws:iam::123456789012:role/test",
    )["stateMachineArn"]


def _assert_declined(call, **params):
    with pytest.raises(ClientError) as err:
        call(**params)
    response = err.value.response
    assert response["Error"]["Code"] == "NotImplemented"
    assert "executor" in response["Error"]["Message"]
    assert response["ResponseMetadata"]["HTTPStatusCode"] == 501
    assert response["ResponseMetadata"]["RetryAttempts"] == 0


# Through the gateway, because its generic CRUD fallback retries a declined call.
def test_operations_that_need_an_executor_decline(sfn_client):
    sm_arn = _state_machine(sfn_client, "exec-sm")
    execution = sm_arn.replace(":stateMachine:", ":execution:") + ":e"
    activity = sfn_client.create_activity(name="exec-activity")["activityArn"]

    _assert_declined(sfn_client.start_execution, stateMachineArn=sm_arn)
    _assert_declined(sfn_client.start_sync_execution, stateMachineArn=sm_arn)
    _assert_declined(sfn_client.test_state, definition=json.dumps({"Type": "Succeed"}))
    _assert_declined(sfn_client.redrive_execution, executionArn=execution)
    _assert_declined(sfn_client.stop_execution, executionArn=execution)
    _assert_declined(sfn_client.get_execution_history, executionArn=execution)
    _assert_declined(sfn_client.describe_map_run, mapRunArn=execution)
    _assert_declined(sfn_client.update_map_run, mapRunArn=execution)
    _assert_declined(sfn_client.get_activity_task, activityArn=activity)
    _assert_declined(sfn_client.send_task_success, taskToken="t", output="{}")
    _assert_declined(sfn_client.send_task_failure, taskToken="t")
    _assert_declined(sfn_client.send_task_heartbeat, taskToken="t")
    assert sfn_client.list_executions(stateMachineArn=sm_arn)["executions"] == []


def test_invalid_definition_is_rejected(sfn_client):
    broken = json.dumps(
        {"StartAt": "A", "States": {"A": {"Type": "Pass", "Next": "Missing"}}}
    )
    with pytest.raises(sfn_client.exceptions.InvalidDefinition):
        sfn_client.create_state_machine(name="bad-sm", definition=broken, roleArn="r")

    sm_arn = _state_machine(sfn_client, "good-sm")
    with pytest.raises(sfn_client.exceptions.InvalidDefinition):
        sfn_client.update_state_machine(stateMachineArn=sm_arn, definition=broken)
    desc = sfn_client.describe_state_machine(stateMachineArn=sm_arn)
    assert desc["definition"] == SIMPLE_DEFINITION

    result = sfn_client.validate_state_machine_definition(definition=broken)
    assert result["result"] == "FAIL"
    assert result["diagnostics"][0]["severity"] == "ERROR"
    result = sfn_client.validate_state_machine_definition(definition=SIMPLE_DEFINITION)
    assert result["result"] == "OK"
