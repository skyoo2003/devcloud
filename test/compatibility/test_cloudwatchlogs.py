import time

import pytest
from botocore.exceptions import ClientError


def test_create_log_group(logs_client):
    logs_client.create_log_group(logGroupName="/compat/group")
    resp = logs_client.describe_log_groups(logGroupNamePrefix="/compat/group")
    assert any(g["logGroupName"] == "/compat/group" for g in resp["logGroups"])


def test_create_and_describe_log_stream(logs_client):
    logs_client.create_log_group(logGroupName="/compat/stream-group")
    logs_client.create_log_stream(
        logGroupName="/compat/stream-group", logStreamName="my-stream"
    )
    resp = logs_client.describe_log_streams(logGroupName="/compat/stream-group")
    assert any(s["logStreamName"] == "my-stream" for s in resp["logStreams"])


def test_put_and_get_log_events(logs_client):
    logs_client.create_log_group(logGroupName="/compat/events-group")
    logs_client.create_log_stream(
        logGroupName="/compat/events-group", logStreamName="s1"
    )
    now_ms = int(time.time() * 1000)
    logs_client.put_log_events(
        logGroupName="/compat/events-group",
        logStreamName="s1",
        logEvents=[
            {"timestamp": now_ms, "message": "hello"},
            {"timestamp": now_ms + 1000, "message": "world"},
        ],
    )
    resp = logs_client.get_log_events(
        logGroupName="/compat/events-group", logStreamName="s1"
    )
    messages = [e["message"] for e in resp["events"]]
    assert "hello" in messages
    assert "world" in messages


def test_filter_log_events(logs_client):
    logs_client.create_log_group(logGroupName="/compat/filter-group")
    logs_client.create_log_stream(
        logGroupName="/compat/filter-group", logStreamName="s1"
    )
    now_ms = int(time.time() * 1000)
    logs_client.put_log_events(
        logGroupName="/compat/filter-group",
        logStreamName="s1",
        logEvents=[
            {"timestamp": now_ms, "message": "ERROR: crashed"},
            {"timestamp": now_ms + 1000, "message": "INFO: running"},
        ],
    )
    resp = logs_client.filter_log_events(
        logGroupName="/compat/filter-group", filterPattern="ERROR"
    )
    assert len(resp["events"]) == 1
    assert "ERROR" in resp["events"][0]["message"]


def test_delete_log_group(logs_client):
    logs_client.create_log_group(logGroupName="/compat/del-group")
    logs_client.delete_log_group(logGroupName="/compat/del-group")
    resp = logs_client.describe_log_groups(logGroupNamePrefix="/compat/del-group")
    assert not any(g["logGroupName"] == "/compat/del-group" for g in resp["logGroups"])


def test_put_to_nonexistent_group(logs_client):
    with pytest.raises(ClientError) as exc:
        logs_client.put_log_events(
            logGroupName="/no/such/group",
            logStreamName="stream",
            logEvents=[{"timestamp": 1000, "message": "test"}],
        )
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"


def test_describe_log_groups(logs_client):
    logs_client.create_log_group(logGroupName="/compat/desc-groups")
    resp = logs_client.describe_log_groups(logGroupNamePrefix="/compat/desc-groups")
    names = [g["logGroupName"] for g in resp["logGroups"]]
    assert "/compat/desc-groups" in names


def test_delete_log_stream(logs_client):
    logs_client.create_log_group(logGroupName="/compat/del-stream-grp")
    logs_client.create_log_stream(
        logGroupName="/compat/del-stream-grp", logStreamName="to-delete"
    )
    logs_client.delete_log_stream(
        logGroupName="/compat/del-stream-grp", logStreamName="to-delete"
    )
    resp = logs_client.describe_log_streams(logGroupName="/compat/del-stream-grp")
    names = [s["logStreamName"] for s in resp["logStreams"]]
    assert "to-delete" not in names


def test_retention_policy(logs_client):
    logs_client.create_log_group(logGroupName="retain-group")
    logs_client.put_retention_policy(logGroupName="retain-group", retentionInDays=7)
    groups = logs_client.describe_log_groups(logGroupNamePrefix="retain-group")
    assert groups["logGroups"][0].get("retentionInDays") == 7
    logs_client.delete_retention_policy(logGroupName="retain-group")


def test_metric_filter(logs_client):
    logs_client.create_log_group(logGroupName="mf-group")
    logs_client.put_metric_filter(
        logGroupName="mf-group",
        filterName="error-filter",
        filterPattern="ERROR",
        metricTransformations=[
            {
                "metricName": "ErrorCount",
                "metricNamespace": "MyApp",
                "metricValue": "1",
            }
        ],
    )
    resp = logs_client.describe_metric_filters(logGroupName="mf-group")
    assert any(f["filterName"] == "error-filter" for f in resp["metricFilters"])
    logs_client.delete_metric_filter(logGroupName="mf-group", filterName="error-filter")


def test_subscription_filter(logs_client):
    logs_client.create_log_group(logGroupName="sf-group")
    logs_client.put_subscription_filter(
        logGroupName="sf-group",
        filterName="to-lambda",
        filterPattern="",
        destinationArn="arn:aws:lambda:us-east-1:000000000000:function:processor",
    )
    resp = logs_client.describe_subscription_filters(logGroupName="sf-group")
    assert any(f["filterName"] == "to-lambda" for f in resp["subscriptionFilters"])
    logs_client.delete_subscription_filter(
        logGroupName="sf-group", filterName="to-lambda"
    )


def test_log_group_tags(logs_client):
    logs_client.create_log_group(logGroupName="tagged-group")
    arn = "arn:aws:logs:us-east-1:000000000000:log-group:tagged-group:*"
    logs_client.tag_resource(resourceArn=arn, tags={"env": "test"})
    resp = logs_client.list_tags_for_resource(resourceArn=arn)
    assert resp["tags"].get("env") == "test"
    logs_client.untag_resource(resourceArn=arn, tagKeys=["env"])


def _put(logs_client, group, streams):
    """Create a group whose streams hold (offset in ms, message) events."""
    start = int(time.time() * 1000) - 60_000
    logs_client.create_log_group(logGroupName=group)
    for stream, events in streams.items():
        logs_client.create_log_stream(logGroupName=group, logStreamName=stream)
        logs_client.put_log_events(
            logGroupName=group,
            logStreamName=stream,
            logEvents=[{"timestamp": start + t, "message": m} for t, m in events],
        )
    return start


def _messages(response):
    return [e["message"] for e in response["events"]]


def test_missing_and_existing_groups_and_streams(logs_client):
    missing = logs_client.exceptions.ResourceNotFoundException
    exists = logs_client.exceptions.ResourceAlreadyExistsException
    group, stream = {"logGroupName": "/errors"}, {"logStreamName": "s"}
    for call in (
        lambda: logs_client.create_log_stream(**group, **stream),
        lambda: logs_client.describe_log_streams(**group),
        lambda: logs_client.filter_log_events(**group),
        lambda: logs_client.put_metric_filter(
            **group,
            filterName="f",
            filterPattern="",
            metricTransformations=[
                {"metricName": "m", "metricNamespace": "n", "metricValue": "1"}
            ],
        ),
        lambda: logs_client.put_subscription_filter(
            **group,
            filterName="f",
            filterPattern="",
            destinationArn="arn:aws:lambda:us-east-1:000000000000:function:f",
        ),
    ):
        with pytest.raises(missing):
            call()
    logs_client.create_log_group(**group, tags={"k": "v"})
    with pytest.raises(exists):
        logs_client.create_log_group(**group, tags={"k": "other"})
    arn = "arn:aws:logs:us-east-1:000000000000:log-group:/errors"
    assert logs_client.list_tags_for_resource(resourceArn=arn)["tags"] == {"k": "v"}
    for call in (
        lambda: logs_client.put_log_events(
            **group, **stream, logEvents=[{"timestamp": 1, "message": "lost"}]
        ),
        lambda: logs_client.get_log_events(**group, **stream),
        lambda: logs_client.filter_log_events(**group, logStreamNames=["s"]),
    ):
        with pytest.raises(missing) as exc:
            call()
        assert "log stream" in exc.value.response["Error"]["Message"]
    logs_client.create_log_stream(**group, **stream)
    with pytest.raises(exists):
        logs_client.create_log_stream(**group, **stream)


def test_get_log_events_pages(logs_client):
    # Two events share a timestamp, so a page can end between them.
    times = [0, 1, 1, 2, 3]
    start = _put(
        logs_client, "/pages", {"s": [(t, f"{i}") for i, t in enumerate(times)]}
    )
    stream = {"logGroupName": "/pages", "logStreamName": "s", "limit": 2}

    def read(token_name, **params):
        pages, token = [], None
        while True:
            page = logs_client.get_log_events(
                **stream, **params, **({"nextToken": token} if token else {})
            )
            if page[token_name] == token:
                assert page["events"] == []
                return pages, page
            pages.append(_messages(page))
            token = page[token_name]

    pages, end = read("nextForwardToken", startFromHead=True)
    assert pages == [["0", "1"], ["2", "3"], ["4"]]
    pages, head = read("nextBackwardToken")  # the latest page comes first
    assert pages == [["3", "4"], ["1", "2"], ["0"]]

    # The last page of one direction is the first of the other.
    back = logs_client.get_log_events(**stream, nextToken=end["nextBackwardToken"])
    assert _messages(back) == ["3", "4"]
    forth = logs_client.get_log_events(
        **stream, startFromHead=True, nextToken=head["nextForwardToken"]
    )
    assert _messages(forth) == ["0", "1"]

    # A reader that waits at the end gets what arrives later.
    logs_client.put_log_events(
        logGroupName="/pages",
        logStreamName="s",
        logEvents=[{"timestamp": start + 9, "message": "new"}],
    )
    tail = logs_client.get_log_events(
        **stream, startFromHead=True, nextToken=end["nextForwardToken"]
    )
    assert _messages(tail) == ["new"]

    window = logs_client.get_log_events(
        **stream | {"limit": 10}, startTime=start + 1, endTime=start + 3
    )
    assert _messages(window) == ["1", "2", "3"]  # endTime is exclusive
    for bad in ({"nextToken": "not-a-token"}, {"limit": 10_001}):
        with pytest.raises(logs_client.exceptions.InvalidParameterException):
            logs_client.get_log_events(**stream | bad)


def test_filter_log_events_streams_and_pages(logs_client):
    start = _put(
        logs_client,
        "/filter/pages",
        {
            "app-1": [(0, "ERROR a"), (2, "INFO b"), (4, "ERROR c")],
            "app-2": [(1, "ERROR d"), (3, "ERROR e")],
            "APP-3": [(1, "ERROR f")],
        },
    )

    def read(**params):
        pages = logs_client.get_paginator("filter_log_events").paginate(
            logGroupName="/filter/pages", **params
        )
        return [
            (e["logStreamName"], e["message"][-1]) for p in pages for e in p["events"]
        ]

    everything = [
        ("app-1", "a"),
        ("app-2", "d"),
        ("APP-3", "f"),
        ("app-2", "e"),
        ("app-1", "c"),
    ]
    assert read(filterPattern="ERROR") == everything
    assert read(filterPattern="ERROR", limit=2) == everything
    assert read(filterPattern="ERROR", limit=2, startFromHead=False) == everything[::-1]
    apps = [e for e in everything if e[0] != "APP-3"]
    assert read(filterPattern="ERROR", logStreamNamePrefix="app-") == apps
    assert read(logStreamNames=["app-2"]) == [("app-2", "d"), ("app-2", "e")]
    # endTime is inclusive.
    assert read(startTime=start + 2, endTime=start + 3) == [
        ("app-1", "b"),
        ("app-2", "e"),
    ]
    with pytest.raises(logs_client.exceptions.InvalidParameterException):
        read(logStreamNames=["app-1"], logStreamNamePrefix="app-")


def test_filter_patterns(logs_client):
    lines = [
        "ERROR disk failure",
        "ERROR retry failed",
        "WARN disk slow",
        '{"level":"ERROR","status":404}',
    ]
    _put(logs_client, "/patterns", {"s": list(enumerate(lines))})
    for pattern, want in {
        "disk ERROR": [0],
        "?retry ?WARN": [1, 2],
        "disk -ERROR": [2],
        '"disk failure"': [0],
        '{ $.level = "ERROR" && $.status >= 400 }': [3],
        '{ $.level = "INFO" }': [],
        "[level = ERROR, ...]": [0, 1],
    }.items():
        found = logs_client.filter_log_events(
            logGroupName="/patterns", filterPattern=pattern
        )
        assert _messages(found) == [lines[i] for i in want], pattern
    for pattern in ("disk: failure", '{ $.level = "ERROR"'):
        with pytest.raises(logs_client.exceptions.InvalidParameterException):
            logs_client.filter_log_events(
                logGroupName="/patterns", filterPattern=pattern
            )
        with pytest.raises(logs_client.exceptions.InvalidParameterException):
            logs_client.put_metric_filter(
                logGroupName="/patterns",
                filterName="f",
                filterPattern=pattern,
                metricTransformations=[
                    {"metricName": "m", "metricNamespace": "n", "metricValue": "1"}
                ],
            )


def test_metric_filter_counts_each_match(logs_client, cloudwatch_client):
    logs_client.create_log_group(logGroupName="/metric")
    logs_client.create_log_stream(logGroupName="/metric", logStreamName="s")
    logs_client.put_metric_filter(
        logGroupName="/metric",
        filterName="f",
        filterPattern="?ERROR ?WARN",
        metricTransformations=[
            {"metricName": "Bad", "metricNamespace": "Logs", "metricValue": "1"}
        ],
    )
    now = int(time.time() * 1000)
    logs_client.put_log_events(
        logGroupName="/metric",
        logStreamName="s",
        logEvents=[
            {"timestamp": now, "message": m} for m in ("ERROR a", "INFO b", "WARN c")
        ],
    )
    deadline = time.monotonic() + 5
    total = 0
    while total < 2 and time.monotonic() < deadline:
        time.sleep(0.05)
        points = cloudwatch_client.get_metric_statistics(
            Namespace="Logs",
            MetricName="Bad",
            StartTime=now / 1000 - 600,
            EndTime=now / 1000 + 600,
            Period=3600,
            Statistics=["Sum"],
        )["Datapoints"]
        total = sum(p["Sum"] for p in points)
    assert total == 2
