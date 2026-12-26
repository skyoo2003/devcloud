import pytest


def test_put_and_get_parameter(ssm_client):
    ssm_client.put_parameter(Name="/compat/param", Value="hello", Type="String")
    resp = ssm_client.get_parameter(Name="/compat/param")
    assert resp["Parameter"]["Value"] == "hello"


def test_put_parameter_overwrite(ssm_client):
    ssm_client.put_parameter(Name="/compat/ow", Value="v1", Type="String")
    ssm_client.put_parameter(
        Name="/compat/ow", Value="v2", Type="String", Overwrite=True
    )
    resp = ssm_client.get_parameter(Name="/compat/ow")
    assert resp["Parameter"]["Value"] == "v2"
    assert resp["Parameter"]["Version"] == 2


def test_get_parameters(ssm_client):
    ssm_client.put_parameter(Name="/compat/multi/a", Value="1", Type="String")
    ssm_client.put_parameter(Name="/compat/multi/b", Value="2", Type="String")
    resp = ssm_client.get_parameters(Names=["/compat/multi/a", "/compat/multi/b"])
    assert len(resp["Parameters"]) == 2


def test_get_parameters_by_path(ssm_client):
    ssm_client.put_parameter(Name="/compat/path/x", Value="x", Type="String")
    ssm_client.put_parameter(Name="/compat/path/y", Value="y", Type="String")
    resp = ssm_client.get_parameters_by_path(Path="/compat/path/")
    assert len(resp["Parameters"]) >= 2


def test_delete_parameter(ssm_client):
    ssm_client.put_parameter(Name="/compat/del", Value="gone", Type="String")
    ssm_client.delete_parameter(Name="/compat/del")
    try:
        ssm_client.get_parameter(Name="/compat/del")
        assert False, "should have raised"
    except ssm_client.exceptions.ParameterNotFound:
        pass


def test_get_nonexistent_parameter(ssm_client):
    with pytest.raises(ssm_client.exceptions.ParameterNotFound):
        ssm_client.get_parameter(Name="/no/such/param")


def test_describe_parameters(ssm_client):
    ssm_client.put_parameter(Name="/compat/desc/p1", Value="v", Type="String")
    resp = ssm_client.describe_parameters(
        ParameterFilters=[{"Key": "Name", "Values": ["/compat/desc/p1"]}]
    )
    assert len(resp["Parameters"]) >= 1
    assert resp["Parameters"][0]["Name"] == "/compat/desc/p1"


def test_put_parameter_secure_string(ssm_client):
    ssm_client.put_parameter(
        Name="/compat/secure", Value="secret123", Type="SecureString"
    )
    resp = ssm_client.get_parameter(Name="/compat/secure", WithDecryption=True)
    assert resp["Parameter"]["Value"] == "secret123"
    assert resp["Parameter"]["Type"] == "SecureString"


def test_secure_string_needs_decryption(ssm_client):
    ssm_client.put_parameter(
        Name="/compat/hidden/p", Value="secret123", Type="SecureString"
    )
    reads = [
        ssm_client.get_parameter(Name="/compat/hidden/p")["Parameter"],
        ssm_client.get_parameters(Names=["/compat/hidden/p"])["Parameters"][0],
        ssm_client.get_parameters_by_path(Path="/compat/hidden")["Parameters"][0],
        ssm_client.get_parameter_history(Name="/compat/hidden/p")["Parameters"][0],
    ]
    assert all(p["Value"] and "secret123" not in p["Value"] for p in reads)


def test_overwrite_keeps_type_and_description(ssm_client):
    name = "/compat/keep"
    ssm_client.put_parameter(
        Name=name, Value="v1", Type="SecureString", Description="d"
    )
    ssm_client.put_parameter(Name=name, Value="v2", Overwrite=True)
    param = ssm_client.describe_parameters(
        ParameterFilters=[{"Key": "Name", "Values": [name]}]
    )["Parameters"][0]
    assert (param["Type"], param["Description"]) == ("SecureString", "d")


def test_selectors(ssm_client):
    name = "/compat/selected"
    ssm_client.put_parameter(Name=name, Value="v1", Type="String")
    ssm_client.put_parameter(Name=name, Value="v2", Overwrite=True)
    ssm_client.label_parameter_version(Name=name, ParameterVersion=1, Labels=["old"])
    for selector in ":1", ":old":
        param = ssm_client.get_parameter(Name=name + selector)["Parameter"]
        assert (param["Name"], param["Value"]) == (name, "v1")
        assert param["Selector"] == selector
    with pytest.raises(ssm_client.exceptions.ParameterVersionNotFound):
        ssm_client.get_parameter(Name=name + ":9")


def test_path_and_delete_parameters(ssm_client):
    names = ["/compat-p/a/x", "/compat-p/a/b/y", "/compat-p/ab/z"]
    for name in names:
        ssm_client.put_parameter(Name=name, Value="old", Type="String")

    def under(path, recursive):
        resp = ssm_client.get_parameters_by_path(Path=path, Recursive=recursive)
        return [p["Name"] for p in resp["Parameters"]]

    assert under("/compat-p/a", False) == names[:1]
    assert sorted(under("/compat-p/a", True)) == sorted(names[:2])

    resp = ssm_client.delete_parameters(Names=[*names, "/compat-p/none"])
    assert sorted(resp["DeletedParameters"]) == sorted(names)
    assert resp["InvalidParameters"] == ["/compat-p/none"]
    assert under("/compat-p", True) == []
    ssm_client.put_parameter(Name=names[0], Value="new", Type="String")
    history = ssm_client.get_parameter_history(Name=names[0])["Parameters"]
    assert [p["Value"] for p in history] == ["new"]


def test_put_parameter_with_tags(ssm_client):
    ssm_client.put_parameter(
        Name="/compat/tagged",
        Value="tagged-val",
        Type="String",
        Tags=[{"Key": "env", "Value": "staging"}],
    )
    resp = ssm_client.list_tags_for_resource(
        ResourceType="Parameter",
        ResourceId="/compat/tagged",
    )
    tags = {t["Key"]: t["Value"] for t in resp["TagList"]}
    assert tags.get("env") == "staging"


def test_parameter_tags(ssm_client):
    ssm_client.put_parameter(
        Name="/tagged/param",
        Value="v1",
        Type="String",
    )
    ssm_client.add_tags_to_resource(
        ResourceType="Parameter",
        ResourceId="/tagged/param",
        Tags=[{"Key": "env", "Value": "test"}],
    )
    tags = ssm_client.list_tags_for_resource(
        ResourceType="Parameter",
        ResourceId="/tagged/param",
    )
    assert any(t["Key"] == "env" for t in tags["TagList"])
    ssm_client.remove_tags_from_resource(
        ResourceType="Parameter",
        ResourceId="/tagged/param",
        TagKeys=["env"],
    )


def test_get_parameter_history(ssm_client):
    ssm_client.put_parameter(Name="/hist/p", Value="v1", Type="String")
    ssm_client.put_parameter(Name="/hist/p", Value="v2", Type="String", Overwrite=True)
    ssm_client.put_parameter(Name="/hist/p", Value="v3", Type="String", Overwrite=True)
    resp = ssm_client.get_parameter_history(Name="/hist/p")
    assert len(resp["Parameters"]) >= 3


def test_label_parameter_version(ssm_client):
    ssm_client.put_parameter(Name="/lbl/p", Value="v1", Type="String")
    resp = ssm_client.label_parameter_version(
        Name="/lbl/p",
        Labels=["stable"],
    )
    assert "InvalidLabels" in resp or "ParameterVersion" in resp


def test_document_lifecycle(ssm_client):
    content = '{"schemaVersion":"2.2","description":"test","mainSteps":[]}'
    ssm_client.create_document(
        Name="MyDoc",
        Content=content,
        DocumentType="Command",
    )
    desc = ssm_client.describe_document(Name="MyDoc")
    assert desc["Document"]["Name"] == "MyDoc"
    got = ssm_client.get_document(Name="MyDoc")
    assert "Content" in got
    listing = ssm_client.list_documents()
    assert any(d["Name"] == "MyDoc" for d in listing["DocumentIdentifiers"])
    ssm_client.delete_document(Name="MyDoc")


def test_update_document(ssm_client):
    content1 = '{"schemaVersion":"2.2","mainSteps":[]}'
    content2 = '{"schemaVersion":"2.2","mainSteps":[{"action":"aws:runShellScript"}]}'
    ssm_client.create_document(Name="UpdDoc", Content=content1, DocumentType="Command")
    ssm_client.update_document(
        Name="UpdDoc",
        Content=content2,
        DocumentVersion="$LATEST",
    )


def test_session_stubs(ssm_client):
    resp = ssm_client.start_session(Target="i-1234567890abcdef0")
    assert "SessionId" in resp
    assert "TokenValue" in resp
    ssm_client.terminate_session(SessionId=resp["SessionId"])
