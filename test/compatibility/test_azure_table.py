import pytest
import requests
from conftest import DEVCLOUD_URL


@pytest.fixture
def table_endpoint(devcloud_server):
    return f"{DEVCLOUD_URL}/devstoreaccount1"


def test_azure_table_lifecycle_and_entities(table_endpoint):
    table_name = "DevCloudUsers"
    headers = {
        "x-ms-version": "2023-11-03",
        "Accept": "application/json;odata=nometadata",
        "Content-Type": "application/json",
        "Authorization": "SharedKey devstoreaccount1:Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==",
    }

    # 1. Create Table
    resp_create = requests.post(
        f"{table_endpoint}/Tables", headers=headers, json={"TableName": table_name}
    )
    assert resp_create.status_code in (201, 204)

    # 2. Duplicate Create returns 409
    resp_dup = requests.post(
        f"{table_endpoint}/Tables", headers=headers, json={"TableName": table_name}
    )
    assert resp_dup.status_code == 409

    # 3. Query Tables
    resp_tables = requests.get(f"{table_endpoint}/Tables", headers=headers)
    assert resp_tables.status_code == 200
    tables_list = [t["TableName"] for t in resp_tables.json().get("value", [])]
    assert table_name in tables_list

    # 4. Insert Entity
    entity = {
        "PartitionKey": "Developers",
        "RowKey": "dev-001",
        "Name": "Gopher",
        "Role": "Cloud Engineer",
        "Level": 5,
    }
    resp_insert = requests.post(
        f"{table_endpoint}/{table_name}", headers=headers, json=entity
    )
    assert resp_insert.status_code in (201, 204)

    # 5. Get Entity
    resp_get = requests.get(
        f"{table_endpoint}/{table_name}(PartitionKey='Developers',RowKey='dev-001')",
        headers=headers,
    )
    assert resp_get.status_code == 200
    retrieved = resp_get.json()
    assert retrieved["Name"] == "Gopher"
    assert retrieved["Role"] == "Cloud Engineer"

    # 6. Update Entity
    entity["Role"] = "Principal Engineer"
    resp_update = requests.put(
        f"{table_endpoint}/{table_name}(PartitionKey='Developers',RowKey='dev-001')",
        headers=headers,
        json=entity,
    )
    assert resp_update.status_code == 204

    # 7. Query Entities
    resp_query = requests.get(f"{table_endpoint}/{table_name}()", headers=headers)
    assert resp_query.status_code == 200
    entities = resp_query.json().get("value", [])
    assert len(entities) >= 1
    assert entities[0]["Role"] == "Principal Engineer"

    # 8. Delete Entity
    resp_del_ent = requests.delete(
        f"{table_endpoint}/{table_name}(PartitionKey='Developers',RowKey='dev-001')",
        headers=headers,
    )
    assert resp_del_ent.status_code == 204

    # 9. Get Deleted Entity returns 404
    resp_get_404 = requests.get(
        f"{table_endpoint}/{table_name}(PartitionKey='Developers',RowKey='dev-001')",
        headers=headers,
    )
    assert resp_get_404.status_code == 404

    # 10. Delete Table
    resp_del_tbl = requests.delete(
        f"{table_endpoint}/Tables('{table_name}')", headers=headers
    )
    assert resp_del_tbl.status_code == 204

    # 11. Delete Table again returns 404
    resp_del_tbl_404 = requests.delete(
        f"{table_endpoint}/Tables('{table_name}')", headers=headers
    )
    assert resp_del_tbl_404.status_code == 404


def test_azure_table_conditions_and_queries(table_endpoint):
    session = requests.Session()
    session.headers = {
        "x-ms-version": "2023-11-03",
        "Accept": "application/json;odata=nometadata",
    }
    created = session.post(f"{table_endpoint}/Tables", json={"TableName": "Conditions"})
    assert created.status_code == 201
    table = f"{table_endpoint}/Conditions"

    def entity(row):
        return f"{table}(PartitionKey='a b',RowKey='{row}')"

    # Without If-Match, PUT and PATCH create the entity.
    assert session.put(entity("1"), json={"n": 1}).status_code == 204
    assert session.patch(entity("2"), json={"n": 2}).status_code == 204
    stale = session.get(entity("1")).headers["ETag"]
    assert session.patch(entity("1"), json={"m": 1}).status_code == 204
    for call in (session.put, session.patch, session.delete):
        response = call(entity("1"), json={"n": 9}, headers={"If-Match": stale})
        assert response.status_code == 412
    assert session.get(entity("1")).json()["n"] == 1

    def rows(**options):
        response = session.get(
            f"{table}()", params={f"${k}": v for k, v in options.items()}
        )
        assert response.status_code == 200
        return [e["RowKey"] for e in response.json()["value"]], response.headers

    assert rows(filter="PartitionKey eq 'a b' and n gt 1")[0] == ["2"]
    first, headers = rows(top=1)
    assert first == ["1"]
    following = session.get(
        f"{table}()",
        params={
            "NextPartitionKey": headers["x-ms-continuation-NextPartitionKey"],
            "NextRowKey": headers["x-ms-continuation-NextRowKey"],
        },
    )
    assert [e["RowKey"] for e in following.json()["value"]] == ["2"]
    refused = session.get(f"{table}()", params={"$filter": "startswith(RowKey,'1')"})
    assert refused.status_code == 400
