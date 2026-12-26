import io
import uuid

import pytest
import requests
from conftest import DEVCLOUD_URL
from google.api_core import exceptions
from google.auth.credentials import AnonymousCredentials
from google.cloud import storage


@pytest.fixture
def gcs_base_url(devcloud_server):
    return DEVCLOUD_URL


def test_gcs_bucket_lifecycle(gcs_base_url):
    project = "test-proj"
    bucket_name = "test-lifecycle-bucket"
    headers = {
        "Authorization": "Bearer ya29.devcloud-pilot-token",
        "Content-Type": "application/json",
    }

    # 1. Create bucket
    resp = requests.post(
        f"{gcs_base_url}/storage/v1/b?project={project}",
        headers=headers,
        json={"name": bucket_name, "location": "US", "storageClass": "STANDARD"},
    )
    assert resp.status_code == 200
    data = resp.json()
    assert data["name"] == bucket_name
    assert data["kind"] == "storage#bucket"

    # 2. Duplicate create raises 409
    resp_dup = requests.post(
        f"{gcs_base_url}/storage/v1/b?project={project}",
        headers=headers,
        json={"name": bucket_name},
    )
    assert resp_dup.status_code == 409

    # 3. Get bucket
    resp_get = requests.get(
        f"{gcs_base_url}/storage/v1/b/{bucket_name}?project={project}",
        headers=headers,
    )
    assert resp_get.status_code == 200
    assert resp_get.json()["name"] == bucket_name

    # 4. List buckets
    resp_list = requests.get(
        f"{gcs_base_url}/storage/v1/b?project={project}",
        headers=headers,
    )
    assert resp_list.status_code == 200
    bucket_names = [b["name"] for b in resp_list.json().get("items", [])]
    assert bucket_name in bucket_names

    # 5. Delete bucket
    resp_del = requests.delete(
        f"{gcs_base_url}/storage/v1/b/{bucket_name}?project={project}",
        headers=headers,
    )
    assert resp_del.status_code == 204

    # 6. Accessing deleted bucket returns 404
    resp_deleted = requests.get(
        f"{gcs_base_url}/storage/v1/b/{bucket_name}?project={project}",
        headers=headers,
    )
    assert resp_deleted.status_code == 404


def test_gcs_object_crud_lifecycle(gcs_base_url):
    project = "test-proj"
    bucket_name = "test-object-crud-bucket"
    headers = {"Authorization": "Bearer ya29.devcloud-pilot-token"}

    # Setup bucket
    requests.post(
        f"{gcs_base_url}/storage/v1/b?project={project}",
        headers=headers,
        json={"name": bucket_name},
    )

    try:
        object_name = "docs/welcome.txt"
        payload = b"Hello Google Cloud Storage from local DevCloud runtime!"

        # 1. Upload object via media upload
        resp_upload = requests.post(
            f"{gcs_base_url}/upload/storage/v1/b/{bucket_name}/o?uploadType=media&name={object_name}&project={project}",
            headers={
                "Authorization": "Bearer ya29.devcloud-pilot-token",
                "Content-Type": "text/plain",
            },
            data=payload,
        )
        assert resp_upload.status_code == 200
        obj_data = resp_upload.json()
        assert obj_data["name"] == object_name
        assert obj_data["bucket"] == bucket_name
        assert obj_data["md5Hash"] != ""
        assert obj_data["crc32c"] != ""

        # 2. Get object metadata
        resp_meta = requests.get(
            f"{gcs_base_url}/storage/v1/b/{bucket_name}/o/{object_name}?project={project}",
            headers=headers,
        )
        assert resp_meta.status_code == 200
        assert resp_meta.json()["contentType"] == "text/plain"

        # 3. Download object payload (alt=media)
        resp_down = requests.get(
            f"{gcs_base_url}/storage/v1/b/{bucket_name}/o/{object_name}?alt=media&project={project}",
            headers=headers,
        )
        assert resp_down.status_code == 200
        assert resp_down.content == payload
        assert "x-goog-hash" in resp_down.headers

        # 4. List objects
        resp_list = requests.get(
            f"{gcs_base_url}/storage/v1/b/{bucket_name}/o?prefix=docs/&project={project}",
            headers=headers,
        )
        assert resp_list.status_code == 200
        items = resp_list.json().get("items", [])
        assert any(item["name"] == object_name for item in items)

        # 5. Delete object
        resp_del = requests.delete(
            f"{gcs_base_url}/storage/v1/b/{bucket_name}/o/{object_name}?project={project}",
            headers=headers,
        )
        assert resp_del.status_code == 204

        # 6. Download deleted object returns 404
        resp_down_del = requests.get(
            f"{gcs_base_url}/storage/v1/b/{bucket_name}/o/{object_name}?alt=media&project={project}",
            headers=headers,
        )
        assert resp_down_del.status_code == 404

    finally:
        # Cleanup bucket
        requests.delete(
            f"{gcs_base_url}/storage/v1/b/{bucket_name}?project={project}",
            headers=headers,
        )


def test_gcs_client_library(devcloud_server):
    client = storage.Client(
        project="sdk-proj",
        credentials=AnonymousCredentials(),
        client_options={"api_endpoint": DEVCLOUD_URL},
    )
    bucket = client.create_bucket("sdk-" + uuid.uuid4().hex[:12])
    assert list(client.list_blobs(bucket)) == []
    names = ["Key", "a b", "dir/", "dir/a", "key", "p", "p/q", "x//y", "x/y"]
    for name in names:
        bucket.blob(name).upload_from_string("bytes of " + name)
    assert [b.name for b in client.list_blobs(bucket)] == names
    for name in names:
        blob = bucket.blob(name)
        assert blob.download_as_text() == "bytes of " + name
        blob.delete()
    bucket.delete()
    assert client.lookup_bucket(bucket.name) is None


def test_gcs_client_library_preconditions_and_listing(devcloud_server):
    client = storage.Client(
        project="sdk-proj",
        credentials=AnonymousCredentials(),
        client_options={"api_endpoint": DEVCLOUD_URL},
    )
    bucket = client.create_bucket("sdk-" + uuid.uuid4().hex[:12])
    blob = bucket.blob("dir/k")
    blob.upload_from_string("0123456789", if_generation_match=0)
    first = blob.generation
    assert first and blob.metageneration == 1
    with pytest.raises(exceptions.PreconditionFailed):
        bucket.blob("dir/k").upload_from_string("lost", if_generation_match=0)
    with pytest.raises(exceptions.ClientError) as refused:
        bucket.blob("dir/k").upload_from_file(io.BytesIO(b"lost"))  # resumable
    assert refused.value.code == 400
    assert bucket.blob("dir/k").download_as_bytes() == b"0123456789"
    assert bucket.blob("dir/k").download_as_bytes(start=2, end=4) == b"234"
    with blob.open("rb", chunk_size=4) as stream:
        assert stream.read() == b"0123456789"

    blob.upload_from_string("second", if_generation_match=first)
    with pytest.raises(exceptions.PreconditionFailed):
        blob.delete(if_generation_match=first)
    with pytest.raises(exceptions.PreconditionFailed):
        bucket.blob("dir/k").download_as_bytes(if_generation_match=first)
    assert bucket.get_blob("dir/k", generation=first) is None

    for name in ("a", "b", "dir/l", "z"):
        bucket.blob(name).upload_from_string(name)
    listing = client.list_blobs(bucket, delimiter="/", page_size=2)
    assert [b.name for b in listing] == ["a", "b", "z"]
    assert listing.prefixes == {"dir/"}
    assert listing.page_number == 2
    assert [b.name for b in client.list_blobs(bucket, max_results=2)] == ["a", "b"]
    bucket.delete(force=True)
