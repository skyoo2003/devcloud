import hashlib
import os
import urllib.request

import pytest
from botocore.exceptions import ClientError


def test_put_and_get_object(s3_client):
    s3_client.create_bucket(Bucket="test-obj-bucket")
    s3_client.put_object(
        Bucket="test-obj-bucket",
        Key="hello.txt",
        Body=b"hello world",
        ContentType="text/plain",
    )
    response = s3_client.get_object(Bucket="test-obj-bucket", Key="hello.txt")
    body = response["Body"].read()
    assert body == b"hello world"
    assert response["ContentType"] == "text/plain"


def test_delete_object(s3_client):
    s3_client.create_bucket(Bucket="test-del-obj-bucket")
    s3_client.put_object(Bucket="test-del-obj-bucket", Key="file.txt", Body=b"data")
    s3_client.delete_object(Bucket="test-del-obj-bucket", Key="file.txt")
    try:
        s3_client.get_object(Bucket="test-del-obj-bucket", Key="file.txt")
        assert False, "Expected NoSuchKey error"
    except s3_client.exceptions.ClientError as e:
        assert e.response["Error"]["Code"] == "NoSuchKey"


def test_head_object(s3_client):
    s3_client.create_bucket(Bucket="test-head-obj-bucket")
    s3_client.put_object(Bucket="test-head-obj-bucket", Key="file.txt", Body=b"12345")
    response = s3_client.head_object(Bucket="test-head-obj-bucket", Key="file.txt")
    assert response["ContentLength"] == 5


def test_nested_key(s3_client):
    s3_client.create_bucket(Bucket="test-nested-bucket")
    s3_client.put_object(
        Bucket="test-nested-bucket", Key="a/b/c/deep.txt", Body=b"deep"
    )
    response = s3_client.get_object(Bucket="test-nested-bucket", Key="a/b/c/deep.txt")
    assert response["Body"].read() == b"deep"


def test_get_object_nonexistent_bucket(s3_client):
    with pytest.raises(ClientError) as exc:
        s3_client.get_object(Bucket="no-such-bucket-xyz", Key="k")
    assert exc.value.response["Error"]["Code"] in ("NoSuchBucket", "NoSuchKey")


def test_copy_object(s3_client):
    s3_client.create_bucket(Bucket="copy-src-bucket")
    s3_client.put_object(Bucket="copy-src-bucket", Key="src.txt", Body=b"original")
    s3_client.copy_object(
        Bucket="copy-src-bucket",
        Key="dst.txt",
        CopySource={"Bucket": "copy-src-bucket", "Key": "src.txt"},
    )
    resp = s3_client.get_object(Bucket="copy-src-bucket", Key="dst.txt")
    assert resp["Body"].read() == b"original"


def test_list_objects_v2_prefix(s3_client):
    s3_client.create_bucket(Bucket="listv2-bucket")
    s3_client.put_object(Bucket="listv2-bucket", Key="photos/a.jpg", Body=b"a")
    s3_client.put_object(Bucket="listv2-bucket", Key="photos/b.jpg", Body=b"b")
    s3_client.put_object(Bucket="listv2-bucket", Key="docs/c.txt", Body=b"c")
    resp = s3_client.list_objects_v2(Bucket="listv2-bucket", Prefix="photos/")
    keys = [o["Key"] for o in resp.get("Contents", [])]
    assert "photos/a.jpg" in keys
    assert "photos/b.jpg" in keys
    assert "docs/c.txt" not in keys


def test_list_objects_v2_delimiter(s3_client):
    s3_client.create_bucket(Bucket="listv2-delim-bucket")
    s3_client.put_object(Bucket="listv2-delim-bucket", Key="a/1.txt", Body=b"1")
    s3_client.put_object(Bucket="listv2-delim-bucket", Key="b/2.txt", Body=b"2")
    resp = s3_client.list_objects_v2(Bucket="listv2-delim-bucket", Delimiter="/")
    prefixes = [p["Prefix"] for p in resp.get("CommonPrefixes", [])]
    assert "a/" in prefixes
    assert "b/" in prefixes


def test_transfer_manager_round_trip(s3_client, tmp_path):
    # Above 8 MiB boto3 uploads in parts and downloads in concurrent ranges.
    data = os.urandom(20 * 1024 * 1024)
    source, target = tmp_path / "source", tmp_path / "target"
    source.write_bytes(data)
    s3_client.create_bucket(Bucket="transfer-bucket")
    s3_client.upload_file(str(source), "transfer-bucket", "big.bin")
    s3_client.download_file("transfer-bucket", "big.bin", str(target))
    assert target.stat().st_size == len(data)
    assert hashlib.md5(target.read_bytes()).digest() == hashlib.md5(data).digest()


def test_range_and_conditional_requests(s3_client):
    bucket, key = "conditional-bucket", "k"
    s3_client.create_bucket(Bucket=bucket)
    etag = s3_client.put_object(Bucket=bucket, Key=key, Body=b"0123456789")["ETag"]

    part = s3_client.get_object(Bucket=bucket, Key=key, Range="bytes=2-5")
    assert part["ResponseMetadata"]["HTTPStatusCode"] == 206
    assert (part["ContentRange"], part["Body"].read()) == ("bytes 2-5/10", b"2345")
    modified = s3_client.head_object(Bucket=bucket, Key=key)["LastModified"]

    def code(operation, **kwargs):
        with pytest.raises(ClientError) as exc:
            getattr(s3_client, operation)(Bucket=bucket, **kwargs)
        return exc.value.response["Error"]["Code"]

    assert code("get_object", Key=key, Range="bytes=50-") == "InvalidRange"
    assert code("head_object", Key=key, Range="bytes=50-") == "416"
    assert code("get_object", Key=key, IfMatch='"x"') == "PreconditionFailed"
    assert code("get_object", Key=key, IfNoneMatch=etag) == "304"
    assert code("head_object", Key=key, IfModifiedSince=modified) == "304"
    assert code("put_object", Key=key, IfNoneMatch="*") == "PreconditionFailed"
    assert code("put_object", Key=key, IfMatch='"x"') == "PreconditionFailed"
    assert code("put_object", Key="absent", IfMatch=etag) == "NoSuchKey"
    assert code("put_object", Key=key, IfNoneMatch=etag) == "InvalidArgument"
    assert s3_client.get_object(Bucket=bucket, Key=key)["Body"].read() == b"0123456789"
    s3_client.put_object(Bucket=bucket, Key=key, Body=b"new", IfMatch=etag)


HEADERS = {
    "CacheControl": "max-age=60",
    "ContentDisposition": 'attachment; filename="a.txt"',
    "ContentEncoding": "gzip",
    "ContentLanguage": "ko",
    "ContentType": "text/plain",
    "Metadata": {"owner-name": "kim", "empty": ""},
}


def kept(response):
    return {name: response.get(name) for name in HEADERS}


def test_object_headers_are_returned(s3_client, tmp_path):
    bucket = "headers-bucket"
    s3_client.create_bucket(Bucket=bucket)
    s3_client.put_object(Bucket=bucket, Key="put", Body=b"x", **HEADERS)
    assert kept(s3_client.head_object(Bucket=bucket, Key="put")) == HEADERS
    assert kept(s3_client.get_object(Bucket=bucket, Key="put")) == HEADERS

    # Above 8 MiB boto3 uploads in parts.
    source = tmp_path / "source"
    source.write_bytes(os.urandom(9 * 1024 * 1024))
    s3_client.upload_file(str(source), bucket, "parts", ExtraArgs=HEADERS)
    assert kept(s3_client.head_object(Bucket=bucket, Key="parts")) == HEADERS

    s3_client.put_object(Bucket=bucket, Key="put", Body=b"y")
    assert s3_client.head_object(Bucket=bucket, Key="put")["Metadata"] == {}


def test_copy_object_metadata_directive(s3_client):
    bucket = "copy-headers-bucket"
    s3_client.create_bucket(Bucket=bucket)
    s3_client.put_object(
        Bucket=bucket, Key="a", Body=b"x", WebsiteRedirectLocation="/b", **HEADERS
    )
    source = {"Bucket": bucket, "Key": "a"}
    s3_client.copy_object(
        Bucket=bucket, Key="copy", CopySource=source, Metadata={"ignored": "1"}
    )
    copy = s3_client.head_object(Bucket=bucket, Key="copy")
    assert kept(copy) == HEADERS
    assert "WebsiteRedirectLocation" not in copy

    s3_client.copy_object(
        Bucket=bucket,
        Key="a",
        CopySource=source,
        MetadataDirective="REPLACE",
        ContentType="text/csv",
        Metadata={"new": "1"},
    )
    replaced = s3_client.head_object(Bucket=bucket, Key="a")
    assert replaced["Metadata"] == {"new": "1"}
    assert replaced["ContentType"] == "text/csv"
    assert "CacheControl" not in replaced


def test_presigned_url_names_the_download(s3_client):
    bucket = "override-bucket"
    s3_client.create_bucket(Bucket=bucket)
    s3_client.put_object(Bucket=bucket, Key="k", Body=b"x", CacheControl="no-store")
    assert s3_client.head_object(Bucket=bucket, Key="k")["ContentType"] == (
        "binary/octet-stream"
    )
    url = s3_client.generate_presigned_url(
        "get_object",
        Params={
            "Bucket": bucket,
            "Key": "k",
            "ResponseContentDisposition": 'attachment; filename="a.pdf"',
            "ResponseContentType": "application/pdf",
        },
    )
    with urllib.request.urlopen(url) as response:
        assert response.headers["Content-Disposition"] == 'attachment; filename="a.pdf"'
        assert response.headers["Content-Type"] == "application/pdf"
        assert response.headers["Cache-Control"] == "no-store"


def test_user_metadata_is_limited_to_2_kb(s3_client):
    bucket = "metadata-limit-bucket"
    s3_client.create_bucket(Bucket=bucket)
    s3_client.put_object(Bucket=bucket, Key="k", Body=b"x", Metadata={"a": "x" * 2047})
    too_large = {"Bucket": bucket, "Key": "large", "Metadata": {"a": "x" * 2048}}
    for operation, extra in (
        ("put_object", {"Body": b"x"}),
        ("create_multipart_upload", {}),
        (
            "copy_object",
            {"CopySource": f"{bucket}/k", "MetadataDirective": "REPLACE"},
        ),
    ):
        with pytest.raises(ClientError) as exc:
            getattr(s3_client, operation)(**too_large, **extra)
        assert exc.value.response["Error"]["Code"] == "MetadataTooLarge"
    assert s3_client.list_objects_v2(Bucket=bucket)["KeyCount"] == 1


def test_unsupported_object_subresources_keep_the_object(s3_client):
    bucket, key = "subresource-bucket", "k"
    s3_client.create_bucket(Bucket=bucket)
    s3_client.put_object(Bucket=bucket, Key=key, Body=b"data")
    retention = {"Mode": "GOVERNANCE", "RetainUntilDate": "2030-01-01"}
    encryption = {"SSEKMS": {"KMSKeyArn": "arn:aws:kms:us-east-1:000000000000:key/x"}}
    for operation, kwargs, code in (
        ("put_object_acl", {"ACL": "private"}, "InvalidRequest"),
        ("put_object_legal_hold", {"LegalHold": {"Status": "ON"}}, "InvalidRequest"),
        ("put_object_retention", {"Retention": retention}, "InvalidRequest"),
        (
            "update_object_encryption",
            {"ObjectEncryption": encryption},
            "InvalidRequest",
        ),
        ("get_object_acl", {}, "InvalidRequest"),
        ("get_object_attributes", {"ObjectAttributes": ["ETag"]}, "InvalidRequest"),
        ("get_object_legal_hold", {}, "InvalidRequest"),
        ("get_object_retention", {}, "InvalidRequest"),
        ("get_object_torrent", {}, "InvalidRequest"),
        ("get_object", {"VersionId": "v1"}, "InvalidArgument"),
        ("delete_object", {"VersionId": "v1"}, "InvalidArgument"),
    ):
        with pytest.raises(ClientError) as exc:
            getattr(s3_client, operation)(Bucket=bucket, Key=key, **kwargs)
        assert exc.value.response["Error"]["Code"] == code, operation
        assert s3_client.get_object(Bucket=bucket, Key=key)["Body"].read() == b"data"

    deleted = s3_client.delete_objects(
        Bucket=bucket, Delete={"Objects": [{"Key": key, "VersionId": "v1"}]}
    )
    assert deleted["Errors"][0]["Code"] == "InvalidArgument"
    assert "Deleted" not in deleted
    s3_client.head_object(Bucket=bucket, Key=key)


def test_presigned_listing_lists_the_bucket(s3_client):
    bucket = "presigned-list-bucket"
    s3_client.create_bucket(Bucket=bucket)
    s3_client.put_object(Bucket=bucket, Key="k", Body=b"x")
    url = s3_client.generate_presigned_url("list_objects_v2", Params={"Bucket": bucket})
    with urllib.request.urlopen(url) as response:
        assert b"<Key>k</Key>" in response.read()


def test_copy_object_with_special_characters_in_the_key(s3_client):
    bucket, key = "copy-encoded-bucket", "dir/a b+é?%.txt"
    s3_client.create_bucket(Bucket=bucket)
    s3_client.put_object(Bucket=bucket, Key=key, Body=b"x", Tagging="team=a%26b&n=1")
    for source in ({"Bucket": bucket, "Key": key}, f"{bucket}/{key}"):
        s3_client.copy_object(Bucket=bucket, Key="copy", CopySource=source)
        assert s3_client.get_object(Bucket=bucket, Key="copy")["Body"].read() == b"x"
        s3_client.delete_object(Bucket=bucket, Key="copy")
    s3_client.copy_object(Bucket=bucket, Key="copy", CopySource=source)
    for name in (key, "copy"):
        tags = s3_client.get_object_tagging(Bucket=bucket, Key=name)["TagSet"]
        assert tags == [{"Key": "n", "Value": "1"}, {"Key": "team", "Value": "a&b"}]


def test_list_objects_pages(s3_client):
    bucket = "list-pages-bucket"
    s3_client.create_bucket(Bucket=bucket)
    for key in ("a/1", "a/2", "b", "c/1", "d"):
        s3_client.put_object(Bucket=bucket, Key=key, Body=b"x")
    first = s3_client.list_objects(Bucket=bucket, MaxKeys=2)
    assert [o["Key"] for o in first["Contents"]] == ["a/1", "a/2"]
    assert first["IsTruncated"] and "NextMarker" not in first

    for operation in ("list_objects", "list_objects_v2"):
        paginator = s3_client.get_paginator(operation)
        for delimiter in ("", "/"):
            pages = list(
                paginator.paginate(
                    Bucket=bucket,
                    Delimiter=delimiter,
                    PaginationConfig={"PageSize": 1},
                )
            )
            names = [o["Key"] for page in pages for o in page.get("Contents", [])]
            names += [
                p["Prefix"] for page in pages for p in page.get("CommonPrefixes", [])
            ]
            expected = ["b", "d", "a/", "c/"]
            if not delimiter:
                expected = ["a/1", "a/2", "b", "c/1", "d"]
            assert names == expected, (operation, delimiter)


def test_missing_objects_and_buckets(s3_client):
    bucket = "missing-objects-bucket"
    s3_client.create_bucket(Bucket=bucket)
    response = s3_client.delete_object(Bucket=bucket, Key="absent")
    assert response["ResponseMetadata"]["HTTPStatusCode"] == 204
    for operation, kwargs in (
        ("list_objects", {}),
        ("list_objects_v2", {}),
        ("list_multipart_uploads", {}),
        ("get_object", {"Key": "k"}),
        ("delete_object", {"Key": "k"}),
        ("delete_objects", {"Delete": {"Objects": [{"Key": "k"}]}}),
    ):
        with pytest.raises(ClientError) as exc:
            getattr(s3_client, operation)(Bucket="absent-bucket-xyz", **kwargs)
        assert exc.value.response["Error"]["Code"] == "NoSuchBucket", operation


def test_integrity_checks_refuse_wrong_data(s3_client):
    bucket, key = "integrity-bucket", "k"
    s3_client.create_bucket(Bucket=bucket)
    s3_client.put_object(Bucket=bucket, Key=key, Body=b"kept")
    with pytest.raises(ClientError) as exc:
        s3_client.put_object(
            Bucket=bucket, Key=key, Body=b"x", ContentMD5="XUFAKrxLKna5cZ2REBfFkg=="
        )
    assert exc.value.response["Error"]["Code"] == "BadDigest"

    upload = {"Bucket": bucket, "Key": key}
    upload["UploadId"] = s3_client.create_multipart_upload(**upload)["UploadId"]
    parts = [
        {
            "PartNumber": number,
            "ETag": s3_client.upload_part(**upload, PartNumber=number, Body=body)[
                "ETag"
            ],
        }
        for number, body in ((1, b"one"), (2, b"two"))
    ]
    wrong = [{"PartNumber": 1, "ETag": parts[1]["ETag"]}]
    for bad, code in ((wrong, "InvalidPart"), (parts[::-1], "InvalidPartOrder")):
        with pytest.raises(ClientError) as exc:
            s3_client.complete_multipart_upload(
                **upload, MultipartUpload={"Parts": bad}
            )
        assert exc.value.response["Error"]["Code"] == code
    assert s3_client.get_object(Bucket=bucket, Key=key)["Body"].read() == b"kept"
    s3_client.complete_multipart_upload(**upload, MultipartUpload={"Parts": parts})
    assert s3_client.get_object(Bucket=bucket, Key=key)["Body"].read() == b"onetwo"
