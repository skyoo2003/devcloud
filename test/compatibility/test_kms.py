import hashlib

import pytest
from botocore.exceptions import ClientError
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec, padding, utils


def _new_key(kms_client, **kwargs):
    return kms_client.create_key(**kwargs)["KeyMetadata"]["KeyId"]


def _error_code(call, **kwargs):
    with pytest.raises(ClientError) as err:
        call(**kwargs)
    return err.value.response["Error"]["Code"]


def test_create_key(kms_client):
    resp = kms_client.create_key(Description="compat-key")
    assert resp["KeyMetadata"]["KeyState"] == "Enabled"
    assert "KeyId" in resp["KeyMetadata"]


def test_describe_key(kms_client):
    key_id = kms_client.create_key()["KeyMetadata"]["KeyId"]
    resp = kms_client.describe_key(KeyId=key_id)
    assert resp["KeyMetadata"]["KeyId"] == key_id


def test_encrypt_decrypt(kms_client):
    key_id = kms_client.create_key()["KeyMetadata"]["KeyId"]
    plaintext = b"hello kms"
    enc = kms_client.encrypt(KeyId=key_id, Plaintext=plaintext)
    assert "CiphertextBlob" in enc
    dec = kms_client.decrypt(KeyId=key_id, CiphertextBlob=enc["CiphertextBlob"])
    assert dec["Plaintext"] == plaintext


def test_generate_data_key(kms_client):
    key_id = kms_client.create_key()["KeyMetadata"]["KeyId"]
    resp = kms_client.generate_data_key(KeyId=key_id, KeySpec="AES_256")
    assert "Plaintext" in resp
    assert "CiphertextBlob" in resp
    assert len(resp["Plaintext"]) == 32


def test_list_keys(kms_client):
    kms_client.create_key(Description="list-key")
    resp = kms_client.list_keys()
    assert len(resp["Keys"]) >= 1


def test_encrypt_invalid_key(kms_client):
    with pytest.raises(ClientError) as exc:
        kms_client.encrypt(KeyId="invalid-key-id", Plaintext=b"data")
    assert exc.value.response["Error"]["Code"] == "NotFoundException"


def test_create_and_list_alias(kms_client):
    key_id = kms_client.create_key()["KeyMetadata"]["KeyId"]
    kms_client.create_alias(AliasName="alias/test-alias", TargetKeyId=key_id)
    resp = kms_client.list_aliases()
    alias_names = [a["AliasName"] for a in resp["Aliases"]]
    assert "alias/test-alias" in alias_names


def test_disable_and_enable_key(kms_client):
    key_id = kms_client.create_key()["KeyMetadata"]["KeyId"]
    kms_client.disable_key(KeyId=key_id)
    resp = kms_client.describe_key(KeyId=key_id)
    assert resp["KeyMetadata"]["KeyState"] == "Disabled"
    kms_client.enable_key(KeyId=key_id)
    resp = kms_client.describe_key(KeyId=key_id)
    assert resp["KeyMetadata"]["KeyState"] == "Enabled"


def test_grant_lifecycle(kms_client):
    key = kms_client.create_key(Description="grant test")
    kid = key["KeyMetadata"]["KeyId"]
    grant = kms_client.create_grant(
        KeyId=kid,
        GranteePrincipal="arn:aws:iam::000000000000:user/alice",
        Operations=["Encrypt", "Decrypt"],
        Name="my-grant",
    )
    assert "GrantId" in grant
    assert "GrantToken" in grant
    listing = kms_client.list_grants(KeyId=kid)
    assert any(g["GrantId"] == grant["GrantId"] for g in listing["Grants"])
    kms_client.revoke_grant(KeyId=kid, GrantId=grant["GrantId"])


def test_retire_grant(kms_client):
    key = kms_client.create_key(Description="retire test")
    kid = key["KeyMetadata"]["KeyId"]
    grant = kms_client.create_grant(
        KeyId=kid,
        GranteePrincipal="arn:aws:iam::000000000000:user/bob",
        RetiringPrincipal="arn:aws:iam::000000000000:user/admin",
        Operations=["Encrypt"],
    )
    kms_client.retire_grant(GrantToken=grant["GrantToken"])


def test_key_policy(kms_client):
    key = kms_client.create_key(Description="policy test")
    kid = key["KeyMetadata"]["KeyId"]
    policy = '{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"*"},"Action":"kms:*","Resource":"*"}]}'
    kms_client.put_key_policy(KeyId=kid, PolicyName="default", Policy=policy)
    resp = kms_client.get_key_policy(KeyId=kid, PolicyName="default")
    assert "Statement" in resp["Policy"]
    names = kms_client.list_key_policies(KeyId=kid)
    assert "default" in names["PolicyNames"]


def test_generate_data_key_variants(kms_client):
    key = kms_client.create_key(Description="dk test")
    kid = key["KeyMetadata"]["KeyId"]
    resp = kms_client.generate_data_key_without_plaintext(KeyId=kid, KeySpec="AES_256")
    assert "CiphertextBlob" in resp


def test_reencrypt(kms_client):
    k1 = kms_client.create_key(Description="src")
    k2 = kms_client.create_key(Description="dst")
    enc = kms_client.encrypt(KeyId=k1["KeyMetadata"]["KeyId"], Plaintext=b"hello")
    resp = kms_client.re_encrypt(
        CiphertextBlob=enc["CiphertextBlob"],
        DestinationKeyId=k2["KeyMetadata"]["KeyId"],
    )
    assert "CiphertextBlob" in resp


def test_sign_verify(kms_client):
    key = kms_client.create_key(
        Description="sign test", KeySpec="RSA_2048", KeyUsage="SIGN_VERIFY"
    )
    kid = key["KeyMetadata"]["KeyId"]
    msg = b"hello world"
    sig = kms_client.sign(
        KeyId=kid,
        Message=msg,
        MessageType="RAW",
        SigningAlgorithm="RSASSA_PKCS1_V1_5_SHA_256",
    )
    assert "Signature" in sig
    ver = kms_client.verify(
        KeyId=kid,
        Message=msg,
        Signature=sig["Signature"],
        SigningAlgorithm="RSASSA_PKCS1_V1_5_SHA_256",
    )
    assert ver["SignatureValid"] is True


def test_schedule_key_deletion(kms_client):
    key = kms_client.create_key(Description="del test")
    kid = key["KeyMetadata"]["KeyId"]
    resp = kms_client.schedule_key_deletion(KeyId=kid, PendingWindowInDays=7)
    assert "DeletionDate" in resp
    kms_client.cancel_key_deletion(KeyId=kid)


def test_update_key_description(kms_client):
    key = kms_client.create_key(Description="original")
    kid = key["KeyMetadata"]["KeyId"]
    kms_client.update_key_description(KeyId=kid, Description="updated")
    desc = kms_client.describe_key(KeyId=kid)
    assert desc["KeyMetadata"]["Description"] == "updated"


def test_tag_round_trip(kms_client):
    """Tags must persist: the round-trip the generic CRUD engine cannot do."""
    key = kms_client.create_key(Description="tag test")
    kid = key["KeyMetadata"]["KeyId"]

    kms_client.tag_resource(
        KeyId=kid,
        Tags=[
            {"TagKey": "env", "TagValue": "dev"},
            {"TagKey": "team", "TagValue": "platform"},
        ],
    )
    tags = {
        t["TagKey"]: t["TagValue"]
        for t in kms_client.list_resource_tags(KeyId=kid)["Tags"]
    }
    assert tags == {"env": "dev", "team": "platform"}

    kms_client.untag_resource(KeyId=kid, TagKeys=["env"])
    tags = {
        t["TagKey"]: t["TagValue"]
        for t in kms_client.list_resource_tags(KeyId=kid)["Tags"]
    }
    assert tags == {"team": "platform"}


def test_tags_are_keyed_by_key_arn(kms_client):
    """Tagging by id and listing by ARN address the same resource."""
    key = kms_client.create_key(Description="arn tag test")
    kid = key["KeyMetadata"]["KeyId"]
    arn = key["KeyMetadata"]["Arn"]

    kms_client.tag_resource(KeyId=kid, Tags=[{"TagKey": "by", "TagValue": "id"}])
    tags = {
        t["TagKey"]: t["TagValue"]
        for t in kms_client.list_resource_tags(KeyId=arn)["Tags"]
    }
    assert tags == {"by": "id"}


def test_tag_unknown_key_is_rejected(kms_client):
    with pytest.raises(ClientError) as err:
        kms_client.tag_resource(
            KeyId="00000000-0000-0000-0000-000000000000",
            Tags=[{"TagKey": "env", "TagValue": "dev"}],
        )
    assert err.value.response["Error"]["Code"] == "NotFoundException"


def test_encryption_context_must_match(kms_client):
    kid = _new_key(kms_client)
    context = {"tenant": "a", "app": "web"}
    blob = kms_client.encrypt(KeyId=kid, Plaintext=b"x", EncryptionContext=context)[
        "CiphertextBlob"
    ]
    same = {"app": "web", "tenant": "a"}
    assert (
        kms_client.decrypt(CiphertextBlob=blob, EncryptionContext=same)["Plaintext"]
        == b"x"
    )
    for wrong in ({"tenant": "b", "app": "web"}, {"tenant": "a"}, {}):
        assert (
            _error_code(
                kms_client.decrypt, CiphertextBlob=blob, EncryptionContext=wrong
            )
            == "InvalidCiphertextException"
        )
    assert (
        _error_code(kms_client.re_encrypt, CiphertextBlob=blob, DestinationKeyId=kid)
        == "InvalidCiphertextException"
    )
    moved = kms_client.re_encrypt(
        CiphertextBlob=blob,
        SourceEncryptionContext=context,
        DestinationKeyId=_new_key(kms_client),
        DestinationEncryptionContext={"tenant": "c"},
    )["CiphertextBlob"]
    plain = kms_client.decrypt(CiphertextBlob=moved, EncryptionContext={"tenant": "c"})
    assert plain["Plaintext"] == b"x"


def test_decrypt_names_another_key(kms_client):
    blob = kms_client.encrypt(KeyId=_new_key(kms_client), Plaintext=b"x")
    code = _error_code(
        kms_client.decrypt,
        CiphertextBlob=blob["CiphertextBlob"],
        KeyId=_new_key(kms_client),
    )
    assert code == "IncorrectKeyException"


@pytest.mark.parametrize(
    "stop, code",
    [
        ("disable_key", "DisabledException"),
        ("schedule_key_deletion", "KMSInvalidStateException"),
    ],
)
def test_unusable_key_refuses_cryptography(kms_client, stop, code):
    kid = _new_key(kms_client)
    signer = _new_key(kms_client, KeySpec="ECC_NIST_P256", KeyUsage="SIGN_VERIFY")
    blob = kms_client.encrypt(KeyId=kid, Plaintext=b"x")["CiphertextBlob"]
    signed = {
        "KeyId": signer,
        "Message": b"m",
        "SigningAlgorithm": "ECDSA_SHA_256",
    }
    signature = kms_client.sign(**signed)["Signature"]
    getattr(kms_client, stop)(KeyId=kid)
    getattr(kms_client, stop)(KeyId=signer)

    pair = {"KeyId": kid, "KeyPairSpec": "ECC_NIST_P256"}
    data_key = {"KeyId": kid, "KeySpec": "AES_256"}
    for call, kwargs in [
        (kms_client.encrypt, {"KeyId": kid, "Plaintext": b"x"}),
        (kms_client.decrypt, {"CiphertextBlob": blob}),
        (kms_client.decrypt, {"CiphertextBlob": blob, "KeyId": kid}),
        (
            kms_client.re_encrypt,
            {"CiphertextBlob": blob, "DestinationKeyId": _new_key(kms_client)},
        ),
        (kms_client.generate_data_key, data_key),
        (kms_client.generate_data_key_without_plaintext, data_key),
        (kms_client.generate_data_key_pair, pair),
        (kms_client.generate_data_key_pair_without_plaintext, pair),
        (kms_client.sign, signed),
        (kms_client.verify, {**signed, "Signature": signature}),
    ]:
        assert _error_code(call, **kwargs) == code


def test_pending_deletion_ends_only_by_cancelling(kms_client):
    kid = _new_key(kms_client)
    kms_client.schedule_key_deletion(KeyId=kid)
    for call in (
        kms_client.enable_key,
        kms_client.disable_key,
        kms_client.schedule_key_deletion,
    ):
        assert _error_code(call, KeyId=kid) == "KMSInvalidStateException"
    kms_client.cancel_key_deletion(KeyId=kid)
    state = kms_client.describe_key(KeyId=kid)["KeyMetadata"]["KeyState"]
    assert state == "Disabled"
    assert (
        _error_code(kms_client.cancel_key_deletion, KeyId=kid)
        == "KMSInvalidStateException"
    )


def test_data_key_length(kms_client):
    kid = _new_key(kms_client)
    for size, kwargs in [
        (16, {"KeySpec": "AES_128"}),
        (32, {"KeySpec": "AES_256"}),
        (64, {"NumberOfBytes": 64}),
    ]:
        made = kms_client.generate_data_key(
            KeyId=kid, EncryptionContext={"a": "b"}, **kwargs
        )
        assert len(made["Plaintext"]) == size
        hidden = kms_client.generate_data_key_without_plaintext(
            KeyId=kid, EncryptionContext={"a": "b"}, **kwargs
        )
        for blob, want in [(made, made["Plaintext"]), (hidden, None)]:
            plain = kms_client.decrypt(
                CiphertextBlob=blob["CiphertextBlob"], EncryptionContext={"a": "b"}
            )["Plaintext"]
            assert len(plain) == size
            assert want is None or plain == want
    for kwargs in ({}, {"KeySpec": "AES_256", "NumberOfBytes": 32}):
        assert (
            _error_code(kms_client.generate_data_key, KeyId=kid, **kwargs)
            == "ValidationException"
        )


def test_signatures_verify_outside(kms_client):
    """The exported public key accepts the signature without the server."""
    message = b"hello world"
    digest = hashlib.sha256(message).digest()
    rsa_id = _new_key(kms_client, KeySpec="RSA_2048", KeyUsage="SIGN_VERIFY")
    ec_id = _new_key(kms_client, KeySpec="ECC_NIST_P256", KeyUsage="SIGN_VERIFY")
    pss = padding.PSS(mgf=padding.MGF1(hashes.SHA256()), salt_length=32)
    prehashed = utils.Prehashed(hashes.SHA256())
    for kid, algorithm, args in [
        (rsa_id, "RSASSA_PKCS1_V1_5_SHA_256", (padding.PKCS1v15(), prehashed)),
        (rsa_id, "RSASSA_PSS_SHA_256", (pss, prehashed)),
        (ec_id, "ECDSA_SHA_256", (ec.ECDSA(prehashed),)),
    ]:
        exported = kms_client.get_public_key(KeyId=kid)
        assert algorithm in exported["SigningAlgorithms"]
        public = serialization.load_der_public_key(exported["PublicKey"])
        for body, kind in [(message, "RAW"), (digest, "DIGEST")]:
            signature = kms_client.sign(
                KeyId=kid, Message=body, MessageType=kind, SigningAlgorithm=algorithm
            )["Signature"]
            public.verify(signature, digest, *args)
            assert kms_client.verify(
                KeyId=kid,
                Message=message,
                Signature=signature,
                SigningAlgorithm=algorithm,
            )["SignatureValid"]
        assert (
            _error_code(
                kms_client.verify,
                KeyId=kid,
                Message=b"other",
                Signature=signature,
                SigningAlgorithm=algorithm,
            )
            == "KMSInvalidSignatureException"
        )


def test_rsa_encryption(kms_client):
    kid = _new_key(kms_client, KeySpec="RSA_2048", KeyUsage="ENCRYPT_DECRYPT")
    public = serialization.load_der_public_key(
        kms_client.get_public_key(KeyId=kid)["PublicKey"]
    )
    oaep = padding.OAEP(
        mgf=padding.MGF1(hashes.SHA256()), algorithm=hashes.SHA256(), label=None
    )
    algorithm = {"KeyId": kid, "EncryptionAlgorithm": "RSAES_OAEP_SHA_256"}
    inside = kms_client.encrypt(Plaintext=b"in", **algorithm)["CiphertextBlob"]
    for blob, want in [(inside, b"in"), (public.encrypt(b"out", oaep), b"out")]:
        got = kms_client.decrypt(CiphertextBlob=blob, **algorithm)
        assert got["Plaintext"] == want


def test_data_key_pair_is_usable(kms_client):
    kid = _new_key(kms_client)
    pair = kms_client.generate_data_key_pair(KeyId=kid, KeyPairSpec="ECC_NIST_P256")
    private = serialization.load_der_private_key(pair["PrivateKeyPlaintext"], None)
    public = private.public_key().public_bytes(
        serialization.Encoding.DER, serialization.PublicFormat.SubjectPublicKeyInfo
    )
    assert public == pair["PublicKey"]
    opened = kms_client.decrypt(CiphertextBlob=pair["PrivateKeyCiphertextBlob"])
    assert opened["Plaintext"] == pair["PrivateKeyPlaintext"]

    hidden = kms_client.generate_data_key_pair_without_plaintext(
        KeyId=kid, KeyPairSpec="ECC_NIST_P256"
    )
    assert "PrivateKeyPlaintext" not in hidden
    opened = kms_client.decrypt(CiphertextBlob=hidden["PrivateKeyCiphertextBlob"])
    private = serialization.load_der_private_key(opened["Plaintext"], None)
    public = serialization.load_der_public_key(hidden["PublicKey"])
    assert private.public_key() == public


def test_key_usage_is_enforced(kms_client):
    symmetric = _new_key(kms_client)
    signer = _new_key(kms_client, KeySpec="ECC_NIST_P256", KeyUsage="SIGN_VERIFY")
    algorithm = {"SigningAlgorithm": "ECDSA_SHA_256", "Message": b"m"}
    for call, kwargs in [
        (kms_client.sign, {"KeyId": symmetric, **algorithm}),
        (
            kms_client.sign,
            {**algorithm, "KeyId": signer, "SigningAlgorithm": "ECDSA_SHA_384"},
        ),
        (kms_client.encrypt, {"KeyId": signer, "Plaintext": b"x"}),
        (kms_client.generate_data_key, {"KeyId": signer, "KeySpec": "AES_256"}),
    ]:
        assert _error_code(call, **kwargs) == "InvalidKeyUsageException"


def test_unsupported_requests_are_refused(kms_client):
    """An honest error, not a success made up by the generic engine."""
    symmetric = _new_key(kms_client)
    signer = _new_key(kms_client, KeySpec="ECC_NIST_P256", KeyUsage="SIGN_VERIFY")
    sign = {"KeyUsage": "SIGN_VERIFY"}
    for call, kwargs in [
        (kms_client.create_key, {"KeySpec": "ECC_SECG_P256K1", **sign}),
        (kms_client.create_key, {"KeySpec": "SM2", **sign}),
        (kms_client.create_key, {"KeySpec": "ML_DSA_65", **sign}),
        (kms_client.get_public_key, {"KeyId": symmetric}),
        (
            kms_client.generate_data_key_pair,
            {"KeyId": symmetric, "KeyPairSpec": "SM2"},
        ),
        (kms_client.enable_key_rotation, {"KeyId": signer}),
    ]:
        assert _error_code(call, **kwargs) == "UnsupportedOperationException"


@pytest.mark.parametrize("size", [224, 256, 384, 512])
def test_hmac_key(kms_client, size):
    created = kms_client.create_key(
        KeySpec=f"HMAC_{size}", KeyUsage="GENERATE_VERIFY_MAC"
    )["KeyMetadata"]
    algorithm = f"HMAC_SHA_{size}"
    assert created["MacAlgorithms"] == [algorithm]
    request = {"KeyId": created["KeyId"], "MacAlgorithm": algorithm}

    mac = kms_client.generate_mac(Message=b"order 42", **request)["Mac"]
    assert len(mac) * 8 == size
    assert kms_client.verify_mac(Message=b"order 42", Mac=mac, **request)["MacValid"]
    verify = {"Message": b"order 43", "Mac": mac, **request}
    assert _error_code(kms_client.verify_mac, **verify) == "KMSInvalidMacException"

    encrypt = {"KeyId": created["KeyId"], "Plaintext": b"x"}
    assert _error_code(kms_client.encrypt, **encrypt) == "InvalidKeyUsageException"
    kms_client.disable_key(KeyId=created["KeyId"])
    generate = {"Message": b"order 42", **request}
    assert _error_code(kms_client.generate_mac, **generate) == "DisabledException"


def test_generate_random(kms_client):
    first = kms_client.generate_random(NumberOfBytes=40)["Plaintext"]
    assert len(first) == 40
    assert first != kms_client.generate_random(NumberOfBytes=40)["Plaintext"]
