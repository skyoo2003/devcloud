# KMS

## Key specs

| KeySpec | KeyUsage | Algorithms |
|---|---|---|
| `SYMMETRIC_DEFAULT` | `ENCRYPT_DECRYPT` | AES-256-GCM |
| `RSA_2048`, `RSA_3072`, `RSA_4096` | `SIGN_VERIFY` | `RSASSA_PKCS1_V1_5_SHA_*`, `RSASSA_PSS_SHA_*` |
| `RSA_2048`, `RSA_3072`, `RSA_4096` | `ENCRYPT_DECRYPT` | `RSAES_OAEP_SHA_1`, `RSAES_OAEP_SHA_256` |
| `ECC_NIST_P256`, `ECC_NIST_P384`, `ECC_NIST_P521` | `SIGN_VERIFY` | `ECDSA_SHA_256`, `ECDSA_SHA_384`, `ECDSA_SHA_512` |
| `ECC_NIST_EDWARDS25519` | `SIGN_VERIFY` | `ED25519_SHA_512`, `ED25519_PH_SHA_512` |

The key pairs are real. `GetPublicKey` returns a DER X.509 public key, so any
library can verify a signature from `Sign` or encrypt for `Decrypt`.

`CreateKey` refuses `ECC_SECG_P256K1`, `SM2`, the `HMAC_*`, `ML_DSA_*` and
`ML_KEM_*` specs and the usage `KEY_AGREEMENT` with
`UnsupportedOperationException`. `DeriveSharedSecret` is not implemented. Do not
use `GenerateMac`, `VerifyMac` or `GenerateRandom`: a generic engine answers
them with success, but without a MAC or random bytes.

## Key state

A disabled key refuses every cryptographic operation with `DisabledException`,
and a key pending deletion with `KMSInvalidStateException`. `GetPublicKey` works
on a disabled key. `CancelKeyDeletion` leaves the key disabled, so call
`EnableKey` after it. DevCloud never removes a key when its waiting period ends:
the key stays pending deletion.

## Encryption context

A ciphertext opens only with the encryption context that made it. A different
context gives `InvalidCiphertextException`. RSA keys accept no context.

## Upgrades

Up to v1.8.0, DevCloud ignored the encryption context, and asymmetric keys had
no real key pair. After an upgrade:

- Old ciphertexts still decrypt. They hold no context, so DevCloud accepts any
  context for them and cannot report a mismatch. `ReEncrypt` with a
  `DestinationEncryptionContext` makes a ciphertext that checks it.
- Old asymmetric keys get a real key pair at their first use and keep it. Old
  signatures and exported public keys were not usable, and no longer verify.
- Old keys of a refused spec stay in the list but cannot be used.
- Old keys obey their stored usage. A symmetric key, or an ECC key created
  without a `KeyUsage`, no longer signs.
