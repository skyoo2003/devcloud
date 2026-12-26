// SPDX-License-Identifier: Apache-2.0

package kms

import (
	"crypto"
	"crypto/aes"
	"crypto/cipher"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/rsa"
	"crypto/sha512"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func mustCall(t *testing.T, p *Provider, op string, params map[string]any) map[string]any {
	t.Helper()
	m, code := tryCall(t, p, op, params)
	require.Empty(t, code, "%s: %v", op, m)
	return m
}

func tryCall(t *testing.T, p *Provider, op string, params map[string]any) (map[string]any, string) {
	t.Helper()
	body, err := json.Marshal(params)
	require.NoError(t, err)
	m := parseJSON(t, callJSON(t, p, "TrentService."+op, string(body)))
	code, _ := m["__type"].(string)
	return m, code
}

func newKey(t *testing.T, p *Provider, spec, usage string) string {
	t.Helper()
	m := mustCall(t, p, "CreateKey", map[string]any{"KeySpec": spec, "KeyUsage": usage})
	return m["KeyMetadata"].(map[string]any)["KeyId"].(string)
}

func decoded(t *testing.T, v any) []byte {
	t.Helper()
	b, err := base64.StdEncoding.DecodeString(v.(string))
	require.NoError(t, err)
	return b
}

// legacyCiphertext is what Encrypt returned up to v1.8.0.
func legacyCiphertext(t *testing.T, p *Provider, keyID, plaintext string) []byte {
	t.Helper()
	k, err := p.store.GetKey(keyID)
	require.NoError(t, err)
	block, err := aes.NewCipher(k.KeyMaterial)
	require.NoError(t, err)
	gcm, err := cipher.NewGCM(block)
	require.NoError(t, err)
	nonce := []byte("0123456789ab")
	return []byte(hex.EncodeToString(gcm.Seal(nonce, nonce, []byte(plaintext), nil)))
}

func TestOldCiphertextStillDecrypts(t *testing.T) {
	p := newTestProvider(t)
	newKey(t, p, symmetricSpec, "")
	for _, key := range []struct{ id, algorithm string }{
		{newKey(t, p, symmetricSpec, ""), symmetricSpec},
		{newKey(t, p, "RSA_2048", encryptDecrypt), "RSAES_OAEP_SHA_256"},
		{newKey(t, p, "ECC_NIST_P256", signVerify), symmetricSpec},
	} {
		blob := legacyCiphertext(t, p, key.id, "old")
		// Whatever context the caller gave then was not recorded.
		for _, params := range []map[string]any{
			{"CiphertextBlob": blob},
			{"CiphertextBlob": blob, "KeyId": key.id, "EncryptionAlgorithm": key.algorithm},
			{"CiphertextBlob": blob, "EncryptionContext": map[string]string{"a": "b"}},
		} {
			assert.Equal(t, "old", string(decoded(t, mustCall(t, p, "Decrypt", params)["Plaintext"])))
		}

		mustCall(t, p, "DisableKey", map[string]any{"KeyId": key.id})
		_, code := tryCall(t, p, "Decrypt", map[string]any{"CiphertextBlob": blob})
		assert.Equal(t, "DisabledException", code)
	}
}

func TestReEncryptBindsAContextToAnOldCiphertext(t *testing.T) {
	p := newTestProvider(t)
	id := newKey(t, p, symmetricSpec, "")
	moved := mustCall(t, p, "ReEncrypt", map[string]any{
		"CiphertextBlob": legacyCiphertext(t, p, id, "old"), "DestinationKeyId": id,
		"DestinationEncryptionContext": map[string]string{"a": "b"},
	})["CiphertextBlob"]

	_, code := tryCall(t, p, "Decrypt", map[string]any{"CiphertextBlob": moved})
	assert.Equal(t, "InvalidCiphertextException", code)
	mustCall(t, p, "Decrypt", map[string]any{"CiphertextBlob": moved, "EncryptionContext": map[string]string{"a": "b"}})
}

func TestDamagedCiphertextIsRefused(t *testing.T) {
	p := newTestProvider(t)
	id := newKey(t, p, symmetricSpec, "")
	blob := decoded(t, mustCall(t, p, "Encrypt", map[string]any{"KeyId": id, "Plaintext": []byte("x")})["CiphertextBlob"])
	for n := 1; n < len(blob); n++ {
		_, code := tryCall(t, p, "Decrypt", map[string]any{"CiphertextBlob": blob[:n]})
		require.Equal(t, "InvalidCiphertextException", code, "first %d bytes", n)
		_, code = tryCall(t, p, "Decrypt", map[string]any{"CiphertextBlob": blob[:n], "KeyId": id})
		require.Contains(t, []string{"InvalidCiphertextException", "IncorrectKeyException"}, code, "first %d bytes", n)
	}
}

// Every signature must hold for the exported public key alone.
func TestSignaturesVerifyWithTheExportedKey(t *testing.T) {
	p := newTestProvider(t)
	message := []byte("hello")
	for _, spec := range []string{"RSA_2048", "ECC_NIST_P256", "ECC_NIST_P384", "ECC_NIST_P521", ed25519Spec} {
		id := newKey(t, p, spec, signVerify)
		exported := mustCall(t, p, "GetPublicKey", map[string]any{"KeyId": id})
		public, err := x509.ParsePKIXPublicKey(decoded(t, exported["PublicKey"]))
		require.NoError(t, err)

		for _, a := range exported["SigningAlgorithms"].([]any) {
			algorithm := a.(string)
			t.Run(spec+"/"+algorithm, func(t *testing.T) {
				h := map[string]crypto.Hash{"256": crypto.SHA256, "384": crypto.SHA384, "512": crypto.SHA512}[algorithm[len(algorithm)-3:]]
				d := h.New()
				d.Write(message)
				digest := d.Sum(nil)
				params := map[string]any{"KeyId": id, "Message": message, "SigningAlgorithm": algorithm}
				sign := func() []byte { return decoded(t, mustCall(t, p, "Sign", params)["Signature"]) }

				signatures := [][]byte{sign()}
				switch algorithm {
				case "ED25519_SHA_512":
				case ed25519PH:
					params["Message"], params["MessageType"] = digest, "PRE_HASH"
					signatures = append(signatures, sign())
				default:
					params["Message"], params["MessageType"] = digest, "DIGEST"
					signatures = append(signatures, sign())
				}
				for _, signature := range signatures {
					switch key := public.(type) {
					case *rsa.PublicKey:
						if strings.Contains(algorithm, "PSS") {
							require.NoError(t, rsa.VerifyPSS(key, h, digest, signature, nil))
						} else {
							require.NoError(t, rsa.VerifyPKCS1v15(key, h, digest, signature))
						}
					case *ecdsa.PublicKey:
						require.True(t, ecdsa.VerifyASN1(key, digest, signature))
					case ed25519.PublicKey:
						if algorithm == ed25519PH {
							sum := sha512.Sum512(message)
							require.NoError(t, ed25519.VerifyWithOptions(key, sum[:], signature, &ed25519.Options{Hash: crypto.SHA512}))
						} else {
							require.True(t, ed25519.Verify(key, message, signature))
						}
					}
					verify := map[string]any{"KeyId": id, "Message": message, "SigningAlgorithm": algorithm, "Signature": signature}
					assert.Equal(t, true, mustCall(t, p, "Verify", verify)["SignatureValid"])
					verify["Message"] = []byte("other")
					_, code := tryCall(t, p, "Verify", verify)
					assert.Equal(t, "KMSInvalidSignatureException", code)
				}

				params["Message"], params["MessageType"] = []byte("short"), "DIGEST"
				if algorithm != ed25519PH {
					_, code := tryCall(t, p, "Sign", params)
					assert.Equal(t, "ValidationException", code)
				}
			})
		}
	}
}

// An asymmetric key from v1.8.0 has no key pair. Every first use must agree on one.
func TestOldAsymmetricKeyGetsOneKeyPair(t *testing.T) {
	p := newTestProvider(t)
	id := newKey(t, p, "ECC_NIST_P256", signVerify)
	_, err := p.store.store.DB().Exec(`UPDATE keys SET private_key = NULL`)
	require.NoError(t, err)
	k, err := p.store.GetKey(id)
	require.NoError(t, err)

	keys := make([]crypto.Signer, 8)
	var wg sync.WaitGroup
	for i := range keys {
		wg.Go(func() { keys[i], _ = p.store.PrivateKey(k) })
	}
	wg.Wait()
	for _, key := range keys {
		require.NotNil(t, key)
		assert.True(t, keys[0].Public().(*ecdsa.PublicKey).Equal(key.Public()))
	}
}

// A release up to v1.8.0 stored keys that DevCloud cannot use.
func TestOldKeyOfUnsupportedSpec(t *testing.T) {
	p := newTestProvider(t)
	id := newKey(t, p, "ECC_NIST_P256", signVerify)
	_, err := p.store.store.DB().Exec(`UPDATE keys SET key_spec = 'ECC_SECG_P256K1', private_key = NULL`)
	require.NoError(t, err)

	mustCall(t, p, "DescribeKey", map[string]any{"KeyId": id})
	_, code := tryCall(t, p, "GetPublicKey", map[string]any{"KeyId": id})
	assert.Equal(t, "UnsupportedOperationException", code)
	_, code = tryCall(t, p, "Sign", map[string]any{"KeyId": id, "Message": []byte("m"), "SigningAlgorithm": "ECDSA_SHA_256"})
	assert.Equal(t, "InvalidKeyUsageException", code)
}

func TestCreateKeyRefusesWhatItCannotUse(t *testing.T) {
	p := newTestProvider(t)
	for _, c := range []struct{ spec, usage, code string }{
		{"ECC_SECG_P256K1", signVerify, "UnsupportedOperationException"},
		{"HMAC_256", "GENERATE_VERIFY_MAC", "UnsupportedOperationException"},
		{"ECC_NIST_P256", "KEY_AGREEMENT", "UnsupportedOperationException"},
		{"RSA_2048", "", "ValidationException"},
		{"RSA_1024", signVerify, "ValidationException"},
		{"ECC_NIST_P256", encryptDecrypt, "ValidationException"},
		{symmetricSpec, signVerify, "ValidationException"},
	} {
		_, code := tryCall(t, p, "CreateKey", map[string]any{"KeySpec": c.spec, "KeyUsage": c.usage})
		assert.Equal(t, c.code, code, "%s %s", c.spec, c.usage)
	}
	assert.Empty(t, mustCall(t, p, "ListKeys", nil)["Keys"])
}

func TestRSAEncryptionLimits(t *testing.T) {
	p := newTestProvider(t)
	id := newKey(t, p, "RSA_2048", encryptDecrypt)
	for _, algorithm := range []string{"RSAES_OAEP_SHA_1", "RSAES_OAEP_SHA_256"} {
		params := map[string]any{"KeyId": id, "Plaintext": []byte("x"), "EncryptionAlgorithm": algorithm}
		blob := mustCall(t, p, "Encrypt", params)["CiphertextBlob"]
		got := mustCall(t, p, "Decrypt", map[string]any{"KeyId": id, "CiphertextBlob": blob, "EncryptionAlgorithm": algorithm})
		assert.Equal(t, "x", string(decoded(t, got["Plaintext"])))

		params["EncryptionContext"] = map[string]string{"a": "b"}
		_, code := tryCall(t, p, "Encrypt", params)
		assert.Equal(t, "ValidationException", code, "RSA cannot bind a context")
		delete(params, "EncryptionContext")
		params["Plaintext"] = make([]byte, 300)
		_, code = tryCall(t, p, "Encrypt", params)
		assert.Equal(t, "ValidationException", code)
	}
	_, code := tryCall(t, p, "Encrypt", map[string]any{"KeyId": id, "Plaintext": []byte("x")})
	assert.Equal(t, "InvalidKeyUsageException", code, "SYMMETRIC_DEFAULT is the default algorithm")
}
