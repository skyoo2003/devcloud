// SPDX-License-Identifier: Apache-2.0

package kms

import (
	"bytes"
	"crypto"
	"crypto/aes"
	"crypto/cipher"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha1"
	"crypto/sha256"
	_ "crypto/sha512" // crypto.SHA384 and crypto.SHA512
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"hash"
	"slices"
	"strings"
)

const (
	symmetricSpec  = "SYMMETRIC_DEFAULT" // also the name of its algorithm
	ed25519Spec    = "ECC_NIST_EDWARDS25519"
	ed25519PH      = "ED25519_PH_SHA_512"
	encryptDecrypt = "ENCRYPT_DECRYPT"
	signVerify     = "SIGN_VERIFY"
	generateVerify = "GENERATE_VERIFY_MAC"
)

var (
	errUnsupportedSpec = errors.New("key spec not supported")
	errDigestLength    = errors.New("invalid digest length")

	rsaBits = map[string]int{"RSA_2048": 2048, "RSA_3072": 3072, "RSA_4096": 4096}
	curves  = map[string]elliptic.Curve{
		"ECC_NIST_P256": elliptic.P256(),
		"ECC_NIST_P384": elliptic.P384(),
		"ECC_NIST_P521": elliptic.P521(),
	}
	macHashes = map[string]crypto.Hash{
		"HMAC_SHA_224": crypto.SHA224, "HMAC_SHA_256": crypto.SHA256,
		"HMAC_SHA_384": crypto.SHA384, "HMAC_SHA_512": crypto.SHA512,
	}
	// Specs that AWS knows and DevCloud has no implementation for.
	unsupportedSpecs = []string{
		"ECC_SECG_P256K1", "SM2",
		"ML_DSA_44", "ML_DSA_65", "ML_DSA_87",
		"ML_KEM_512", "ML_KEM_768", "ML_KEM_1024",
	}
)

// generatePrivateKey makes the key pair of an asymmetric key spec.
func generatePrivateKey(spec string) (crypto.Signer, error) {
	if bits, ok := rsaBits[spec]; ok {
		return rsa.GenerateKey(rand.Reader, bits)
	}
	if curve, ok := curves[spec]; ok {
		return ecdsa.GenerateKey(curve, rand.Reader)
	}
	if spec == ed25519Spec {
		_, priv, err := ed25519.GenerateKey(rand.Reader)
		return priv, err
	}
	return nil, errUnsupportedSpec
}

func parsePrivateKey(der []byte) (crypto.Signer, error) {
	key, err := x509.ParsePKCS8PrivateKey(der)
	if err != nil {
		return nil, err
	}
	signer, ok := key.(crypto.Signer)
	if !ok {
		return nil, errUnsupportedSpec
	}
	return signer, nil
}

func signingAlgorithms(spec string) []string {
	switch spec {
	case "RSA_2048", "RSA_3072", "RSA_4096":
		return []string{
			"RSASSA_PKCS1_V1_5_SHA_256", "RSASSA_PKCS1_V1_5_SHA_384", "RSASSA_PKCS1_V1_5_SHA_512",
			"RSASSA_PSS_SHA_256", "RSASSA_PSS_SHA_384", "RSASSA_PSS_SHA_512",
		}
	case "ECC_NIST_P256":
		return []string{"ECDSA_SHA_256"}
	case "ECC_NIST_P384":
		return []string{"ECDSA_SHA_384"}
	case "ECC_NIST_P521":
		return []string{"ECDSA_SHA_512"}
	case ed25519Spec:
		return []string{"ED25519_SHA_512", ed25519PH}
	}
	return nil
}

func encryptionAlgorithms(spec string) []string {
	if spec == symmetricSpec {
		return []string{symmetricSpec}
	}
	if _, ok := rsaBits[spec]; ok {
		return []string{"RSAES_OAEP_SHA_1", "RSAES_OAEP_SHA_256"}
	}
	return nil
}

// macAlgorithms returns the one algorithm of an HMAC key spec.
func macAlgorithms(spec string) []string {
	size, _ := strings.CutPrefix(spec, "HMAC_")
	if algorithm := "HMAC_SHA_" + size; macHashes[algorithm] != 0 {
		return []string{algorithm}
	}
	return nil
}

// signingInput returns what the algorithm signs for a message of this type.
func signingInput(algorithm, messageType string, message []byte) ([]byte, crypto.SignerOpts, error) {
	h := crypto.SHA256
	switch {
	case algorithm == "ED25519_SHA_512":
		return message, crypto.Hash(0), nil // Ed25519 hashes the message itself
	case strings.HasSuffix(algorithm, "_384"):
		h = crypto.SHA384
	case strings.HasSuffix(algorithm, "_512"):
		h = crypto.SHA512
	}
	// As in AWS, DIGEST does not stop the pre-hash of Ed25519ph.
	if messageType == "RAW" || messageType == "DIGEST" && algorithm == ed25519PH {
		d := h.New()
		d.Write(message)
		message = d.Sum(nil)
	} else if len(message) != h.Size() {
		return nil, nil, errDigestLength
	}
	switch {
	case algorithm == ed25519PH:
		return message, &ed25519.Options{Hash: h}, nil
	case strings.HasPrefix(algorithm, "RSASSA_PSS_"):
		return message, &rsa.PSSOptions{SaltLength: rsa.PSSSaltLengthEqualsHash, Hash: h}, nil
	}
	return message, h, nil
}

func verifySignature(public crypto.PublicKey, input []byte, opts crypto.SignerOpts, signature []byte) bool {
	switch key := public.(type) {
	case *rsa.PublicKey:
		if pss, ok := opts.(*rsa.PSSOptions); ok {
			return rsa.VerifyPSS(key, pss.Hash, input, signature, pss) == nil
		}
		return rsa.VerifyPKCS1v15(key, opts.HashFunc(), input, signature) == nil
	case *ecdsa.PublicKey:
		return ecdsa.VerifyASN1(key, input, signature)
	case ed25519.PublicKey:
		return ed25519.VerifyWithOptions(key, input, signature, &ed25519.Options{Hash: opts.HashFunc()}) == nil
	}
	return false
}

func oaepHash(algorithm string) hash.Hash {
	if algorithm == "RSAES_OAEP_SHA_1" {
		return sha1.New()
	}
	return sha256.New()
}

// ciphertextMagic starts a ciphertext that names its key and authenticates its
// encryption context: magic, key ID length, key ID, nonce, AES-256-GCM output.
// Releases up to v1.8.0 wrote only the nonce and the output, as hex text, which
// can never start with these bytes.
var ciphertextMagic = []byte("DCK\x02")

func newGCM(k *Key) (cipher.AEAD, error) {
	block, err := aes.NewCipher(k.KeyMaterial)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCM(block)
}

// additionalData binds the header and the context, whatever its key order.
func additionalData(header []byte, encryptionContext map[string]string) []byte {
	if len(encryptionContext) == 0 {
		return header
	}
	context, _ := json.Marshal(encryptionContext) // sorts the keys, and strings always marshal
	return slices.Concat(header, context)
}

// Encrypt seals plaintext under a symmetric key and its encryption context.
func Encrypt(k *Key, plaintext []byte, encryptionContext map[string]string) ([]byte, error) {
	gcm, err := newGCM(k)
	if err != nil {
		return nil, err
	}
	header := slices.Concat(ciphertextMagic, []byte{byte(len(k.KeyID))}, []byte(k.KeyID))
	nonce := make([]byte, gcm.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return nil, err
	}
	return gcm.Seal(slices.Concat(header, nonce), nonce, plaintext, additionalData(header, encryptionContext)), nil
}

// ciphertextKeyID returns the ID of the key that made the ciphertext, and the
// length of its header. It returns "" when Encrypt did not make it.
func ciphertextKeyID(blob []byte) (string, int) {
	rest, ok := bytes.CutPrefix(blob, ciphertextMagic)
	if !ok || len(rest) == 0 || len(rest) <= int(rest[0]) {
		return "", 0
	}
	n := int(rest[0])
	return string(rest[1 : 1+n]), len(ciphertextMagic) + 1 + n
}

// Decrypt opens a ciphertext that Encrypt made with this key and context.
func Decrypt(k *Key, blob []byte, encryptionContext map[string]string) ([]byte, error) {
	_, n := ciphertextKeyID(blob)
	gcm, err := newGCM(k)
	if err != nil {
		return nil, err
	}
	if n == 0 || len(blob) < n+gcm.NonceSize() {
		return nil, errors.New("invalid ciphertext")
	}
	header, sealed := blob[:n], blob[n:]
	return gcm.Open(nil, sealed[:gcm.NonceSize()], sealed[gcm.NonceSize():], additionalData(header, encryptionContext))
}

// decryptLegacy opens a ciphertext from a release up to v1.8.0. It carries no
// encryption context, so there is nothing to compare one with.
func decryptLegacy(k *Key, hexText []byte) ([]byte, error) {
	blob, err := hex.DecodeString(string(hexText))
	if err != nil {
		return nil, err
	}
	gcm, err := newGCM(k)
	if err != nil {
		return nil, err
	}
	if len(blob) < gcm.NonceSize() {
		return nil, errors.New("invalid ciphertext")
	}
	return gcm.Open(nil, blob[:gcm.NonceSize()], blob[gcm.NonceSize():], nil)
}
