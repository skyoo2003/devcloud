// SPDX-License-Identifier: Apache-2.0

package kms

import (
	"context"
	"crypto"
	"crypto/hmac"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/skyoo2003/devcloud/internal/plugin"
	"github.com/skyoo2003/devcloud/internal/shared"
)

const defaultAccountID = plugin.DefaultAccountID
const defaultRegion = shared.DefaultRegion

type Provider struct {
	store *KMSStore
}

func (p *Provider) ServiceID() string             { return "kms" }
func (p *Provider) ServiceName() string           { return "TrentService" }
func (p *Provider) Protocol() plugin.ProtocolType { return plugin.ProtocolJSON11 }

func (p *Provider) Init(cfg plugin.PluginConfig) error {
	dataDir := cfg.DataDir
	if dataDir == "" {
		dataDir = "."
	}
	var err error
	p.store, err = NewKMSStore(filepath.Join(dataDir, "kms"))
	return err
}

func (p *Provider) Shutdown(_ context.Context) error {
	if p.store != nil {
		return p.store.Close()
	}
	return nil
}

func (p *Provider) HandleRequest(_ context.Context, op string, req *http.Request) (*plugin.Response, error) {
	body, err := io.ReadAll(req.Body)
	if err != nil {
		return kmsError("InvalidParameterValue", "failed to read body", http.StatusBadRequest), nil
	}
	var params map[string]any
	if len(body) > 0 {
		if err := json.Unmarshal(body, &params); err != nil {
			return kmsError("InvalidParameterValue", "invalid JSON", http.StatusBadRequest), nil
		}
	} else {
		params = map[string]any{}
	}

	action := op
	if action == "" {
		target := req.Header.Get("X-Amz-Target")
		if idx := strings.LastIndex(target, "."); idx >= 0 {
			action = target[idx+1:]
		} else {
			action = target
		}
	}

	switch action {
	case "CreateKey":
		return p.createKey(params)
	case "DescribeKey":
		return p.describeKey(params)
	case "ListKeys":
		return p.listKeys(params)
	case "Encrypt":
		return p.encrypt(params)
	case "Decrypt":
		return p.decrypt(params)
	case "GenerateDataKey", "GenerateDataKeyWithoutPlaintext":
		return p.generateDataKey(action, params)
	case "GenerateDataKeyPair", "GenerateDataKeyPairWithoutPlaintext":
		return p.generateDataKeyPair(action, params)
	case "ReEncrypt":
		return p.reEncrypt(params)
	case "GenerateMac", "VerifyMac":
		return p.mac(action, params)
	case "GenerateRandom":
		return p.generateRandom(params)
	case "Sign":
		return p.sign(params)
	case "Verify":
		return p.verify(params)
	case "GetPublicKey":
		return p.getPublicKey(params)
	case "CreateAlias":
		return p.createAlias(params)
	case "ListAliases":
		return p.listAliases(params)
	case "DisableKey":
		return p.disableKey(params)
	case "EnableKey":
		return p.enableKey(params)
	case "GetKeyRotationStatus":
		return p.getKeyRotationStatus(params)
	case "EnableKeyRotation":
		return p.setKeyRotation(params, true)
	case "DisableKeyRotation":
		return p.setKeyRotation(params, false)
	case "ScheduleKeyDeletion":
		return p.scheduleKeyDeletion(params)
	case "CancelKeyDeletion":
		return p.cancelKeyDeletion(params)
	case "UpdateKeyDescription":
		return p.updateKeyDescription(params)
	case "CreateGrant":
		return p.createGrant(params)
	case "ListGrants":
		return p.listGrants(params)
	case "RetireGrant":
		return p.retireGrant(params)
	case "RevokeGrant":
		return p.revokeGrant(params)
	case "ListRetirableGrants":
		return p.listRetirableGrants(params)
	case "GetKeyPolicy":
		return p.getKeyPolicy(params)
	case "PutKeyPolicy":
		return p.putKeyPolicy(params)
	case "ListKeyPolicies":
		return p.listKeyPolicies(params)
	case "TagResource":
		return p.tagResource(params)
	case "UntagResource":
		return p.untagResource(params)
	case "ListResourceTags":
		return p.listResourceTags(params)
	default:
		// Fall back to the generic CRUD engine for unimplemented ops.
		return nil, plugin.ErrUnhandledOp
	}
}

func (p *Provider) ListResources(_ context.Context) ([]plugin.Resource, error) {
	keys, err := p.store.ListKeys(defaultAccountID)
	if err != nil {
		return nil, err
	}
	resources := make([]plugin.Resource, 0, len(keys))
	for _, k := range keys {
		resources = append(resources, plugin.Resource{Type: "key", ID: k.KeyID, Name: k.Description})
	}
	return resources, nil
}

func (p *Provider) createKey(params map[string]any) (*plugin.Response, error) {
	description, _ := params["Description"].(string)
	keySpec, _ := params["KeySpec"].(string)
	if keySpec == "" {
		keySpec, _ = params["CustomerMasterKeySpec"].(string)
	}
	if keySpec == "" {
		keySpec = symmetricSpec
	}
	keyUsage, _ := params["KeyUsage"].(string)
	if resp := checkNewKey(keySpec, keyUsage); resp != nil {
		return resp, nil
	}
	if keyUsage == "" {
		keyUsage = encryptDecrypt
	}
	keyID := randomHex(16)
	arn := fmt.Sprintf("arn:aws:kms:%s:%s:key/%s", defaultRegion, defaultAccountID, keyID)
	k, err := p.store.CreateKey(keyID, arn, defaultAccountID, description, keySpec, keyUsage)
	if err != nil {
		return nil, err
	}
	return jsonResp(http.StatusOK, map[string]any{
		"KeyMetadata": keyMetadata(k),
	})
}

// checkNewKey refuses a key that DevCloud could store but not use.
func checkNewKey(spec, usage string) *plugin.Response {
	encrypts, signs, macs := encryptionAlgorithms(spec) != nil, signingAlgorithms(spec) != nil, macAlgorithms(spec) != nil
	switch {
	case slices.Contains(unsupportedSpecs, spec):
		return kmsError("UnsupportedOperationException", "KeySpec "+spec+" is not supported in DevCloud", http.StatusBadRequest)
	case !encrypts && !signs && !macs:
		return kmsError("ValidationException", "KeySpec "+spec+" is not valid", http.StatusBadRequest)
	case usage == "" && spec != symmetricSpec:
		return kmsError("ValidationException", "You must specify a KeyUsage value for all KMS keys except for symmetric encryption keys.", http.StatusBadRequest)
	case usage == "KEY_AGREEMENT" && curves[spec] != nil:
		return kmsError("UnsupportedOperationException", "KeyUsage KEY_AGREEMENT is not supported in DevCloud", http.StatusBadRequest)
	case usage == "", usage == encryptDecrypt && encrypts, usage == signVerify && signs, usage == generateVerify && macs:
		return nil
	}
	return kmsError("ValidationException", "KeyUsage "+usage+" is not compatible with KeySpec "+spec, http.StatusBadRequest)
}

func (p *Provider) describeKey(params map[string]any) (*plugin.Response, error) {
	keyID, _ := params["KeyId"].(string)
	if keyID == "" {
		return kmsError("ValidationException", "KeyId is required", http.StatusBadRequest), nil
	}
	k, err := p.resolveKey(keyID)
	if err != nil {
		return kmsError("NotFoundException", "key not found", http.StatusBadRequest), nil
	}
	return jsonResp(http.StatusOK, map[string]any{"KeyMetadata": keyMetadata(k)})
}

func (p *Provider) listKeys(_ map[string]any) (*plugin.Response, error) {
	keys, err := p.store.ListKeys(defaultAccountID)
	if err != nil {
		return nil, err
	}
	list := make([]map[string]string, 0, len(keys))
	for _, k := range keys {
		list = append(list, map[string]string{"KeyId": k.KeyID, "KeyArn": k.ARN})
	}
	return jsonResp(http.StatusOK, map[string]any{"Keys": list})
}

// stateError refuses an operation on a key that is disabled or pending deletion.
func stateError(k *Key) *plugin.Response {
	switch k.KeyState {
	case "Enabled":
		return nil
	case "Disabled":
		return kmsError("DisabledException", k.ARN+" is disabled.", http.StatusBadRequest)
	}
	return pendingDeletionError(k)
}

// pendingDeletionError is for the operations that a disabled key still allows.
func pendingDeletionError(k *Key) *plugin.Response {
	if k.KeyState != "PendingDeletion" {
		return nil
	}
	return kmsError("KMSInvalidStateException", k.ARN+" is pending deletion.", http.StatusBadRequest)
}

// usableKey finds the key for a cryptographic operation, which must be enabled
// and made for this usage.
func (p *Provider) usableKey(op, keyID, usage string) (*Key, *plugin.Response) {
	if keyID == "" {
		return nil, kmsError("ValidationException", "KeyId is required", http.StatusBadRequest)
	}
	k, err := p.resolveKey(keyID)
	if err != nil {
		return nil, kmsError("NotFoundException", "key not found", http.StatusBadRequest)
	}
	if resp := stateError(k); resp != nil {
		return nil, resp
	}
	return k, usageError(op, k, usage)
}

func usageError(op string, k *Key, usage string) *plugin.Response {
	if k.KeyUsage == usage {
		return nil
	}
	return kmsError("InvalidKeyUsageException", fmt.Sprintf("%s key usage is %s which is not valid for %s.", k.ARN, k.KeyUsage, op), http.StatusBadRequest)
}

func algorithmError(k *Key, algorithm string, allowed []string) *plugin.Response {
	if slices.Contains(allowed, algorithm) {
		return nil
	}
	return kmsError("InvalidKeyUsageException", fmt.Sprintf("Algorithm %s is incompatible with key spec %s.", algorithm, k.KeySpec), http.StatusBadRequest)
}

// binaryParam reads a required base64 parameter.
func binaryParam(params map[string]any, name string) ([]byte, *plugin.Response) {
	text, _ := params[name].(string)
	if text == "" {
		return nil, kmsError("ValidationException", name+" is required", http.StatusBadRequest)
	}
	value, err := base64.StdEncoding.DecodeString(text)
	if err != nil {
		return nil, kmsError("ValidationException", name+" must be base64", http.StatusBadRequest)
	}
	return value, nil
}

func contextParam(params map[string]any, name string) (map[string]string, *plugin.Response) {
	raw, given := params[name]
	if !given || raw == nil {
		return nil, nil
	}
	pairs, ok := raw.(map[string]any)
	out := make(map[string]string, len(pairs))
	for key, value := range pairs {
		text, isText := value.(string)
		ok = ok && isText
		out[key] = text
	}
	if !ok {
		return nil, kmsError("ValidationException", name+" must map strings to strings", http.StatusBadRequest)
	}
	return out, nil
}

func encryptionAlgorithmParam(params map[string]any, name string) string {
	if algorithm, _ := params[name].(string); algorithm != "" {
		return algorithm
	}
	return symmetricSpec
}

// seal encrypts for the caller with a key of any spec that can encrypt.
func (p *Provider) seal(k *Key, algorithm string, plaintext []byte, encryptionContext map[string]string) ([]byte, *plugin.Response, error) {
	if resp := algorithmError(k, algorithm, encryptionAlgorithms(k.KeySpec)); resp != nil {
		return nil, resp, nil
	}
	if k.KeySpec == symmetricSpec {
		blob, err := Encrypt(k, plaintext, encryptionContext)
		return blob, nil, err
	}
	private, resp, err := p.rsaKey(k, encryptionContext)
	if resp != nil || err != nil {
		return nil, resp, err
	}
	blob, err := rsa.EncryptOAEP(oaepHash(algorithm), rand.Reader, &private.PublicKey, plaintext, nil)
	if errors.Is(err, rsa.ErrMessageTooLong) {
		return nil, kmsError("ValidationException", "Plaintext is too long for "+algorithm+" with key spec "+k.KeySpec, http.StatusBadRequest), nil
	}
	return blob, nil, err
}

// rsaKey also refuses an encryption context, which RSA cannot bind.
func (p *Provider) rsaKey(k *Key, encryptionContext map[string]string) (*rsa.PrivateKey, *plugin.Response, error) {
	if len(encryptionContext) > 0 {
		return nil, kmsError("ValidationException", "An encryption context needs a symmetric encryption key", http.StatusBadRequest), nil
	}
	private, err := p.store.PrivateKey(k)
	if err != nil {
		return nil, nil, err
	}
	key, ok := private.(*rsa.PrivateKey)
	if !ok {
		return nil, nil, errUnsupportedSpec
	}
	return key, nil, nil
}

// open finds the key of a ciphertext and decrypts it. keyID may be empty for a
// ciphertext from a symmetric key.
func (p *Provider) open(op, keyID, algorithm string, blob []byte, encryptionContext map[string]string) (*Key, []byte, *plugin.Response, error) {
	invalid := kmsError("InvalidCiphertextException", "decryption failed", http.StatusBadRequest)
	var k *Key
	if keyID != "" {
		var err error
		if k, err = p.resolveKey(keyID); err != nil {
			return nil, nil, kmsError("NotFoundException", "key not found", http.StatusBadRequest), nil
		}
		if resp := stateError(k); resp != nil {
			return nil, nil, resp, nil
		}
	}

	// Releases up to v1.8.0 encrypted with a key of any spec and usage.
	candidates := []Key{}
	if k != nil {
		candidates = append(candidates, *k)
	} else if _, err := hex.DecodeString(string(blob)); err == nil {
		if candidates, err = p.store.ListKeys(defaultAccountID); err != nil {
			return nil, nil, nil, err
		}
	}
	for i := range candidates {
		if plaintext, err := decryptLegacy(&candidates[i], blob); err == nil {
			return &candidates[i], plaintext, stateError(&candidates[i]), nil
		}
	}

	madeBy, _ := ciphertextKeyID(blob)
	if k == nil {
		if algorithm != symmetricSpec {
			return nil, nil, kmsError("ValidationException", "KeyId is required for "+algorithm, http.StatusBadRequest), nil
		}
		if madeBy == "" {
			return nil, nil, invalid, nil
		}
		var err error
		if k, err = p.store.GetKey(madeBy); errors.Is(err, ErrKeyNotFound) {
			return nil, nil, invalid, nil
		} else if err != nil {
			return nil, nil, nil, err
		}
		if resp := stateError(k); resp != nil {
			return nil, nil, resp, nil
		}
	}
	if resp := usageError(op, k, encryptDecrypt); resp != nil {
		return nil, nil, resp, nil
	}
	if resp := algorithmError(k, algorithm, encryptionAlgorithms(k.KeySpec)); resp != nil {
		return nil, nil, resp, nil
	}
	var plaintext []byte
	var err error
	if k.KeySpec == symmetricSpec {
		if madeBy != "" && madeBy != k.KeyID {
			return nil, nil, kmsError("IncorrectKeyException", "The key ID in the request does not identify a CMK that can perform this operation.", http.StatusBadRequest), nil
		}
		plaintext, err = Decrypt(k, blob, encryptionContext)
	} else {
		private, resp, keyErr := p.rsaKey(k, encryptionContext)
		if resp != nil || keyErr != nil {
			return nil, nil, resp, keyErr
		}
		plaintext, err = rsa.DecryptOAEP(oaepHash(algorithm), nil, private, blob, nil)
	}
	if err != nil {
		return nil, nil, invalid, nil
	}
	return k, plaintext, nil, nil
}

func (p *Provider) encrypt(params map[string]any) (*plugin.Response, error) {
	plaintext, resp := binaryParam(params, "Plaintext")
	if resp != nil {
		return resp, nil
	}
	encryptionContext, resp := contextParam(params, "EncryptionContext")
	if resp != nil {
		return resp, nil
	}
	keyID, _ := params["KeyId"].(string)
	k, resp := p.usableKey("Encrypt", keyID, encryptDecrypt)
	if resp != nil {
		return resp, nil
	}
	algorithm := encryptionAlgorithmParam(params, "EncryptionAlgorithm")
	ciphertext, resp, err := p.seal(k, algorithm, plaintext, encryptionContext)
	if resp != nil || err != nil {
		return resp, err
	}
	return jsonResp(http.StatusOK, map[string]any{
		"CiphertextBlob":      ciphertext,
		"KeyId":               k.ARN,
		"EncryptionAlgorithm": algorithm,
	})
}

func (p *Provider) decrypt(params map[string]any) (*plugin.Response, error) {
	ciphertext, resp := binaryParam(params, "CiphertextBlob")
	if resp != nil {
		return resp, nil
	}
	encryptionContext, resp := contextParam(params, "EncryptionContext")
	if resp != nil {
		return resp, nil
	}
	keyID, _ := params["KeyId"].(string)
	algorithm := encryptionAlgorithmParam(params, "EncryptionAlgorithm")
	k, plaintext, resp, err := p.open("Decrypt", keyID, algorithm, ciphertext, encryptionContext)
	if resp != nil || err != nil {
		return resp, err
	}
	return jsonResp(http.StatusOK, map[string]any{
		"Plaintext":           plaintext,
		"KeyId":               k.ARN,
		"EncryptionAlgorithm": algorithm,
	})
}

// maxRandomBytes is the largest NumberOfBytes that AWS accepts.
const maxRandomBytes = 1024

// dataKeyLength reads the size from exactly one of KeySpec and NumberOfBytes.
func dataKeyLength(params map[string]any) (int, *plugin.Response) {
	spec, _ := params["KeySpec"].(string)
	number, hasNumber := params["NumberOfBytes"].(float64)
	switch {
	case (spec != "") == hasNumber:
		return 0, kmsError("ValidationException", "Please specify either number of bytes or key spec.", http.StatusBadRequest)
	case spec == "AES_128":
		return 16, nil
	case spec == "AES_256":
		return 32, nil
	case hasNumber && number >= 1 && number <= maxRandomBytes:
		return int(number), nil
	case hasNumber:
		return 0, kmsError("ValidationException", "NumberOfBytes must be between 1 and 1024", http.StatusBadRequest)
	}
	return 0, kmsError("ValidationException", "KeySpec must be AES_128 or AES_256", http.StatusBadRequest)
}

func (p *Provider) generateDataKey(op string, params map[string]any) (*plugin.Response, error) {
	size, resp := dataKeyLength(params)
	if resp != nil {
		return resp, nil
	}
	dataKey := make([]byte, maxRandomBytes)[:size]
	if _, err := rand.Read(dataKey); err != nil {
		return nil, err
	}
	out, resp, err := p.wrapDataKey(op, params, dataKey, "CiphertextBlob")
	if resp != nil || err != nil {
		return resp, err
	}
	if op == "GenerateDataKey" {
		out["Plaintext"] = dataKey
	}
	return jsonResp(http.StatusOK, out)
}

// wrapDataKey encrypts new key material under the symmetric key of the request.
func (p *Provider) wrapDataKey(op string, params map[string]any, dataKey []byte, field string) (map[string]any, *plugin.Response, error) {
	encryptionContext, resp := contextParam(params, "EncryptionContext")
	if resp != nil {
		return nil, resp, nil
	}
	keyID, _ := params["KeyId"].(string)
	k, resp := p.usableKey(op, keyID, encryptDecrypt)
	if resp != nil {
		return nil, resp, nil
	}
	// An RSA key cannot wrap a data key.
	ciphertext, resp, err := p.seal(k, symmetricSpec, dataKey, encryptionContext)
	if resp != nil || err != nil {
		return nil, resp, err
	}
	return map[string]any{"KeyId": k.ARN, field: ciphertext}, nil, nil
}

func (p *Provider) createAlias(params map[string]any) (*plugin.Response, error) {
	aliasName, _ := params["AliasName"].(string)
	keyID, _ := params["TargetKeyId"].(string)
	if aliasName == "" || keyID == "" {
		return kmsError("ValidationException", "AliasName and TargetKeyId are required", http.StatusBadRequest), nil
	}
	if err := p.store.CreateAlias(aliasName, keyID, defaultAccountID); err != nil {
		return nil, err
	}
	return jsonResp(http.StatusOK, map[string]any{})
}

func (p *Provider) listAliases(_ map[string]any) (*plugin.Response, error) {
	aliases, err := p.store.ListAliases(defaultAccountID)
	if err != nil {
		return nil, err
	}
	list := make([]map[string]string, 0, len(aliases))
	for _, a := range aliases {
		arn := fmt.Sprintf("arn:aws:kms:%s:%s:%s", defaultRegion, defaultAccountID, a.AliasName)
		list = append(list, map[string]string{
			"AliasName":   a.AliasName,
			"AliasArn":    arn,
			"TargetKeyId": a.KeyID,
		})
	}
	return jsonResp(http.StatusOK, map[string]any{"Aliases": list})
}

func (p *Provider) disableKey(params map[string]any) (*plugin.Response, error) {
	keyID, _ := params["KeyId"].(string)
	if keyID == "" {
		return kmsError("ValidationException", "KeyId is required", http.StatusBadRequest), nil
	}
	k, err := p.resolveKey(keyID)
	if err != nil {
		return kmsError("NotFoundException", "key not found", http.StatusBadRequest), nil
	}
	if resp := pendingDeletionError(k); resp != nil {
		return resp, nil
	}
	if err := p.store.UpdateKeyState(k.KeyID, "Disabled"); err != nil {
		return nil, err
	}
	return jsonResp(http.StatusOK, map[string]any{})
}

func (p *Provider) enableKey(params map[string]any) (*plugin.Response, error) {
	keyID, _ := params["KeyId"].(string)
	if keyID == "" {
		return kmsError("ValidationException", "KeyId is required", http.StatusBadRequest), nil
	}
	k, err := p.resolveKey(keyID)
	if err != nil {
		return kmsError("NotFoundException", "key not found", http.StatusBadRequest), nil
	}
	if resp := pendingDeletionError(k); resp != nil {
		return resp, nil
	}
	if err := p.store.UpdateKeyState(k.KeyID, "Enabled"); err != nil {
		return nil, err
	}
	return jsonResp(http.StatusOK, map[string]any{})
}

// getKeyRotationStatus reports the stored setting. DevCloud never rotates keys.
func (p *Provider) getKeyRotationStatus(params map[string]any) (*plugin.Response, error) {
	keyID, _ := params["KeyId"].(string)
	k, err := p.resolveKey(keyID)
	if err != nil {
		return kmsError("NotFoundException", "key not found", http.StatusBadRequest), nil
	}
	enabled, err := p.store.KeyRotation(k.KeyID)
	if err != nil {
		return nil, err
	}
	resp := map[string]any{"KeyId": k.KeyID, "KeyRotationEnabled": enabled}
	if enabled {
		resp["RotationPeriodInDays"] = 365
	}
	return jsonResp(http.StatusOK, resp)
}

func (p *Provider) setKeyRotation(params map[string]any, enabled bool) (*plugin.Response, error) {
	keyID, _ := params["KeyId"].(string)
	k, err := p.resolveKey(keyID)
	if err != nil {
		return kmsError("NotFoundException", "key not found", http.StatusBadRequest), nil
	}
	if k.KeySpec != symmetricSpec {
		return kmsError("UnsupportedOperationException", "automatic rotation needs a symmetric encryption key", http.StatusBadRequest), nil
	}
	if resp := stateError(k); resp != nil {
		return resp, nil
	}
	if err := p.store.SetKeyRotation(k.KeyID, enabled); err != nil {
		return nil, err
	}
	return jsonResp(http.StatusOK, map[string]any{})
}

// --- Data Key Variants ---

func (p *Provider) generateDataKeyPair(op string, params map[string]any) (*plugin.Response, error) {
	spec, _ := params["KeyPairSpec"].(string)
	if slices.Contains(unsupportedSpecs, spec) {
		return kmsError("UnsupportedOperationException", "DataKeyPairSpec "+spec+" is not supported in DevCloud", http.StatusBadRequest), nil
	}
	private, err := generatePrivateKey(spec)
	if errors.Is(err, errUnsupportedSpec) {
		return kmsError("ValidationException", "KeyPairSpec "+spec+" is not valid", http.StatusBadRequest), nil
	} else if err != nil {
		return nil, err
	}
	privateDER, err := x509.MarshalPKCS8PrivateKey(private)
	if err != nil {
		return nil, err
	}
	publicDER, err := x509.MarshalPKIXPublicKey(private.Public())
	if err != nil {
		return nil, err
	}
	out, resp, err := p.wrapDataKey(op, params, privateDER, "PrivateKeyCiphertextBlob")
	if resp != nil || err != nil {
		return resp, err
	}
	out["PublicKey"] = publicDER
	out["KeyPairSpec"] = spec
	if op == "GenerateDataKeyPair" {
		out["PrivateKeyPlaintext"] = privateDER
	}
	return jsonResp(http.StatusOK, out)
}

// --- ReEncrypt ---

func (p *Provider) reEncrypt(params map[string]any) (*plugin.Response, error) {
	ciphertext, resp := binaryParam(params, "CiphertextBlob")
	if resp != nil {
		return resp, nil
	}
	sourceContext, resp := contextParam(params, "SourceEncryptionContext")
	if resp != nil {
		return resp, nil
	}
	destContext, resp := contextParam(params, "DestinationEncryptionContext")
	if resp != nil {
		return resp, nil
	}
	destKeyID, _ := params["DestinationKeyId"].(string)
	destKey, resp := p.usableKey("ReEncrypt", destKeyID, encryptDecrypt)
	if resp != nil {
		return resp, nil
	}
	sourceKeyID, _ := params["SourceKeyId"].(string)
	sourceAlgorithm := encryptionAlgorithmParam(params, "SourceEncryptionAlgorithm")
	srcKey, plaintext, resp, err := p.open("ReEncrypt", sourceKeyID, sourceAlgorithm, ciphertext, sourceContext)
	if resp != nil || err != nil {
		return resp, err
	}
	destAlgorithm := encryptionAlgorithmParam(params, "DestinationEncryptionAlgorithm")
	newCiphertext, resp, err := p.seal(destKey, destAlgorithm, plaintext, destContext)
	if resp != nil || err != nil {
		return resp, err
	}
	return jsonResp(http.StatusOK, map[string]any{
		"CiphertextBlob":                 newCiphertext,
		"SourceKeyId":                    srcKey.ARN,
		"KeyId":                          destKey.ARN,
		"SourceEncryptionAlgorithm":      sourceAlgorithm,
		"DestinationEncryptionAlgorithm": destAlgorithm,
	})
}

// --- Sign / Verify / GetPublicKey ---

// signingRequest holds what Sign and Verify have in common.
type signingRequest struct {
	key       *Key
	private   crypto.Signer
	algorithm string
	input     []byte
	opts      crypto.SignerOpts
}

func (p *Provider) signingRequest(op string, params map[string]any) (*signingRequest, *plugin.Response, error) {
	message, resp := binaryParam(params, "Message")
	if resp != nil {
		return nil, resp, nil
	}
	messageType, _ := params["MessageType"].(string)
	if messageType == "" {
		messageType = "RAW"
	}
	algorithm, _ := params["SigningAlgorithm"].(string)
	if algorithm == "" {
		return nil, kmsError("ValidationException", "SigningAlgorithm is required", http.StatusBadRequest), nil
	}
	keyID, _ := params["KeyId"].(string)
	k, resp := p.usableKey(op, keyID, signVerify)
	if resp != nil {
		return nil, resp, nil
	}
	if resp := algorithmError(k, algorithm, signingAlgorithms(k.KeySpec)); resp != nil {
		return nil, resp, nil
	}
	if !slices.Contains([]string{"RAW", "DIGEST", "PRE_HASH"}, messageType) ||
		messageType == "PRE_HASH" && algorithm != ed25519PH ||
		messageType == "DIGEST" && algorithm == "ED25519_SHA_512" {
		return nil, kmsError("ValidationException", "MessageType "+messageType+" is not valid for "+algorithm, http.StatusBadRequest), nil
	}
	input, opts, err := signingInput(algorithm, messageType, message)
	if err != nil {
		return nil, kmsError("ValidationException", "Digest is invalid length for algorithm "+algorithm+".", http.StatusBadRequest), nil
	}
	private, err := p.store.PrivateKey(k)
	if err != nil {
		return nil, nil, err
	}
	return &signingRequest{key: k, private: private, algorithm: algorithm, input: input, opts: opts}, nil, nil
}

func (p *Provider) sign(params map[string]any) (*plugin.Response, error) {
	r, resp, err := p.signingRequest("Sign", params)
	if resp != nil || err != nil {
		return resp, err
	}
	signature, err := r.private.Sign(rand.Reader, r.input, r.opts)
	if err != nil {
		return nil, err
	}
	return jsonResp(http.StatusOK, map[string]any{
		"Signature":        signature,
		"KeyId":            r.key.ARN,
		"SigningAlgorithm": r.algorithm,
	})
}

func (p *Provider) verify(params map[string]any) (*plugin.Response, error) {
	signature, resp := binaryParam(params, "Signature")
	if resp != nil {
		return resp, nil
	}
	r, resp, err := p.signingRequest("Verify", params)
	if resp != nil || err != nil {
		return resp, err
	}
	if !verifySignature(r.private.Public(), r.input, r.opts, signature) {
		return kmsError("KMSInvalidSignatureException", "The signature is not valid for this key, message and algorithm", http.StatusBadRequest), nil
	}
	return jsonResp(http.StatusOK, map[string]any{
		"SignatureValid":   true,
		"KeyId":            r.key.ARN,
		"SigningAlgorithm": r.algorithm,
	})
}

// mac serves GenerateMac and VerifyMac.
func (p *Provider) mac(op string, params map[string]any) (*plugin.Response, error) {
	message, resp := binaryParam(params, "Message")
	if resp != nil {
		return resp, nil
	}
	keyID, _ := params["KeyId"].(string)
	k, resp := p.usableKey(op, keyID, generateVerify)
	if resp != nil {
		return resp, nil
	}
	algorithm, _ := params["MacAlgorithm"].(string)
	if resp := algorithmError(k, algorithm, macAlgorithms(k.KeySpec)); resp != nil {
		return resp, nil
	}
	h := hmac.New(macHashes[algorithm].New, k.KeyMaterial)
	h.Write(message)
	out := map[string]any{"KeyId": k.ARN, "KeyOrigin": "AWS_KMS", "MacAlgorithm": algorithm}
	if op == "GenerateMac" {
		out["Mac"] = h.Sum(nil)
		return jsonResp(http.StatusOK, out)
	}
	given, resp := binaryParam(params, "Mac")
	if resp != nil {
		return resp, nil
	}
	if !hmac.Equal(h.Sum(nil), given) {
		return kmsError("KMSInvalidMacException", "The MAC is not valid for this key, message and algorithm", http.StatusBadRequest), nil
	}
	out["MacValid"] = true
	return jsonResp(http.StatusOK, out)
}

func (p *Provider) generateRandom(params map[string]any) (*plugin.Response, error) {
	size, _ := params["NumberOfBytes"].(float64)
	if size < 1 || size > maxRandomBytes {
		return kmsError("ValidationException", "NumberOfBytes must be between 1 and 1024", http.StatusBadRequest), nil
	}
	random := make([]byte, maxRandomBytes)[:int(size)]
	if _, err := rand.Read(random); err != nil {
		return nil, err
	}
	return jsonResp(http.StatusOK, map[string]any{"Plaintext": random})
}

// getPublicKey works on a disabled key, as in AWS.
func (p *Provider) getPublicKey(params map[string]any) (*plugin.Response, error) {
	keyID, _ := params["KeyId"].(string)
	if keyID == "" {
		return kmsError("ValidationException", "KeyId is required", http.StatusBadRequest), nil
	}
	k, err := p.resolveKey(keyID)
	if err != nil {
		return kmsError("NotFoundException", "key not found", http.StatusBadRequest), nil
	}
	if resp := pendingDeletionError(k); resp != nil {
		return resp, nil
	}
	if signingAlgorithms(k.KeySpec) == nil {
		return kmsError("UnsupportedOperationException", "KeySpec "+k.KeySpec+" has no public key in DevCloud", http.StatusBadRequest), nil
	}
	private, err := p.store.PrivateKey(k)
	if err != nil {
		return nil, err
	}
	der, err := x509.MarshalPKIXPublicKey(private.Public())
	if err != nil {
		return nil, err
	}
	out := map[string]any{
		"PublicKey":             der,
		"KeyId":                 k.ARN,
		"KeySpec":               k.KeySpec,
		"CustomerMasterKeySpec": k.KeySpec,
		"KeyUsage":              k.KeyUsage,
	}
	addAlgorithms(out, k)
	return jsonResp(http.StatusOK, out)
}

// --- Key Management ---

func (p *Provider) scheduleKeyDeletion(params map[string]any) (*plugin.Response, error) {
	keyID, _ := params["KeyId"].(string)
	if keyID == "" {
		return kmsError("ValidationException", "KeyId is required", http.StatusBadRequest), nil
	}
	k, err := p.resolveKey(keyID)
	if err != nil {
		return kmsError("NotFoundException", "key not found", http.StatusBadRequest), nil
	}
	if resp := pendingDeletionError(k); resp != nil {
		return resp, nil
	}
	days := int64(30)
	if v, ok := params["PendingWindowInDays"].(float64); ok {
		days = int64(v)
	}
	deletionDate := time.Now().AddDate(0, 0, int(days)).Unix()
	if err := p.store.SetDeletionDate(k.KeyID, deletionDate); err != nil {
		return nil, err
	}
	return jsonResp(http.StatusOK, map[string]any{
		"KeyId":        k.ARN,
		"DeletionDate": deletionDate,
		"KeyState":     "PendingDeletion",
	})
}

func (p *Provider) cancelKeyDeletion(params map[string]any) (*plugin.Response, error) {
	keyID, _ := params["KeyId"].(string)
	if keyID == "" {
		return kmsError("ValidationException", "KeyId is required", http.StatusBadRequest), nil
	}
	k, err := p.resolveKey(keyID)
	if err != nil {
		return kmsError("NotFoundException", "key not found", http.StatusBadRequest), nil
	}
	if k.KeyState != "PendingDeletion" {
		return kmsError("KMSInvalidStateException", k.ARN+" is not pending deletion.", http.StatusBadRequest), nil
	}
	if err := p.store.CancelDeletion(k.KeyID); err != nil {
		return nil, err
	}
	return jsonResp(http.StatusOK, map[string]any{
		"KeyId":    k.ARN,
		"KeyState": "Disabled",
	})
}

func (p *Provider) updateKeyDescription(params map[string]any) (*plugin.Response, error) {
	keyID, _ := params["KeyId"].(string)
	description, _ := params["Description"].(string)
	if keyID == "" {
		return kmsError("ValidationException", "KeyId is required", http.StatusBadRequest), nil
	}
	k, err := p.resolveKey(keyID)
	if err != nil {
		return kmsError("NotFoundException", "key not found", http.StatusBadRequest), nil
	}
	if resp := pendingDeletionError(k); resp != nil {
		return resp, nil
	}
	if err := p.store.UpdateKeyDescription(k.KeyID, description); err != nil {
		return nil, err
	}
	return jsonResp(http.StatusOK, map[string]any{})
}

// --- Grants ---

func (p *Provider) createGrant(params map[string]any) (*plugin.Response, error) {
	keyID, _ := params["KeyId"].(string)
	granteePrincipal, _ := params["GranteePrincipal"].(string)
	if keyID == "" || granteePrincipal == "" {
		return kmsError("ValidationException", "KeyId and GranteePrincipal are required", http.StatusBadRequest), nil
	}
	k, err := p.resolveKey(keyID)
	if err != nil {
		return kmsError("NotFoundException", "key not found", http.StatusBadRequest), nil
	}

	if resp := stateError(k); resp != nil {
		return resp, nil
	}
	// Serialize Operations list.
	var opsJSON []byte
	if ops, ok := params["Operations"].([]any); ok {
		opsJSON, _ = json.Marshal(ops)
	} else {
		opsJSON = []byte("[]")
	}

	retiringPrincipal, _ := params["RetiringPrincipal"].(string)
	name, _ := params["Name"].(string)
	grantID := randomHex(16)
	grantToken := randomHex(32)

	grant, err := p.store.CreateGrant(grantID, grantToken, k.KeyID, granteePrincipal, retiringPrincipal, string(opsJSON), name, defaultAccountID)
	if err != nil {
		return nil, err
	}
	return jsonResp(http.StatusOK, map[string]any{
		"GrantId":    grant.GrantID,
		"GrantToken": grant.GrantToken,
	})
}

func (p *Provider) listGrants(params map[string]any) (*plugin.Response, error) {
	keyID, _ := params["KeyId"].(string)
	if keyID == "" {
		return kmsError("ValidationException", "KeyId is required", http.StatusBadRequest), nil
	}
	k, err := p.resolveKey(keyID)
	if err != nil {
		return kmsError("NotFoundException", "key not found", http.StatusBadRequest), nil
	}
	grants, err := p.store.ListGrants(k.KeyID, defaultAccountID)
	if err != nil {
		return nil, err
	}
	return jsonResp(http.StatusOK, map[string]any{"Grants": grantsToList(grants)})
}

func (p *Provider) retireGrant(params map[string]any) (*plugin.Response, error) {
	grantToken, _ := params["GrantToken"].(string)
	if grantToken != "" {
		if err := p.store.DeleteGrantByToken(grantToken); err != nil {
			return kmsError("NotFoundException", "grant not found", http.StatusBadRequest), nil
		}
		return jsonResp(http.StatusOK, map[string]any{})
	}
	// Fallback: KeyId + GrantId
	keyID, _ := params["KeyId"].(string)
	grantID, _ := params["GrantId"].(string)
	if keyID == "" || grantID == "" {
		return kmsError("ValidationException", "GrantToken or KeyId+GrantId required", http.StatusBadRequest), nil
	}
	k, err := p.resolveKey(keyID)
	if err != nil {
		return kmsError("NotFoundException", "key not found", http.StatusBadRequest), nil
	}
	if err := p.store.DeleteGrantByID(k.KeyID, grantID, defaultAccountID); err != nil {
		return kmsError("NotFoundException", "grant not found", http.StatusBadRequest), nil
	}
	return jsonResp(http.StatusOK, map[string]any{})
}

func (p *Provider) revokeGrant(params map[string]any) (*plugin.Response, error) {
	keyID, _ := params["KeyId"].(string)
	grantID, _ := params["GrantId"].(string)
	if keyID == "" || grantID == "" {
		return kmsError("ValidationException", "KeyId and GrantId are required", http.StatusBadRequest), nil
	}
	k, err := p.resolveKey(keyID)
	if err != nil {
		return kmsError("NotFoundException", "key not found", http.StatusBadRequest), nil
	}
	if err := p.store.DeleteGrantByID(k.KeyID, grantID, defaultAccountID); err != nil {
		return kmsError("NotFoundException", "grant not found", http.StatusBadRequest), nil
	}
	return jsonResp(http.StatusOK, map[string]any{})
}

func (p *Provider) listRetirableGrants(params map[string]any) (*plugin.Response, error) {
	retiringPrincipal, _ := params["RetiringPrincipal"].(string)
	if retiringPrincipal == "" {
		return kmsError("ValidationException", "RetiringPrincipal is required", http.StatusBadRequest), nil
	}
	grants, err := p.store.ListRetirableGrants(retiringPrincipal, defaultAccountID)
	if err != nil {
		return nil, err
	}
	return jsonResp(http.StatusOK, map[string]any{"Grants": grantsToList(grants)})
}

func grantsToList(grants []Grant) []map[string]any {
	list := make([]map[string]any, 0, len(grants))
	for _, g := range grants {
		var ops []string
		_ = json.Unmarshal([]byte(g.Operations), &ops) //nolint:errcheck
		entry := map[string]any{
			"GrantId":          g.GrantID,
			"GrantToken":       g.GrantToken,
			"KeyId":            g.KeyID,
			"GranteePrincipal": g.GranteePrincipal,
			"Operations":       ops,
			"CreationDate":     g.CreatedAt.Unix(),
		}
		if g.Name != "" {
			entry["Name"] = g.Name
		}
		if g.RetiringPrincipal != "" {
			entry["RetiringPrincipal"] = g.RetiringPrincipal
		}
		list = append(list, entry)
	}
	return list
}

// --- Key Policies ---

func (p *Provider) getKeyPolicy(params map[string]any) (*plugin.Response, error) {
	keyID, _ := params["KeyId"].(string)
	policyName, _ := params["PolicyName"].(string)
	if keyID == "" {
		return kmsError("ValidationException", "KeyId is required", http.StatusBadRequest), nil
	}
	if policyName == "" {
		policyName = "default"
	}
	k, err := p.resolveKey(keyID)
	if err != nil {
		return kmsError("NotFoundException", "key not found", http.StatusBadRequest), nil
	}
	policy, err := p.store.GetKeyPolicy(k.KeyID, policyName, defaultAccountID)
	if err != nil {
		return nil, err
	}
	if policy == "" {
		// Return a default policy.
		policy = fmt.Sprintf(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::%s:root"},"Action":"kms:*","Resource":"*"}]}`, defaultAccountID)
	}
	return jsonResp(http.StatusOK, map[string]any{"Policy": policy})
}

func (p *Provider) putKeyPolicy(params map[string]any) (*plugin.Response, error) {
	keyID, _ := params["KeyId"].(string)
	policyName, _ := params["PolicyName"].(string)
	policy, _ := params["Policy"].(string)
	if keyID == "" || policyName == "" || policy == "" {
		return kmsError("ValidationException", "KeyId, PolicyName, and Policy are required", http.StatusBadRequest), nil
	}
	k, err := p.resolveKey(keyID)
	if err != nil {
		return kmsError("NotFoundException", "key not found", http.StatusBadRequest), nil
	}
	if err := p.store.PutKeyPolicy(k.KeyID, policyName, policy, defaultAccountID); err != nil {
		return nil, err
	}
	return jsonResp(http.StatusOK, map[string]any{})
}

func (p *Provider) listKeyPolicies(params map[string]any) (*plugin.Response, error) {
	keyID, _ := params["KeyId"].(string)
	if keyID == "" {
		return kmsError("ValidationException", "KeyId is required", http.StatusBadRequest), nil
	}
	_, err := p.resolveKey(keyID)
	if err != nil {
		return kmsError("NotFoundException", "key not found", http.StatusBadRequest), nil
	}
	return jsonResp(http.StatusOK, map[string]any{"PolicyNames": []string{"default"}})
}

// resolveKey accepts a key ID, ARN, or alias name.
// --- Tags ---
//
// Tags are keyed by the key's ARN rather than the caller's KeyId, so tagging by
// id, ARN or alias and listing by any of the three round-trips.

func (p *Provider) tagResource(params map[string]any) (*plugin.Response, error) {
	key, resp := p.keyForTagging(params)
	if resp != nil {
		return resp, nil
	}

	tags := make(map[string]string)
	rawTags, _ := params["Tags"].([]any)
	for _, t := range rawTags {
		m, ok := t.(map[string]any)
		if !ok {
			continue
		}
		if k, _ := m["TagKey"].(string); k != "" {
			v, _ := m["TagValue"].(string)
			tags[k] = v
		}
	}
	if err := p.store.tags.AddTags(key.ARN, tags); err != nil {
		return nil, err
	}
	return jsonResp(http.StatusOK, map[string]any{})
}

func (p *Provider) untagResource(params map[string]any) (*plugin.Response, error) {
	key, resp := p.keyForTagging(params)
	if resp != nil {
		return resp, nil
	}

	rawKeys, _ := params["TagKeys"].([]any)
	keys := make([]string, 0, len(rawKeys))
	for _, k := range rawKeys {
		if s, ok := k.(string); ok && s != "" {
			keys = append(keys, s)
		}
	}
	if err := p.store.tags.RemoveTags(key.ARN, keys); err != nil {
		return nil, err
	}
	return jsonResp(http.StatusOK, map[string]any{})
}

func (p *Provider) listResourceTags(params map[string]any) (*plugin.Response, error) {
	key, resp := p.keyForTagging(params)
	if resp != nil {
		return resp, nil
	}

	tags, err := p.store.tags.ListTags(key.ARN)
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(tags))
	for name := range tags {
		names = append(names, name)
	}
	sort.Strings(names)

	list := make([]map[string]any, 0, len(names))
	for _, name := range names {
		list = append(list, map[string]any{"TagKey": name, "TagValue": tags[name]})
	}
	return jsonResp(http.StatusOK, map[string]any{"Tags": list, "Truncated": false})
}

// keyForTagging resolves the KeyId shared by the three tag operations, returning
// a ready error response rather than a key when the request cannot be served.
func (p *Provider) keyForTagging(params map[string]any) (*Key, *plugin.Response) {
	keyID, _ := params["KeyId"].(string)
	if keyID == "" {
		return nil, kmsError("ValidationException", "KeyId is required", http.StatusBadRequest)
	}
	key, err := p.resolveKey(keyID)
	if err != nil {
		return nil, kmsError("NotFoundException", "key not found", http.StatusBadRequest)
	}
	return key, nil
}

func (p *Provider) resolveKey(keyID string) (*Key, error) {
	if strings.HasPrefix(keyID, "alias/") {
		return p.store.GetKeyByAlias(keyID)
	}
	if strings.Contains(keyID, ":key/") {
		parts := strings.Split(keyID, "/")
		keyID = parts[len(parts)-1]
	}
	return p.store.GetKey(keyID)
}

// addAlgorithms lists the algorithms that the usage of the key allows.
func addAlgorithms(out map[string]any, k *Key) {
	switch k.KeyUsage {
	case generateVerify:
		out["MacAlgorithms"] = macAlgorithms(k.KeySpec)
	case signVerify:
		out["SigningAlgorithms"] = signingAlgorithms(k.KeySpec)
	case encryptDecrypt:
		out["EncryptionAlgorithms"] = encryptionAlgorithms(k.KeySpec)
	}
}

func keyMetadata(k *Key) map[string]any {
	out := map[string]any{
		"KeyId":                 k.KeyID,
		"Arn":                   k.ARN,
		"Description":           k.Description,
		"KeyState":              k.KeyState,
		"KeySpec":               k.KeySpec,
		"CustomerMasterKeySpec": k.KeySpec,
		"KeyUsage":              k.KeyUsage,
		"CreationDate":          k.CreatedAt.Unix(),
		"Enabled":               k.KeyState == "Enabled",
		"Origin":                "AWS_KMS",
		"KeyManager":            "CUSTOMER",
		"MultiRegion":           false,
	}
	addAlgorithms(out, k)
	return out
}

func jsonResp(status int, v any) (*plugin.Response, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	return &plugin.Response{
		StatusCode:  status,
		Body:        b,
		ContentType: "application/x-amz-json-1.1",
	}, nil
}

func kmsError(code, message string, status int) *plugin.Response {
	b, _ := json.Marshal(map[string]string{
		"__type":  code,
		"message": message,
	})
	return &plugin.Response{
		StatusCode:  status,
		Body:        b,
		ContentType: "application/x-amz-json-1.1",
	}
}

func init() {
	plugin.DefaultRegistry.Register("kms", func() plugin.ServicePlugin {
		return &Provider{}
	})
}
