// SPDX-License-Identifier: Apache-2.0

package secretsmanager

import (
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"

	"github.com/skyoo2003/devcloud/internal/plugin"
)

// rotateSecret stores the rotation configuration and starts one rotation. Like
// AWS it answers before the rotation function has run; only that function
// writes the new value and makes it current.
func (p *Provider) rotateSecret(params map[string]any) (*plugin.Response, error) {
	secretID, _ := params["SecretId"].(string)
	if secretID == "" {
		return smError("InvalidParameterException", "SecretId is required", http.StatusBadRequest), nil
	}
	_, versionID, err := versionParams(params)
	if err != nil {
		return storeError(err)
	}
	sec, err := p.store.activeSecret(secretID)
	if err != nil {
		return storeError(err)
	}
	lambdaARN, _ := params["RotationLambdaARN"].(string)
	if lambdaARN == "" {
		lambdaARN = sec.RotationLambdaARN
	}
	if lambdaARN == "" {
		return smError("InvalidRequestException", "No Lambda rotation function ARN is associated with this secret.", http.StatusBadRequest), nil
	}
	rulesJSON := sec.RotationRules
	if rules, ok := params["RotationRules"].(map[string]any); ok {
		b, _ := json.Marshal(rules)
		rulesJSON = string(b)
	}
	if err := p.invokeLambda(lambdaARN, "DryRun", nil); err != nil {
		return smError("AccessDeniedException", "Secrets Manager cannot invoke the specified Lambda function: "+err.Error(), http.StatusBadRequest), nil
	}

	resp := map[string]any{"ARN": sec.ARN, "Name": sec.Name}
	if immediately, ok := params["RotateImmediately"].(bool); ok && !immediately {
		// shortcut: no schedule and no testSecret run, add them when DevCloud rotates by RotationRules.
		if _, err := p.store.RotateSecret(sec.ARN, lambdaARN, rulesJSON, ""); err != nil {
			return storeError(err)
		}
		return jsonResp(http.StatusOK, resp)
	}
	started, err := p.store.RotateSecret(sec.ARN, lambdaARN, rulesJSON, versionID)
	if err != nil {
		return storeError(err)
	}
	if started {
		p.rotationWG.Go(func() { p.rotate(sec.ARN, lambdaARN, versionID) })
	}
	resp["VersionId"] = versionID
	return jsonResp(http.StatusOK, resp)
}

// rotate runs the four steps of a rotation function and stops at the first
// failure, which leaves the current value as it was.
func (p *Provider) rotate(arn, lambdaARN, versionID string) {
	defer func() {
		if err := p.store.DropEmptyVersion(arn, versionID); err != nil {
			slog.Error("failed to remove the empty version of a rotation", "secret", arn, "error", err)
		}
	}()
	for _, step := range []string{"createSecret", "setSecret", "testSecret", "finishSecret"} {
		if sec, err := p.store.activeSecret(arn); err != nil || !sec.RotationEnabled {
			slog.Warn("secret rotation cancelled", "secret", arn, "step", step)
			return
		}
		event, _ := json.Marshal(map[string]string{"Step": step, "SecretId": arn, "ClientRequestToken": versionID})
		if err := p.invokeLambda(lambdaARN, "RequestResponse", event); err != nil {
			slog.Warn("secret rotation failed", "secret", arn, "function", lambdaARN, "step", step, "error", err)
			return
		}
	}
}

func (p *Provider) invokeLambda(functionARN, invocationType string, event []byte) error {
	prefix, reference, ok := strings.Cut(functionARN, ":function:")
	if !ok || !strings.HasPrefix(prefix, "arn:aws:lambda:") || !strings.HasSuffix(prefix, ":"+defaultAccountID) {
		return fmt.Errorf("invalid or unsupported Lambda ARN")
	}
	endpoint := fmt.Sprintf("http://localhost:%d/2015-03-31/functions/%s/invocations", p.serverPort, url.PathEscape(reference))
	req, err := http.NewRequestWithContext(p.rotationCtx, http.MethodPost, endpoint, strings.NewReader(string(event)))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Amz-Target", "Lambda.Invoke")
	req.Header.Set("X-Amz-Invocation-Type", invocationType)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close() //nolint:errcheck
	if resp.StatusCode >= http.StatusBadRequest || resp.Header.Get("X-Amz-Function-Error") != "" {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return fmt.Errorf("lambda invoke: status %d: %s", resp.StatusCode, body)
	}
	return nil
}
