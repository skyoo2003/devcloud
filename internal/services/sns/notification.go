// SPDX-License-Identifier: Apache-2.0
package sns

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// DevCloud has no SNS signing key. These placeholders cannot pass a signature
// check, and .invalid never resolves (RFC 2606).
const (
	unsignedSignature      = "DEVCLOUD-LOCAL-UNSIGNED"
	unsignedSigningCertURL = "https://devcloud.invalid/unsigned.pem"
)

type notificationAttribute struct {
	Type  string
	Value string
}

func notificationAttributes(attributes map[string]PublishAttribute) map[string]notificationAttribute {
	out := map[string]notificationAttribute{}
	for name, a := range attributes {
		value := a.StringValue
		if strings.HasPrefix(a.DataType, "Binary") {
			value = base64.StdEncoding.EncodeToString(a.BinaryValue)
		}
		out[name] = notificationAttribute{a.DataType, value}
	}
	return out
}

func notificationTimestamp(now time.Time) string { return now.Format("2006-01-02T15:04:05.000Z") }

func unsubscribeURL(port int, s Subscription) string {
	return fmt.Sprintf("http://localhost:%d/?Action=Unsubscribe&SubscriptionArn=%s", port, s.ARN)
}

func notificationJSON(v any) string {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(v) // strings and maps of strings always encode
	return strings.TrimSuffix(b.String(), "\n")
}

// sqsEnvelope is the body a queue receives without raw message delivery.
func sqsEnvelope(port int, s Subscription, entry PublishEntry, publication Publication, now time.Time) string {
	return notificationJSON(struct {
		Type              string
		MessageID         string `json:"MessageId"`
		SequenceNumber    string `json:",omitempty"`
		TopicArn          string
		Subject           string `json:",omitempty"`
		Message           string
		Timestamp         string
		SignatureVersion  string
		Signature         string
		SigningCertURL    string
		UnsubscribeURL    string
		MessageAttributes map[string]notificationAttribute `json:",omitempty"`
	}{
		"Notification", publication.MessageID, publication.SequenceNumber, s.TopicARN, entry.Subject, entry.Message, notificationTimestamp(now),
		"1", unsignedSignature, unsignedSigningCertURL, unsubscribeURL(port, s), notificationAttributes(entry.Attributes),
	})
}

// lambdaEvent spells its URL keys differently from the SQS envelope, as AWS does.
func lambdaEvent(port int, s Subscription, entry PublishEntry, publication Publication, now time.Time) string {
	attributes := notificationAttributes(entry.Attributes)
	for name, a := range attributes {
		if !strings.HasPrefix(a.Type, "Binary") {
			a.Type = "String" // Lambda gets Number and String.Array as String
			attributes[name] = a
		}
	}
	var subject any
	if entry.Subject != "" {
		subject = entry.Subject
	}
	return notificationJSON(map[string]any{"Records": []any{map[string]any{
		"EventVersion":         "1.0",
		"EventSource":          "aws:sns",
		"EventSubscriptionArn": s.ARN,
		"Sns": map[string]any{
			"Type":              "Notification",
			"MessageId":         publication.MessageID,
			"TopicArn":          s.TopicARN,
			"Subject":           subject,
			"Message":           entry.Message,
			"Timestamp":         notificationTimestamp(now),
			"SignatureVersion":  "1",
			"Signature":         unsignedSignature,
			"SigningCertUrl":    unsignedSigningCertURL,
			"UnsubscribeUrl":    unsubscribeURL(port, s),
			"MessageAttributes": attributes,
		},
	}}})
}

// invokeLambda queues an asynchronous invocation. Publish does not wait for it,
// so a failure is only logged.
func (p *Provider) invokeLambda(s Subscription, event string) {
	p.deliveryMu.Lock()
	defer p.deliveryMu.Unlock()
	if p.deliveryCtx.Err() != nil {
		slog.Warn("SNS Lambda delivery failed", "subscription", s.ARN, "function", s.Endpoint, "error", "server is shutting down")
		return
	}
	p.deliveryWG.Go(func() {
		if err := p.postLambdaEvent(s.Endpoint, event); err != nil {
			slog.Warn("SNS Lambda delivery failed", "subscription", s.ARN, "function", s.Endpoint, "error", err)
		}
	})
}

func (p *Provider) postLambdaEvent(functionARN, event string) error {
	prefix, reference, ok := strings.Cut(functionARN, ":function:")
	if !ok || !strings.HasPrefix(prefix, "arn:aws:lambda:") || !strings.HasSuffix(prefix, ":"+defaultAccountID) {
		return fmt.Errorf("invalid or unsupported Lambda ARN")
	}
	ctx, cancel := context.WithTimeout(p.deliveryCtx, 30*time.Second)
	defer cancel()
	endpoint := fmt.Sprintf("http://localhost:%d/2015-03-31/functions/%s/invocations", p.serverPort, url.PathEscape(reference))
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, strings.NewReader(event))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Amz-Target", "Lambda.Invoke")
	req.Header.Set("X-Amz-Invocation-Type", "Event")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		return fmt.Errorf("lambda invoke: unexpected status %d", resp.StatusCode)
	}
	return nil
}
