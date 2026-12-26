// SPDX-License-Identifier: Apache-2.0

package s3

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"
)

// notificationConfig mirrors the S3 NotificationConfiguration XML.
type notificationConfig struct {
	Queues    []notificationRule `xml:"QueueConfiguration"`
	Functions []notificationRule `xml:"CloudFunctionConfiguration"`
	Topics    []notificationRule `xml:"TopicConfiguration"`
}

// notificationRule is one configuration. It names one of the destinations.
type notificationRule struct {
	Queue    string       `xml:"Queue"`
	Function string       `xml:"CloudFunction"`
	Topic    string       `xml:"Topic"`
	Events   []string     `xml:"Event"`
	Filter   []filterRule `xml:"Filter>S3Key>FilterRule"`
}

type filterRule struct {
	Name  string `xml:"Name"`
	Value string `xml:"Value"`
}

// s3EventRecord is the JSON representation of a single S3 event record.
type s3EventRecord struct {
	EventSource string   `json:"eventSource"`
	EventTime   string   `json:"eventTime"`
	EventName   string   `json:"eventName"`
	S3          s3Detail `json:"s3"`
}

type s3Detail struct {
	Bucket s3BucketRef `json:"bucket"`
	Object s3ObjectRef `json:"object"`
}

type s3BucketRef struct {
	Name string `json:"name"`
}

type s3ObjectRef struct {
	Key  string `json:"key"`
	Size int64  `json:"size"`
}

// emitS3Event sends notifications to the configured SQS queues, Lambda functions
// and SNS topics that subscribe to eventName and key on bucket.
// The call is fire-and-forget: failures are only logged, never returned.
func (p *S3Provider) emitS3Event(_ context.Context, bucket, key string, size int64, eventName string) {
	p.notificationMu.Lock()
	defer p.notificationMu.Unlock()
	if p.closing || p.serverPort == 0 {
		return
	}

	configXML, err := p.metaStore.GetBucketNotification(bucket, defaultAccountID)
	if err != nil {
		if errors.Is(err, ErrObjectNotFound) {
			return // no config — normal case
		}
		slog.Debug("s3 notification: could not read config", "bucket", bucket, "err", err)
		return
	}

	var cfg notificationConfig
	if xmlErr := xml.Unmarshal([]byte(configXML), &cfg); xmlErr != nil {
		slog.Debug("s3 notification: could not parse config", "bucket", bucket, "err", xmlErr)
		return
	}

	payload, _ := json.Marshal(map[string]any{
		"Records": []s3EventRecord{
			{
				EventSource: "aws:s3",
				EventTime:   time.Now().UTC().Format(time.RFC3339),
				EventName:   eventName,
				S3: s3Detail{
					Bucket: s3BucketRef{Name: bucket},
					Object: s3ObjectRef{Key: eventKey(key), Size: size},
				},
			},
		},
	})

	baseURL := fmt.Sprintf("http://localhost:%d", p.serverPort)

	deliver := func(rules []notificationRule, send func(context.Context, notificationRule) error) {
		for _, rule := range rules {
			if !matchesEvent(rule.Events, eventName) || !matchesKey(rule.Filter, key) {
				continue
			}
			p.notificationWG.Go(func() {
				ctx, cancel := context.WithTimeout(p.notificationCtx, 30*time.Second)
				defer cancel()
				if err := send(ctx, rule); err != nil {
					slog.Warn("s3 notification: delivery failed", "destination", rule.Queue+rule.Function+rule.Topic, "err", err)
				}
			})
		}
	}
	deliver(cfg.Queues, func(ctx context.Context, rule notificationRule) error {
		return sendToSQS(ctx, baseURL, extractNameFromARN(rule.Queue), payload)
	})
	deliver(cfg.Functions, func(ctx context.Context, rule notificationRule) error {
		return invokeLambda(ctx, baseURL, extractNameFromARN(rule.Function), payload)
	})
	deliver(cfg.Topics, func(ctx context.Context, rule notificationRule) error {
		return publishToSNS(ctx, baseURL, rule.Topic, payload)
	})
}

// eventKey encodes a key as S3 does in an event: like a form value, but with
// its slashes.
func eventKey(key string) string {
	return strings.ReplaceAll(url.QueryEscape(key), "%2F", "/")
}

// matchesEvent reports whether a pattern such as "s3:ObjectCreated:*" covers the
// event name, which has no "s3:" prefix.
func matchesEvent(patterns []string, eventName string) bool {
	return slices.ContainsFunc(patterns, func(pattern string) bool {
		pattern = strings.TrimPrefix(pattern, "s3:")
		prefix, wildcard := strings.CutSuffix(pattern, "*")
		return pattern == eventName || wildcard && strings.HasPrefix(eventName, prefix)
	})
}

// matchesKey reports whether the key passes every prefix and suffix rule.
func matchesKey(rules []filterRule, key string) bool {
	for _, rule := range rules {
		value, err := url.QueryUnescape(rule.Value)
		if err != nil {
			value = rule.Value
		}
		switch strings.ToLower(rule.Name) {
		case "prefix":
			if !strings.HasPrefix(key, value) {
				return false
			}
		case "suffix":
			if !strings.HasSuffix(key, value) {
				return false
			}
		}
	}
	return true
}

// extractNameFromARN extracts the last segment of an ARN (queue name or function name).
func extractNameFromARN(arn string) string {
	if strings.Contains(arn, ":lambda:") {
		if _, reference, ok := strings.Cut(arn, ":function:"); ok {
			return reference
		}
	}
	for i := len(arn) - 1; i >= 0; i-- {
		if arn[i] == ':' || arn[i] == '/' {
			return arn[i+1:]
		}
	}
	return arn
}

// sendToSQS sends the JSON payload as a message to the named SQS queue.
func sendToSQS(ctx context.Context, baseURL, queueName string, payload []byte) error {
	body, _ := json.Marshal(map[string]any{
		"QueueUrl":    fmt.Sprintf("%s/000000000000/%s", baseURL, queueName),
		"MessageBody": string(payload),
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/x-amz-json-1.0")
	req.Header.Set("X-Amz-Target", "AmazonSQS.SendMessage")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("sqs send: unexpected status %d", resp.StatusCode)
	}
	return nil
}

// publishToSNS publishes the JSON payload to the topic.
func publishToSNS(ctx context.Context, baseURL, topicARN string, payload []byte) error {
	form := url.Values{"Action": {"Publish"}, "TopicArn": {topicARN}, "Subject": {"Amazon S3 Notification"}, "Message": {string(payload)}}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL, strings.NewReader(form.Encode()))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	// The gateway takes the service from the credential scope.
	req.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=test/20260101/us-east-1/sns/aws4_request")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("sns publish: unexpected status %d", resp.StatusCode)
	}
	return nil
}

// invokeLambda queues an asynchronous invocation, as S3 does. Lambda keeps the
// event until it has capacity, where a synchronous call would be throttled.
func invokeLambda(ctx context.Context, baseURL, fnName string, payload []byte) error {
	url := fmt.Sprintf("%s/2015-03-31/functions/%s/invocations", baseURL, url.PathEscape(fnName))
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(payload))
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
