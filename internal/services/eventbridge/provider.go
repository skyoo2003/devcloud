// SPDX-License-Identifier: Apache-2.0

// internal/services/eventbridge/provider.go
package eventbridge

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/skyoo2003/devcloud/internal/plugin"
	"github.com/skyoo2003/devcloud/internal/shared/crud"
)

const defaultAccountID = plugin.DefaultAccountID

type Provider struct {
	store      *EBStore
	serverPort int
}

func (p *Provider) ServiceID() string             { return "eventbridge" }
func (p *Provider) ServiceName() string           { return "AmazonEventBridge" }
func (p *Provider) Protocol() plugin.ProtocolType { return plugin.ProtocolJSON11 }

func (p *Provider) Init(cfg plugin.PluginConfig) error {
	dataDir := cfg.DataDir
	if dataDir == "" {
		dataDir = "."
	}
	if port, ok := cfg.Options["server_port"].(int); ok {
		p.serverPort = port
	}
	store, err := NewEBStore(filepath.Join(dataDir, "eventbridge"))
	if err != nil {
		return err
	}
	records, err := crud.Snapshot("eventbridge", []string{"Connection", "PartnerEventSource", "EventSource", "PartnerEventSourceAccount", "Permission"})
	if err == nil {
		err = store.ImportLegacy(records)
	}
	if err != nil {
		_ = store.Close()
		return err
	}
	p.store = store
	return nil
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
		return ebError("InvalidParameterException", "failed to read body", http.StatusBadRequest), nil
	}
	var params map[string]any
	if len(body) > 0 {
		if err := json.Unmarshal(body, &params); err != nil {
			return ebError("InvalidParameterException", "invalid JSON", http.StatusBadRequest), nil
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
	case "PutPermission", "RemovePermission":
		return p.handlePermissionOperation(action, params)
	case "CreateConnection", "DescribeConnection", "ListConnections", "UpdateConnection", "DeleteConnection", "DeauthorizeConnection":
		return p.handleConnectionOperation(action, params)
	case "ActivateEventSource", "DeactivateEventSource", "CreatePartnerEventSource", "DeletePartnerEventSource", "DescribePartnerEventSource", "ListPartnerEventSources", "ListPartnerEventSourceAccounts", "DescribeEventSource", "ListEventSources":
		return p.handleSourceOperation(action, params)
	case "PutPartnerEvents":
		return p.putPartnerEvents(params)
	case "CreateEventBus":
		return p.createEventBus(params)
	case "DeleteEventBus":
		return p.deleteEventBus(params)
	case "ListEventBuses":
		return p.listEventBuses(params)
	case "PutRule":
		return p.putRule(params)
	case "DeleteRule":
		return p.deleteRule(params)
	case "ListRules":
		return p.listRules(params)
	case "EnableRule":
		return p.enableRule(params)
	case "DisableRule":
		return p.disableRule(params)
	case "PutTargets":
		return p.putTargets(params)
	case "RemoveTargets":
		return p.removeTargets(params)
	case "ListTargetsByRule":
		return p.listTargetsByRule(params)
	case "PutEvents":
		return p.putEvents(params)
	case "DescribeEventBus":
		return p.describeEventBus(params)
	case "DescribeRule":
		return p.describeRule(params)
	// Archive operations
	case "CreateArchive":
		return p.createArchive(params)
	case "DescribeArchive":
		return p.describeArchive(params)
	case "ListArchives":
		return p.listArchives(params)
	case "UpdateArchive":
		return p.updateArchive(params)
	case "DeleteArchive":
		return p.deleteArchive(params)
	// Replay operations
	case "StartReplay":
		return p.startReplay(params)
	case "DescribeReplay":
		return p.describeReplay(params)
	case "ListReplays":
		return p.listReplays(params)
	case "CancelReplay":
		return p.cancelReplay(params)
	// Test
	case "TagResource":
		return p.tagResource(params)
	case "UntagResource":
		return p.untagResource(params)
	case "ListTagsForResource":
		return p.listTagsForResource(params)
	case "TestEventPattern":
		return p.testEventPattern(params)
	default:
		// Fall back to the generic CRUD engine for unimplemented ops.
		return nil, plugin.ErrUnhandledOp
	}
}

func (p *Provider) ListResources(_ context.Context) ([]plugin.Resource, error) {
	buses, err := p.store.ListEventBuses(defaultAccountID)
	if err != nil {
		return nil, err
	}
	resources := make([]plugin.Resource, 0, len(buses))
	for _, b := range buses {
		resources = append(resources, plugin.Resource{Type: "event-bus", ID: b.ARN, Name: b.Name})
	}
	return resources, nil
}

func (p *Provider) createEventBus(params map[string]any) (*plugin.Response, error) {
	name, _ := params["Name"].(string)
	if name == "" {
		return ebError("InvalidParameterException", "Name is required", 400), nil
	}
	var err error
	if source, exists := params["EventSourceName"]; exists {
		sourceName, valid := source.(string)
		if !valid || !partnerSourceNamePattern.MatchString(sourceName) || len(sourceName) > 256 {
			return ebError("InvalidParameterException", "valid EventSourceName is required", 400), nil
		}
		err = p.store.CreatePartnerEventBus(name, sourceName, defaultAccountID)
	} else {
		err = p.store.CreateEventBus(name, defaultAccountID)
	}
	if errors.Is(err, ErrAlreadyExists) {
		return alreadyExists("Event bus " + name), nil
	}
	if err != nil {
		return canonicalError(err)
	}
	return jsonResp(200, map[string]any{"EventBusArn": busARN(name, defaultAccountID)})
}

func (p *Provider) deleteEventBus(params map[string]any) (*plugin.Response, error) {
	name, _ := params["Name"].(string)
	if name == "" {
		return ebError("InvalidParameterException", "Name is required", 400), nil
	}
	if err := p.store.DeleteEventBus(name, defaultAccountID); err != nil {
		return canonicalError(err)
	}
	return jsonResp(200, map[string]any{})
}

func (p *Provider) listEventBuses(_ map[string]any) (*plugin.Response, error) {
	buses, err := p.store.ListEventBuses(defaultAccountID)
	if err != nil {
		return nil, err
	}
	list := make([]map[string]string, 0, len(buses))
	for _, b := range buses {
		list = append(list, map[string]string{"Name": b.Name, "Arn": b.ARN})
	}
	return jsonResp(http.StatusOK, map[string]any{"EventBuses": list})
}

func (p *Provider) putRule(params map[string]any) (*plugin.Response, error) {
	name, _ := params["Name"].(string)
	if name == "" {
		return ebError("InvalidParameterException", "Name is required", http.StatusBadRequest), nil
	}
	busName := eventBusName(params)
	state, _ := params["State"].(string)
	if state == "" {
		state = "ENABLED"
	}
	scheduleExpression, _ := params["ScheduleExpression"].(string)
	eventPattern, _ := params["EventPattern"].(string)
	if eventPattern == "" && scheduleExpression == "" {
		return ebError("ValidationException", "Parameter(s) EventPattern or ScheduleExpression must be specified.", http.StatusBadRequest), nil
	}
	if invalid := invalidPattern(eventPattern); invalid != nil {
		return invalid, nil
	}
	if missing, err := p.checkBus(busName); missing != nil || err != nil {
		return missing, err
	}
	if err := p.store.PutRule(name, busName, defaultAccountID, eventPattern, state, scheduleExpression); err != nil {
		return nil, err
	}
	arn := ruleARN(name, busName, defaultAccountID)
	return jsonResp(http.StatusOK, map[string]any{"RuleArn": arn})
}

func (p *Provider) deleteRule(params map[string]any) (*plugin.Response, error) {
	name, _ := params["Name"].(string)
	busName := eventBusName(params)
	if missing, err := p.checkBus(busName); missing != nil || err != nil {
		return missing, err
	}
	err := p.store.DeleteRule(name, busName, defaultAccountID)
	if err != nil && !errors.Is(err, ErrRuleNotFound) { // AWS answers a repeated call with success
		return nil, err
	}
	return jsonResp(http.StatusOK, map[string]any{})
}

func (p *Provider) listRules(params map[string]any) (*plugin.Response, error) {
	busName := eventBusName(params)
	if missing, err := p.checkBus(busName); missing != nil || err != nil {
		return missing, err
	}
	rules, err := p.store.ListRules(busName, defaultAccountID)
	if err != nil {
		return nil, err
	}
	list := make([]map[string]any, 0, len(rules))
	for _, r := range rules {
		list = append(list, r.description())
	}
	return jsonResp(http.StatusOK, map[string]any{"Rules": list})
}

func (p *Provider) enableRule(params map[string]any) (*plugin.Response, error) {
	name, _ := params["Name"].(string)
	busName := eventBusName(params)
	if missing, err := p.checkRule(name, busName); missing != nil || err != nil {
		return missing, err
	}
	if err := p.store.EnableRule(name, busName, defaultAccountID); err != nil {
		return nil, err
	}
	return jsonResp(http.StatusOK, map[string]any{})
}

func (p *Provider) disableRule(params map[string]any) (*plugin.Response, error) {
	name, _ := params["Name"].(string)
	busName := eventBusName(params)
	if missing, err := p.checkRule(name, busName); missing != nil || err != nil {
		return missing, err
	}
	if err := p.store.DisableRule(name, busName, defaultAccountID); err != nil {
		return nil, err
	}
	return jsonResp(http.StatusOK, map[string]any{})
}

func (p *Provider) putTargets(params map[string]any) (*plugin.Response, error) {
	ruleName, _ := params["Rule"].(string)
	if ruleName == "" {
		return ebError("InvalidParameterException", "Rule is required", http.StatusBadRequest), nil
	}
	busName := eventBusName(params)
	targetsRaw, _ := params["Targets"].([]any)
	targets := make([]Target, 0, len(targetsRaw))
	for _, t := range targetsRaw {
		if m, ok := t.(map[string]any); ok {
			id, _ := m["Id"].(string)
			arn, _ := m["Arn"].(string)
			input, _ := m["Input"].(string)
			inputPath, _ := m["InputPath"].(string)
			sqsParameters, _ := m["SqsParameters"].(map[string]any)
			messageGroupID, _ := sqsParameters["MessageGroupId"].(string)
			target := Target{
				RuleName:       ruleName,
				BusName:        busName,
				TargetID:       id,
				ARN:            arn,
				AccountID:      defaultAccountID,
				Input:          input,
				InputPath:      inputPath,
				MessageGroupID: messageGroupID,
			}
			if raw, err := json.Marshal(m["InputTransformer"]); err != nil || json.Unmarshal(raw, &target.InputTransformer) != nil {
				return ebError("ValidationException", "InputTransformer is not valid for target "+id+".", http.StatusBadRequest), nil
			}
			if reason := target.validateInput(); reason != "" {
				return ebError("ValidationException", reason, http.StatusBadRequest), nil
			}
			targets = append(targets, target)
		}
	}
	if missing, err := p.checkRule(ruleName, busName); missing != nil || err != nil {
		return missing, err
	}
	if err := p.store.PutTargets(ruleName, busName, defaultAccountID, targets); err != nil {
		return nil, err
	}
	return jsonResp(http.StatusOK, map[string]any{"FailedEntryCount": 0, "FailedEntries": []any{}})
}

func (p *Provider) removeTargets(params map[string]any) (*plugin.Response, error) {
	ruleName, _ := params["Rule"].(string)
	busName := eventBusName(params)
	idsRaw, _ := params["Ids"].([]any)
	ids := make([]string, 0, len(idsRaw))
	for _, id := range idsRaw {
		if s, ok := id.(string); ok {
			ids = append(ids, s)
		}
	}
	if missing, err := p.checkRule(ruleName, busName); missing != nil || err != nil {
		return missing, err
	}
	if err := p.store.RemoveTargets(ruleName, busName, defaultAccountID, ids); err != nil {
		return nil, err
	}
	return jsonResp(http.StatusOK, map[string]any{"FailedEntryCount": 0, "FailedEntries": []any{}})
}

func (p *Provider) listTargetsByRule(params map[string]any) (*plugin.Response, error) {
	ruleName, _ := params["Rule"].(string)
	if ruleName == "" {
		return ebError("InvalidParameterException", "Rule is required", http.StatusBadRequest), nil
	}
	busName := eventBusName(params)
	if missing, err := p.checkRule(ruleName, busName); missing != nil || err != nil {
		return missing, err
	}
	targets, err := p.store.ListTargetsByRule(ruleName, busName, defaultAccountID)
	if err != nil {
		return nil, err
	}
	list := make([]map[string]any, 0, len(targets))
	for _, t := range targets {
		item := map[string]any{"Id": t.TargetID, "Arn": t.ARN}
		if t.Input != "" {
			item["Input"] = t.Input
		}
		if t.InputPath != "" {
			item["InputPath"] = t.InputPath
		}
		if t.InputTransformer != nil {
			item["InputTransformer"] = t.InputTransformer
		}
		if t.MessageGroupID != "" {
			item["SqsParameters"] = map[string]string{"MessageGroupId": t.MessageGroupID}
		}
		list = append(list, item)
	}
	return jsonResp(http.StatusOK, map[string]any{"Targets": list})
}

func (p *Provider) describeEventBus(params map[string]any) (*plugin.Response, error) {
	name, _ := params["Name"].(string)
	if name == "" {
		name = "default"
	}
	bus, err := p.store.GetEventBus(name, defaultAccountID)
	if err != nil {
		return canonicalError(err)
	}
	policy, err := p.store.GetBusPolicy(name, defaultAccountID)
	if err != nil {
		return canonicalError(err)
	}
	result := map[string]any{"Name": bus.Name, "Arn": bus.ARN}
	if policy != nil {
		encoded, err := json.Marshal(policy)
		if err != nil {
			return canonicalError(err)
		}
		result["Policy"] = string(encoded)
	}
	return jsonResp(200, result)
}

func (p *Provider) describeRule(params map[string]any) (*plugin.Response, error) {
	name, _ := params["Name"].(string)
	if name == "" {
		return ebError("InvalidParameterException", "Name is required", http.StatusBadRequest), nil
	}
	busName := eventBusName(params)
	if missing, err := p.checkRule(name, busName); missing != nil || err != nil {
		return missing, err
	}
	rule, err := p.store.GetRule(name, busName, defaultAccountID)
	if err != nil {
		return nil, err
	}
	return jsonResp(http.StatusOK, rule.description())
}

// description returns what DescribeRule and ListRules tell about a rule.
func (r Rule) description() map[string]any {
	result := map[string]any{
		"Name":         r.Name,
		"Arn":          ruleARN(r.Name, r.BusName, r.AccountID),
		"State":        r.State,
		"EventBusName": r.BusName,
	}
	if r.EventPattern != "" && r.EventPattern != "null" {
		result["EventPattern"] = r.EventPattern
	}
	if r.ScheduleExpression != "" {
		result["ScheduleExpression"] = r.ScheduleExpression
	}
	return result
}

// checkBus returns the error response for a bus that does not exist, or nil.
func (p *Provider) checkBus(name string) (*plugin.Response, error) {
	_, err := p.store.GetEventBus(name, defaultAccountID)
	if errors.Is(err, ErrBusNotFound) {
		return ebError("ResourceNotFoundException", "Event bus "+name+" does not exist.", http.StatusBadRequest), nil
	}
	return nil, err
}

// checkRule returns the error response for a rule or bus that does not exist, or nil.
func (p *Provider) checkRule(name, busName string) (*plugin.Response, error) {
	if missing, err := p.checkBus(busName); missing != nil || err != nil {
		return missing, err
	}
	_, err := p.store.GetRule(name, busName, defaultAccountID)
	if errors.Is(err, ErrRuleNotFound) {
		return ebError("ResourceNotFoundException", "Rule "+name+" does not exist on EventBus "+busName+".", http.StatusBadRequest), nil
	}
	return nil, err
}

func (p *Provider) putEvents(params map[string]any) (*plugin.Response, error) {
	entries, _ := params["Entries"].([]any)
	if len(entries) < 1 || len(entries) > 10 {
		return ebError("ValidationException", "Entries must contain between 1 and 10 items", http.StatusBadRequest), nil
	}
	failedCount := 0
	resultEntries := make([]map[string]any, 0, len(entries))
	for _, value := range entries {
		e, code, message := newEvent(value)
		if code == "" && p.serverPort > 0 {
			if err := p.enqueueEvent(eventBusName(value.(map[string]any)), e); err != nil {
				slog.Error("EventBridge event not admitted", "error", err)
				code, message = "InternalFailure", "Internal Service Failure"
			}
		}
		if code != "" {
			failedCount++
			resultEntries = append(resultEntries, map[string]any{"ErrorCode": code, "ErrorMessage": message})
			continue
		}
		resultEntries = append(resultEntries, map[string]any{"EventId": e.ID})
	}

	return jsonResp(http.StatusOK, map[string]any{
		"FailedEntryCount": failedCount,
		"Entries":          resultEntries,
	})
}

// dispatchToTarget sends an event to the given target via internal HTTP.
func (p *Provider) dispatchToTarget(t Target, eventJSON []byte) {
	if err := p.deliverTarget(t, eventJSON); err != nil {
		slog.Warn("EventBridge target delivery failed", "target", t.ARN, "error", err)
	}
}
func (p *Provider) deliverTarget(t Target, eventJSON []byte) error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	endpoint := fmt.Sprintf("http://localhost:%d/", p.serverPort)
	contentType := "application/x-amz-json-1.0"
	target := ""
	wantStatus := http.StatusOK
	var body []byte
	parts := strings.Split(t.ARN, ":")
	if len(parts) < 6 || parts[4] != defaultAccountID {
		return fmt.Errorf("invalid or unsupported target ARN")
	}
	switch parts[2] {
	case "sqs":
		message := map[string]any{"QueueUrl": fmt.Sprintf("http://localhost:%d/%s/%s", p.serverPort, parts[4], parts[5]), "MessageBody": string(eventJSON)}
		if t.MessageGroupID != "" {
			message["MessageGroupId"] = t.MessageGroupID
		}
		body, _ = json.Marshal(message)
		target = "AmazonSQS.SendMessage"
	case "sns":
		body = []byte(url.Values{"Action": {"Publish"}, "TopicArn": {t.ARN}, "Message": {string(eventJSON)}}.Encode())
		contentType = "application/x-www-form-urlencoded"
	case "lambda":
		if len(parts) < 7 || parts[5] != "function" {
			return fmt.Errorf("invalid Lambda ARN")
		}
		reference := strings.Join(parts[6:], ":")
		endpoint = fmt.Sprintf("http://localhost:%d/2015-03-31/functions/%s/invocations", p.serverPort, url.PathEscape(reference))
		contentType = "application/json"
		target = "Lambda.Invoke"
		body = eventJSON
	default:
		return fmt.Errorf("unsupported EventBridge target")
	}
	req, err := http.NewRequestWithContext(ctx, "POST", endpoint, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", contentType)
	if target != "" {
		req.Header.Set("X-Amz-Target", target)
	}
	if parts[2] == "sns" {
		// The gateway takes the service from the credential scope.
		req.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=test/20260101/us-east-1/sns/aws4_request")
	}
	if parts[2] == "lambda" {
		req.Header.Set("X-Amz-Invocation-Type", "Event")
		wantStatus = http.StatusAccepted
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != wantStatus {
		return fmt.Errorf("target returned HTTP %d", resp.StatusCode)
	}
	return nil
}

// ──────────────────────────────────────────────
// Archive operations
// ──────────────────────────────────────────────

func (p *Provider) createArchive(params map[string]any) (*plugin.Response, error) {
	archiveName, _ := params["ArchiveName"].(string)
	if archiveName == "" {
		return ebError("InvalidParameterException", "ArchiveName is required", http.StatusBadRequest), nil
	}
	eventSourceARN, _ := params["EventSourceArn"].(string)
	if eventSourceARN == "" {
		return ebError("InvalidParameterException", "EventSourceArn is required", http.StatusBadRequest), nil
	}
	busName := busNameFromARN(eventSourceARN)
	if busName == eventSourceARN {
		return ebError("ValidationException", "Parameter EventSourceArn is not valid. Reason: Must contain an event bus ARN.", http.StatusBadRequest), nil
	}
	description, _ := params["Description"].(string)
	eventPattern, _ := params["EventPattern"].(string)
	if invalid := invalidPattern(eventPattern); invalid != nil {
		return invalid, nil
	}
	if missing, err := p.checkBus(busName); missing != nil || err != nil {
		return missing, err
	}
	var retentionDays int
	if rd, ok := params["RetentionDays"].(float64); ok {
		retentionDays = int(rd)
	}
	a := Archive{
		ArchiveName:    archiveName,
		EventSourceARN: eventSourceARN,
		Description:    description,
		EventPattern:   eventPattern,
		RetentionDays:  retentionDays,
		State:          "ENABLED",
		AccountID:      defaultAccountID,
		CreatedAt:      time.Now().UTC(),
	}
	err := p.store.CreateArchive(a)
	if errors.Is(err, ErrAlreadyExists) {
		return alreadyExists("Archive " + archiveName), nil
	}
	if err != nil {
		return nil, err
	}
	arn := "arn:aws:events:us-east-1:" + defaultAccountID + ":archive/" + archiveName
	return jsonResp(http.StatusOK, map[string]any{
		"ArchiveArn":   arn,
		"State":        a.State,
		"CreationTime": a.CreatedAt.Format(time.RFC3339),
	})
}

func (p *Provider) describeArchive(params map[string]any) (*plugin.Response, error) {
	archiveName, _ := params["ArchiveName"].(string)
	if archiveName == "" {
		return ebError("InvalidParameterException", "ArchiveName is required", http.StatusBadRequest), nil
	}
	a, err := p.store.GetArchive(archiveName, defaultAccountID)
	if err != nil {
		return ebError("ResourceNotFoundException", "archive not found", http.StatusBadRequest), nil
	}
	arn := "arn:aws:events:us-east-1:" + defaultAccountID + ":archive/" + a.ArchiveName
	return jsonResp(http.StatusOK, map[string]any{
		"ArchiveName":    a.ArchiveName,
		"ArchiveArn":     arn,
		"EventSourceArn": a.EventSourceARN,
		"Description":    a.Description,
		"EventPattern":   a.EventPattern,
		"RetentionDays":  a.RetentionDays,
		"State":          a.State,
		"CreationTime":   a.CreatedAt.Format(time.RFC3339),
	})
}

func (p *Provider) listArchives(params map[string]any) (*plugin.Response, error) {
	namePrefix, _ := params["NamePrefix"].(string)
	eventSourceARN, _ := params["EventSourceArn"].(string)
	archives, err := p.store.ListArchives(namePrefix, eventSourceARN, defaultAccountID)
	if err != nil {
		return nil, err
	}
	list := make([]map[string]any, 0, len(archives))
	for _, a := range archives {
		arn := "arn:aws:events:us-east-1:" + defaultAccountID + ":archive/" + a.ArchiveName
		list = append(list, map[string]any{
			"ArchiveName":    a.ArchiveName,
			"ArchiveArn":     arn,
			"EventSourceArn": a.EventSourceARN,
			"State":          a.State,
			"RetentionDays":  a.RetentionDays,
			"CreationTime":   a.CreatedAt.Format(time.RFC3339),
		})
	}
	return jsonResp(http.StatusOK, map[string]any{"Archives": list})
}

func (p *Provider) updateArchive(params map[string]any) (*plugin.Response, error) {
	archiveName, _ := params["ArchiveName"].(string)
	if archiveName == "" {
		return ebError("InvalidParameterException", "ArchiveName is required", http.StatusBadRequest), nil
	}
	// Get current values for fields not provided.
	existing, err := p.store.GetArchive(archiveName, defaultAccountID)
	if err != nil {
		return ebError("ResourceNotFoundException", "archive not found", http.StatusBadRequest), nil
	}
	description := existing.Description
	if d, ok := params["Description"].(string); ok {
		description = d
	}
	eventPattern := existing.EventPattern
	if ep, ok := params["EventPattern"].(string); ok {
		if invalid := invalidPattern(ep); invalid != nil {
			return invalid, nil
		}
		eventPattern = ep
	}
	retentionDays := existing.RetentionDays
	if rd, ok := params["RetentionDays"].(float64); ok {
		retentionDays = int(rd)
	}
	if err := p.store.UpdateArchive(archiveName, defaultAccountID, description, eventPattern, retentionDays); err != nil {
		return nil, err
	}
	arn := "arn:aws:events:us-east-1:" + defaultAccountID + ":archive/" + archiveName
	return jsonResp(http.StatusOK, map[string]any{
		"ArchiveArn": arn,
		"State":      existing.State,
	})
}

func (p *Provider) deleteArchive(params map[string]any) (*plugin.Response, error) {
	archiveName, _ := params["ArchiveName"].(string)
	if archiveName == "" {
		return ebError("InvalidParameterException", "ArchiveName is required", http.StatusBadRequest), nil
	}
	if err := p.store.DeleteArchive(archiveName, defaultAccountID); err != nil {
		return ebError("ResourceNotFoundException", "archive not found", http.StatusBadRequest), nil
	}
	return jsonResp(http.StatusOK, map[string]any{})
}

// ──────────────────────────────────────────────
// Replay operations
// ──────────────────────────────────────────────

func (p *Provider) startReplay(params map[string]any) (*plugin.Response, error) {
	replayName, _ := params["ReplayName"].(string)
	if replayName == "" {
		return ebError("InvalidParameterException", "ReplayName is required", http.StatusBadRequest), nil
	}
	eventSourceARN, _ := params["EventSourceArn"].(string)
	if eventSourceARN == "" {
		return ebError("InvalidParameterException", "EventSourceArn is required", http.StatusBadRequest), nil
	}

	// Extract archive name from EventSourceArn (arn:aws:events:...:archive/NAME).
	archiveName := ""
	if idx := strings.LastIndex(eventSourceARN, "/"); idx >= 0 {
		archiveName = eventSourceARN[idx+1:]
	}

	_, err := p.store.GetArchive(archiveName, defaultAccountID)
	if errors.Is(err, ErrArchiveNotFound) {
		return ebError("ValidationException", "Parameter EventSourceArn is not valid. Reason: Archive "+archiveName+" does not exist.", http.StatusBadRequest), nil
	}
	if err != nil {
		return nil, err
	}

	// Parse destination.
	destinationStr := ""
	if dest, ok := params["Destination"].(map[string]any); ok {
		destinationARN, _ := dest["Arn"].(string)
		if missing, err := p.checkBus(busNameFromARN(destinationARN)); missing != nil || err != nil {
			return missing, err
		}
		destBytes, _ := json.Marshal(dest)
		destinationStr = string(destBytes)
	}

	// Parse timestamps (can be float64 unix seconds from boto3).
	var startTime, endTime *time.Time
	if s, ok := params["EventStartTime"].(float64); ok {
		t := time.Unix(int64(s), 0).UTC()
		startTime = &t
	}
	if e, ok := params["EventEndTime"].(float64); ok {
		t := time.Unix(int64(e), 0).UTC()
		endTime = &t
	}

	r := Replay{
		ReplayName:     replayName,
		ArchiveName:    archiveName,
		EventSourceARN: eventSourceARN,
		Destination:    destinationStr,
		EventStartTime: startTime,
		EventEndTime:   endTime,
		State:          "COMPLETED",
		AccountID:      defaultAccountID,
		CreatedAt:      time.Now().UTC(),
	}
	err = p.store.CreateReplay(r)
	if errors.Is(err, ErrAlreadyExists) {
		return alreadyExists("Replay " + replayName), nil
	}
	if err != nil {
		return nil, err
	}
	arn := "arn:aws:events:us-east-1:" + defaultAccountID + ":replay/" + replayName
	return jsonResp(http.StatusOK, map[string]any{
		"ReplayArn":       arn,
		"State":           r.State,
		"ReplayStartTime": r.CreatedAt.Format(time.RFC3339),
	})
}

func (p *Provider) describeReplay(params map[string]any) (*plugin.Response, error) {
	replayName, _ := params["ReplayName"].(string)
	if replayName == "" {
		return ebError("InvalidParameterException", "ReplayName is required", http.StatusBadRequest), nil
	}
	r, err := p.store.GetReplay(replayName, defaultAccountID)
	if err != nil {
		return ebError("ResourceNotFoundException", "replay not found", http.StatusBadRequest), nil
	}
	arn := "arn:aws:events:us-east-1:" + defaultAccountID + ":replay/" + r.ReplayName
	result := map[string]any{
		"ReplayName":      r.ReplayName,
		"ReplayArn":       arn,
		"EventSourceArn":  r.EventSourceARN,
		"State":           r.State,
		"ReplayStartTime": r.CreatedAt.Format(time.RFC3339),
	}
	var dest map[string]any
	if r.Destination != "" && json.Unmarshal([]byte(r.Destination), &dest) == nil {
		result["Destination"] = dest
	}
	return jsonResp(http.StatusOK, result)
}

func (p *Provider) listReplays(params map[string]any) (*plugin.Response, error) {
	namePrefix, _ := params["NamePrefix"].(string)
	eventSourceARN, _ := params["EventSourceArn"].(string)
	replays, err := p.store.ListReplays(namePrefix, eventSourceARN, defaultAccountID)
	if err != nil {
		return nil, err
	}
	list := make([]map[string]any, 0, len(replays))
	for _, r := range replays {
		arn := "arn:aws:events:us-east-1:" + defaultAccountID + ":replay/" + r.ReplayName
		list = append(list, map[string]any{
			"ReplayName":      r.ReplayName,
			"ReplayArn":       arn,
			"EventSourceArn":  r.EventSourceARN,
			"State":           r.State,
			"ReplayStartTime": r.CreatedAt.Format(time.RFC3339),
		})
	}
	return jsonResp(http.StatusOK, map[string]any{"Replays": list})
}

func (p *Provider) cancelReplay(params map[string]any) (*plugin.Response, error) {
	replayName, _ := params["ReplayName"].(string)
	if replayName == "" {
		return ebError("InvalidParameterException", "ReplayName is required", http.StatusBadRequest), nil
	}
	if err := p.store.CancelReplay(replayName, defaultAccountID); err != nil {
		return ebError("ResourceNotFoundException", "replay not found", http.StatusBadRequest), nil
	}
	arn := "arn:aws:events:us-east-1:" + defaultAccountID + ":replay/" + replayName
	return jsonResp(http.StatusOK, map[string]any{
		"ReplayArn": arn,
		"State":     "CANCELLED",
	})
}

// ──────────────────────────────────────────────
// TestEventPattern
// ──────────────────────────────────────────────

func (p *Provider) testEventPattern(params map[string]any) (*plugin.Response, error) {
	patternStr, _ := params["EventPattern"].(string)
	eventStr, _ := params["Event"].(string)
	if patternStr == "" || eventStr == "" {
		return ebError("InvalidParameterException", "EventPattern and Event are required", http.StatusBadRequest), nil
	}
	if invalid := invalidPattern(patternStr); invalid != nil {
		return invalid, nil
	}
	result, err := matchesEventPattern(patternStr, eventStr)
	if err != nil {
		return ebError("InvalidParameterException", "invalid Event JSON", http.StatusBadRequest), nil
	}
	return jsonResp(http.StatusOK, map[string]any{"Result": result})
}

// invalidPattern returns the error response for a pattern that does not compile. An empty one is absent.
func invalidPattern(pattern string) *plugin.Response {
	if pattern == "" {
		return nil
	}
	if _, err := compileEventPattern(pattern); err != nil {
		return ebError("InvalidEventPatternException", "Event pattern is not valid. Reason: "+err.Error(), http.StatusBadRequest)
	}
	return nil
}

// eventBusName reads EventBusName, which AWS accepts as a name or an ARN.
func eventBusName(params map[string]any) string {
	name, _ := params["EventBusName"].(string)
	if name == "" {
		return "default"
	}
	return busNameFromARN(name)
}

var busARNPrefix = regexp.MustCompile(`^arn:[\w-]+:events:[\w-]+:` + defaultAccountID + `:event-bus/`)

// busNameFromARN returns the name in the ARN of a local bus, in any region, or else the text itself.
func busNameFromARN(arn string) string {
	return strings.TrimPrefix(arn, busARNPrefix.FindString(arn))
}

// --- Tags ---
//
// ponytail: tags are stored against whatever ARN the caller passes; the resource
// is not checked for existence. Validate against the rule/bus tables if a test
// ever depends on ResourceNotFoundException.

func (p *Provider) tagResource(params map[string]any) (*plugin.Response, error) {
	arn, _ := params["ResourceARN"].(string)
	if arn == "" {
		return ebError("ValidationException", "ResourceARN is required", http.StatusBadRequest), nil
	}
	tags := make(map[string]string)
	rawTags, _ := params["Tags"].([]any)
	for _, t := range rawTags {
		m, ok := t.(map[string]any)
		if !ok {
			continue
		}
		if k, _ := m["Key"].(string); k != "" {
			v, _ := m["Value"].(string)
			tags[k] = v
		}
	}
	if err := p.store.tags.AddTags(arn, tags); err != nil {
		return nil, err
	}
	return jsonResp(http.StatusOK, map[string]any{})
}

func (p *Provider) untagResource(params map[string]any) (*plugin.Response, error) {
	arn, _ := params["ResourceARN"].(string)
	if arn == "" {
		return ebError("ValidationException", "ResourceARN is required", http.StatusBadRequest), nil
	}
	rawKeys, _ := params["TagKeys"].([]any)
	keys := make([]string, 0, len(rawKeys))
	for _, k := range rawKeys {
		if s, ok := k.(string); ok && s != "" {
			keys = append(keys, s)
		}
	}
	if err := p.store.tags.RemoveTags(arn, keys); err != nil {
		return nil, err
	}
	return jsonResp(http.StatusOK, map[string]any{})
}

func (p *Provider) listTagsForResource(params map[string]any) (*plugin.Response, error) {
	arn, _ := params["ResourceARN"].(string)
	if arn == "" {
		return ebError("ValidationException", "ResourceARN is required", http.StatusBadRequest), nil
	}
	tags, err := p.store.tags.ListTags(arn)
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
		list = append(list, map[string]any{"Key": name, "Value": tags[name]})
	}
	return jsonResp(http.StatusOK, map[string]any{"Tags": list})
}

func alreadyExists(resource string) *plugin.Response {
	return ebError("ResourceAlreadyExistsException", resource+" already exists.", http.StatusBadRequest)
}

func ebError(code, message string, status int) *plugin.Response {
	body, _ := json.Marshal(map[string]any{"__type": code, "message": message})
	return &plugin.Response{StatusCode: status, ContentType: "application/x-amz-json-1.1", Body: body}
}

func jsonResp(status int, v any) (*plugin.Response, error) {
	body, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	return &plugin.Response{StatusCode: status, ContentType: "application/x-amz-json-1.1", Body: body}, nil
}

func init() {
	plugin.DefaultRegistry.Register("eventbridge", func() plugin.ServicePlugin {
		return &Provider{}
	})
}
