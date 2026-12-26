// SPDX-License-Identifier: Apache-2.0

// internal/services/cloudwatchlogs/provider.go
package cloudwatchlogs

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/skyoo2003/devcloud/internal/plugin"
	"github.com/skyoo2003/devcloud/internal/shared"
)

const defaultAccountID = plugin.DefaultAccountID

type Provider struct {
	store      *LogsStore
	serverPort int
}

func (p *Provider) ServiceID() string             { return "cloudwatchlogs" }
func (p *Provider) ServiceName() string           { return "Logs" }
func (p *Provider) Protocol() plugin.ProtocolType { return plugin.ProtocolJSON11 }

func (p *Provider) Init(cfg plugin.PluginConfig) error {
	dataDir := cfg.DataDir
	if dataDir == "" {
		dataDir = "."
	}
	if port, ok := cfg.Options["server_port"].(int); ok {
		p.serverPort = port
	}
	var err error
	p.store, err = NewLogsStore(filepath.Join(dataDir, "cloudwatchlogs"))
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
		return cwlError("InvalidParameterException", "failed to read body", http.StatusBadRequest), nil
	}
	var params map[string]any
	if len(body) > 0 {
		if err := json.Unmarshal(body, &params); err != nil {
			return cwlError("InvalidParameterException", "invalid JSON", http.StatusBadRequest), nil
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
	case "CreateLogGroup":
		return p.createLogGroup(params)
	case "DeleteLogGroup":
		return p.deleteLogGroup(params)
	case "DescribeLogGroups":
		return p.describeLogGroups(params)
	case "CreateLogStream":
		return p.createLogStream(params)
	case "DeleteLogStream":
		return p.deleteLogStream(params)
	case "DescribeLogStreams":
		return p.describeLogStreams(params)
	case "PutLogEvents":
		return p.putLogEvents(params)
	case "GetLogEvents":
		return p.getLogEvents(params)
	case "FilterLogEvents":
		return p.filterLogEvents(params)
	// Retention
	case "PutRetentionPolicy":
		return p.putRetentionPolicy(params)
	case "DeleteRetentionPolicy":
		return p.deleteRetentionPolicy(params)
	// Metric Filters
	case "PutMetricFilter":
		return p.putMetricFilter(params)
	case "DeleteMetricFilter":
		return p.deleteMetricFilter(params)
	case "DescribeMetricFilters":
		return p.describeMetricFilters(params)
	// Subscription Filters
	case "PutSubscriptionFilter":
		return p.putSubscriptionFilter(params)
	case "DeleteSubscriptionFilter":
		return p.deleteSubscriptionFilter(params)
	case "DescribeSubscriptionFilters":
		return p.describeSubscriptionFilters(params)
	// Tags (new and deprecated APIs)
	case "TagLogGroup", "TagResource":
		return p.tagResource(params)
	case "UntagLogGroup", "UntagResource":
		return p.untagResource(params)
	case "ListTagsLogGroup", "ListTagsForResource":
		return p.listTagsForResource(params)
	default:
		// Fall back to the generic CRUD engine for unimplemented ops.
		return nil, plugin.ErrUnhandledOp
	}
}

func (p *Provider) ListResources(_ context.Context) ([]plugin.Resource, error) {
	groups, err := p.store.DescribeLogGroups(defaultAccountID, "")
	if err != nil {
		return nil, err
	}
	resources := make([]plugin.Resource, 0, len(groups))
	for _, g := range groups {
		resources = append(resources, plugin.Resource{Type: "log-group", ID: g.Name, Name: g.Name})
	}
	return resources, nil
}

func (p *Provider) createLogGroup(params map[string]any) (*plugin.Response, error) {
	name, _ := params["logGroupName"].(string)
	if name == "" {
		return cwlError("InvalidParameterException", "logGroupName is required", http.StatusBadRequest), nil
	}
	if err := p.store.CreateLogGroup(name, defaultAccountID); err != nil {
		return storeError(err)
	}
	if err := p.store.TagLogGroup(name, defaultAccountID, tagParams(params)); err != nil {
		return nil, err
	}
	return jsonResp(http.StatusOK, map[string]any{})
}

func tagParams(params map[string]any) map[string]string {
	raw, _ := params["tags"].(map[string]any)
	tags := make(map[string]string, len(raw))
	for k, v := range raw {
		if s, ok := v.(string); ok {
			tags[k] = s
		}
	}
	return tags
}

func (p *Provider) deleteLogGroup(params map[string]any) (*plugin.Response, error) {
	name, _ := params["logGroupName"].(string)
	if name == "" {
		return cwlError("InvalidParameterException", "logGroupName is required", http.StatusBadRequest), nil
	}
	if err := p.store.DeleteLogGroup(name, defaultAccountID); err != nil {
		return storeError(err)
	}
	return jsonResp(http.StatusOK, map[string]any{})
}

func (p *Provider) describeLogGroups(params map[string]any) (*plugin.Response, error) {
	prefix, _ := params["logGroupNamePrefix"].(string)
	groups, err := p.store.DescribeLogGroups(defaultAccountID, prefix)
	if err != nil {
		return nil, err
	}
	list := make([]map[string]any, 0, len(groups))
	for _, g := range groups {
		arn := fmt.Sprintf("arn:aws:logs:%s:%s:log-group:%s", shared.DefaultRegion, defaultAccountID, g.Name)
		item := map[string]any{
			"logGroupName": g.Name,
			"creationTime": g.CreatedAt.UnixMilli(),
			"arn":          arn + ":*",
			"logGroupArn":  arn,
		}
		if g.RetentionDays > 0 {
			item["retentionInDays"] = g.RetentionDays
		}
		list = append(list, item)
	}
	return jsonResp(http.StatusOK, map[string]any{"logGroups": list})
}

func (p *Provider) createLogStream(params map[string]any) (*plugin.Response, error) {
	groupName, _ := params["logGroupName"].(string)
	streamName, _ := params["logStreamName"].(string)
	if groupName == "" || streamName == "" {
		return cwlError("InvalidParameterException", "logGroupName and logStreamName are required", http.StatusBadRequest), nil
	}
	if err := p.store.CreateLogStream(groupName, streamName, defaultAccountID); err != nil {
		return storeError(err)
	}
	return jsonResp(http.StatusOK, map[string]any{})
}

func (p *Provider) deleteLogStream(params map[string]any) (*plugin.Response, error) {
	groupName, _ := params["logGroupName"].(string)
	streamName, _ := params["logStreamName"].(string)
	if groupName == "" || streamName == "" {
		return cwlError("InvalidParameterException", "logGroupName and logStreamName are required", http.StatusBadRequest), nil
	}
	if err := p.store.DeleteLogStream(groupName, streamName, defaultAccountID); err != nil {
		return storeError(err)
	}
	return jsonResp(http.StatusOK, map[string]any{})
}

func (p *Provider) describeLogStreams(params map[string]any) (*plugin.Response, error) {
	groupName, _ := params["logGroupName"].(string)
	if groupName == "" {
		return cwlError("InvalidParameterException", "logGroupName is required", http.StatusBadRequest), nil
	}
	streams, err := p.store.DescribeLogStreams(groupName, defaultAccountID)
	if err != nil {
		return storeError(err)
	}
	prefix, _ := params["logStreamNamePrefix"].(string)
	list := make([]map[string]any, 0, len(streams))
	for _, s := range streams {
		if !strings.HasPrefix(s.StreamName, prefix) {
			continue
		}
		list = append(list, map[string]any{
			"logStreamName":       s.StreamName,
			"firstEventTimestamp": s.FirstEventTS,
			"lastEventTimestamp":  s.LastEventTS,
		})
	}
	return jsonResp(http.StatusOK, map[string]any{"logStreams": list})
}

func (p *Provider) putLogEvents(params map[string]any) (*plugin.Response, error) {
	groupName, _ := params["logGroupName"].(string)
	streamName, _ := params["logStreamName"].(string)
	eventsRaw, _ := params["logEvents"].([]any)
	if groupName == "" || streamName == "" {
		return cwlError("InvalidParameterException", "logGroupName and logStreamName are required", http.StatusBadRequest), nil
	}
	if err := p.store.CheckLogStream(groupName, streamName, defaultAccountID); err != nil {
		return storeError(err)
	}

	events := make([]InputLogEvent, 0, len(eventsRaw))
	for _, e := range eventsRaw {
		if m, ok := e.(map[string]any); ok {
			var ts int64
			if t, ok := m["timestamp"].(float64); ok {
				ts = int64(t)
			}
			msg, _ := m["message"].(string)
			events = append(events, InputLogEvent{Timestamp: ts, Message: msg})
		}
	}
	if err := p.store.PutLogEvents(groupName, streamName, defaultAccountID, events); err != nil {
		return nil, err
	}

	// Async integrations: metric filters and subscription filters.
	if p.serverPort > 0 && len(events) > 0 {
		go p.dispatchMetricFilters(groupName, events)
		go p.dispatchSubscriptionFilters(groupName, streamName, events)
	}

	return jsonResp(http.StatusOK, map[string]any{"nextSequenceToken": "1"})
}

// eventQuery reads the parameters that GetLogEvents and FilterLogEvents share.
func eventQuery(params map[string]any) (EventQuery, error) {
	group, _ := params["logGroupName"].(string)
	if identifier, _ := params["logGroupIdentifier"].(string); identifier != "" {
		if group != "" {
			return EventQuery{}, errors.New("logGroupName and logGroupIdentifier cannot both be given")
		}
		group = identifier
		if strings.HasPrefix(identifier, "arn:") {
			group = logGroupNameFromARN(identifier)
		}
	}
	if group == "" {
		return EventQuery{}, errors.New("logGroupName is required")
	}
	q := EventQuery{GroupName: group, AccountID: defaultAccountID, Limit: 10000}
	start, _ := params["startTime"].(float64)
	end, _ := params["endTime"].(float64)
	q.Start, q.End = int64(start), int64(end)
	if limit, ok := params["limit"].(float64); ok {
		bound := ""
		if limit < 1 {
			bound = "greater than or equal to 1"
		} else if limit > 10000 {
			bound = "less than or equal to 10000"
		}
		if bound != "" {
			return q, errors.New("1 validation error detected: Value at 'limit' failed to satisfy constraint: Member must have value " + bound)
		}
		q.Limit = int(limit)
	}
	token, _ := params["nextToken"].(string)
	if token == "" {
		return q, nil
	}
	parts := pageToken.FindStringSubmatch(token)
	if parts == nil {
		return q, errors.New("The specified nextToken is invalid.") //nolint:staticcheck // the message AWS gives
	}
	q.Backward = parts[1] == "b"
	q.From = &position{}
	q.From.timestamp, _ = strconv.ParseInt(parts[2], 10, 64)
	q.From.id, _ = strconv.ParseInt(parts[3], 10, 64)
	return q, nil
}

// pageToken is a direction and a position, in the form of the tokens of AWS.
var pageToken = regexp.MustCompile(`^([fb])/(\d{28})(\d{28})/s$`)

func formatToken(direction string, at position) string {
	return fmt.Sprintf("%s/%028d%028d/s", direction, at.timestamp, at.id)
}

func (p *Provider) getLogEvents(params map[string]any) (*plugin.Response, error) {
	q, err := eventQuery(params)
	if err != nil {
		return cwlError("InvalidParameterException", err.Error(), http.StatusBadRequest), nil
	}
	streamName, _ := params["logStreamName"].(string)
	if streamName == "" {
		return cwlError("InvalidParameterException", "logStreamName is required", http.StatusBadRequest), nil
	}
	if err := p.store.CheckLogStream(q.GroupName, streamName, defaultAccountID); err != nil {
		return storeError(err)
	}
	q.Streams = []string{streamName}
	if q.End > 0 {
		q.End-- // exclusive here, but not in FilterLogEvents
	}
	if q.From == nil {
		fromHead, _ := params["startFromHead"].(bool)
		q.Backward = !fromHead
	}
	events, err := p.store.QueryEvents(q)
	if err != nil {
		return nil, err
	}
	if q.Backward {
		slices.Reverse(events) // a page is always in the order of time
	}
	// An empty page returns the position it was asked for, which ends pagination.
	var first, last position
	if len(events) > 0 {
		first, last = events[0].before(), events[len(events)-1].after()
	} else if q.From != nil {
		first, last = *q.From, *q.From
	}
	return jsonResp(http.StatusOK, map[string]any{
		"events":            eventsToMap(events),
		"nextForwardToken":  formatToken("f", last),
		"nextBackwardToken": formatToken("b", first),
	})
}

func (p *Provider) filterLogEvents(params map[string]any) (*plugin.Response, error) {
	q, err := eventQuery(params)
	if err == nil {
		filterPattern, _ := params["filterPattern"].(string)
		q.Match, err = compilePattern(filterPattern)
	}
	if err != nil {
		return cwlError("InvalidParameterException", err.Error(), http.StatusBadRequest), nil
	}
	if err := p.store.CheckLogGroup(q.GroupName, defaultAccountID); err != nil {
		return storeError(err)
	}
	q.StreamPrefix, _ = params["logStreamNamePrefix"].(string)
	names, _ := params["logStreamNames"].([]any)
	if len(names) > 0 && q.StreamPrefix != "" {
		return cwlError("InvalidParameterException", "Cannot call FilterLogEvents with both logStreamNames and logStreamNamePrefix", http.StatusBadRequest), nil
	}
	for _, n := range names {
		name, _ := n.(string)
		if err := p.store.CheckLogStream(q.GroupName, name, defaultAccountID); err != nil {
			return storeError(err)
		}
		q.Streams = append(q.Streams, name)
	}
	if fromHead, given := params["startFromHead"].(bool); given && q.From == nil {
		q.Backward = !fromHead
	}
	events, err := p.store.QueryEvents(q)
	if err != nil {
		return nil, err
	}
	list := eventsToMap(events)
	for i, e := range events {
		list[i]["logStreamName"] = e.StreamName
	}
	out := map[string]any{"events": list, "searchedLogStreams": []any{}}
	if len(events) == q.Limit { // there may be more; the last page has no token
		last := events[len(events)-1]
		if q.Backward {
			out["nextToken"] = formatToken("b", last.before())
		} else {
			out["nextToken"] = formatToken("f", last.after())
		}
	}
	return jsonResp(http.StatusOK, out)
}

// ── Retention ─────────────────────────────────────────────────────────────────

func (p *Provider) putRetentionPolicy(params map[string]any) (*plugin.Response, error) {
	logGroupName, _ := params["logGroupName"].(string)
	if logGroupName == "" {
		return cwlError("InvalidParameterException", "logGroupName is required", http.StatusBadRequest), nil
	}
	days, ok := params["retentionInDays"].(float64)
	if !ok {
		return cwlError("InvalidParameterException", "retentionInDays is required", http.StatusBadRequest), nil
	}
	if err := p.store.PutRetentionPolicy(logGroupName, defaultAccountID, int(days)); err != nil {
		return storeError(err)
	}
	return jsonResp(http.StatusOK, map[string]any{})
}

func (p *Provider) deleteRetentionPolicy(params map[string]any) (*plugin.Response, error) {
	logGroupName, _ := params["logGroupName"].(string)
	if logGroupName == "" {
		return cwlError("InvalidParameterException", "logGroupName is required", http.StatusBadRequest), nil
	}
	if err := p.store.DeleteRetentionPolicy(logGroupName, defaultAccountID); err != nil {
		return storeError(err)
	}
	return jsonResp(http.StatusOK, map[string]any{})
}

// ── Metric Filters ────────────────────────────────────────────────────────────

func (p *Provider) putMetricFilter(params map[string]any) (*plugin.Response, error) {
	filterName, _ := params["filterName"].(string)
	logGroupName, _ := params["logGroupName"].(string)
	filterPattern, _ := params["filterPattern"].(string)
	if filterName == "" || logGroupName == "" {
		return cwlError("InvalidParameterException", "filterName and logGroupName are required", http.StatusBadRequest), nil
	}
	transformsRaw, _ := params["metricTransformations"].([]any)
	if len(transformsRaw) == 0 {
		return cwlError("InvalidParameterException", "metricTransformations is required", http.StatusBadRequest), nil
	}
	t0, _ := transformsRaw[0].(map[string]any)
	metricName, _ := t0["metricName"].(string)
	metricNamespace, _ := t0["metricNamespace"].(string)
	metricValue, _ := t0["metricValue"].(string)
	var defaultValue *float64
	if dv, ok := t0["defaultValue"].(float64); ok {
		defaultValue = &dv
	}

	f := MetricFilter{
		FilterName:      filterName,
		LogGroupName:    logGroupName,
		AccountID:       defaultAccountID,
		FilterPattern:   filterPattern,
		MetricName:      metricName,
		MetricNamespace: metricNamespace,
		MetricValue:     metricValue,
		DefaultValue:    defaultValue,
		CreatedAt:       time.Now(),
	}
	if _, err := compilePattern(filterPattern); err != nil {
		return cwlError("InvalidParameterException", err.Error(), http.StatusBadRequest), nil
	}
	if err := p.store.CheckLogGroup(logGroupName, defaultAccountID); err != nil {
		return storeError(err)
	}
	if err := p.store.PutMetricFilter(f); err != nil {
		return nil, err
	}
	return jsonResp(http.StatusOK, map[string]any{})
}

func (p *Provider) deleteMetricFilter(params map[string]any) (*plugin.Response, error) {
	filterName, _ := params["filterName"].(string)
	logGroupName, _ := params["logGroupName"].(string)
	if filterName == "" || logGroupName == "" {
		return cwlError("InvalidParameterException", "filterName and logGroupName are required", http.StatusBadRequest), nil
	}
	if err := p.store.DeleteMetricFilter(filterName, logGroupName, defaultAccountID); err != nil {
		return nil, err
	}
	return jsonResp(http.StatusOK, map[string]any{})
}

func (p *Provider) describeMetricFilters(params map[string]any) (*plugin.Response, error) {
	logGroupName, _ := params["logGroupName"].(string)
	filterNamePrefix, _ := params["filterNamePrefix"].(string)
	filters, err := p.store.DescribeMetricFilters(defaultAccountID, logGroupName, filterNamePrefix)
	if err != nil {
		return nil, err
	}
	list := make([]map[string]any, 0, len(filters))
	for _, f := range filters {
		transform := map[string]any{
			"metricName":      f.MetricName,
			"metricNamespace": f.MetricNamespace,
			"metricValue":     f.MetricValue,
		}
		if f.DefaultValue != nil {
			transform["defaultValue"] = *f.DefaultValue
		}
		list = append(list, map[string]any{
			"filterName":            f.FilterName,
			"logGroupName":          f.LogGroupName,
			"filterPattern":         f.FilterPattern,
			"metricTransformations": []any{transform},
			"creationTime":          f.CreatedAt.UnixMilli(),
		})
	}
	return jsonResp(http.StatusOK, map[string]any{"metricFilters": list})
}

// ── Subscription Filters ──────────────────────────────────────────────────────

func (p *Provider) putSubscriptionFilter(params map[string]any) (*plugin.Response, error) {
	filterName, _ := params["filterName"].(string)
	logGroupName, _ := params["logGroupName"].(string)
	filterPattern, _ := params["filterPattern"].(string)
	destinationARN, _ := params["destinationArn"].(string)
	if filterName == "" || logGroupName == "" || destinationARN == "" {
		return cwlError("InvalidParameterException", "filterName, logGroupName, and destinationArn are required", http.StatusBadRequest), nil
	}
	roleARN, _ := params["roleArn"].(string)
	distribution, _ := params["distribution"].(string)

	f := SubscriptionFilter{
		FilterName:     filterName,
		LogGroupName:   logGroupName,
		AccountID:      defaultAccountID,
		FilterPattern:  filterPattern,
		DestinationARN: destinationARN,
		RoleARN:        roleARN,
		Distribution:   distribution,
		CreatedAt:      time.Now(),
	}
	if _, err := compilePattern(filterPattern); err != nil {
		return cwlError("InvalidParameterException", err.Error(), http.StatusBadRequest), nil
	}
	if err := p.store.CheckLogGroup(logGroupName, defaultAccountID); err != nil {
		return storeError(err)
	}
	if err := p.store.PutSubscriptionFilter(f); err != nil {
		return nil, err
	}
	return jsonResp(http.StatusOK, map[string]any{})
}

func (p *Provider) deleteSubscriptionFilter(params map[string]any) (*plugin.Response, error) {
	filterName, _ := params["filterName"].(string)
	logGroupName, _ := params["logGroupName"].(string)
	if filterName == "" || logGroupName == "" {
		return cwlError("InvalidParameterException", "filterName and logGroupName are required", http.StatusBadRequest), nil
	}
	if err := p.store.DeleteSubscriptionFilter(filterName, logGroupName, defaultAccountID); err != nil {
		return nil, err
	}
	return jsonResp(http.StatusOK, map[string]any{})
}

func (p *Provider) describeSubscriptionFilters(params map[string]any) (*plugin.Response, error) {
	logGroupName, _ := params["logGroupName"].(string)
	if logGroupName == "" {
		return cwlError("InvalidParameterException", "logGroupName is required", http.StatusBadRequest), nil
	}
	filters, err := p.store.DescribeSubscriptionFilters(defaultAccountID, logGroupName)
	if err != nil {
		return nil, err
	}
	list := make([]map[string]any, 0, len(filters))
	for _, f := range filters {
		list = append(list, map[string]any{
			"filterName":     f.FilterName,
			"logGroupName":   f.LogGroupName,
			"filterPattern":  f.FilterPattern,
			"destinationArn": f.DestinationARN,
			"roleArn":        f.RoleARN,
			"distribution":   f.Distribution,
			"creationTime":   f.CreatedAt.UnixMilli(),
		})
	}
	return jsonResp(http.StatusOK, map[string]any{"subscriptionFilters": list})
}

// ── Tags ──────────────────────────────────────────────────────────────────────

// logGroupNameFromARN extracts the log group name from an ARN like:
// arn:aws:logs:us-east-1:000000000000:log-group:my-group:*
func logGroupNameFromARN(arn string) string {
	// Try arn:aws:logs:region:account:log-group:NAME or :NAME:*
	parts := strings.Split(arn, ":")
	// parts: [arn, aws, logs, region, account, log-group, name, ...]
	if len(parts) >= 7 && parts[5] == "log-group" {
		return parts[6]
	}
	return ""
}

func (p *Provider) tagResource(params map[string]any) (*plugin.Response, error) {
	// Support both TagLogGroup (logGroupName + tags) and TagResource (resourceArn + tags)
	logGroupName, _ := params["logGroupName"].(string)
	if logGroupName == "" {
		arn, _ := params["resourceArn"].(string)
		logGroupName = logGroupNameFromARN(arn)
	}
	if logGroupName == "" {
		return cwlError("InvalidParameterException", "logGroupName or resourceArn is required", http.StatusBadRequest), nil
	}
	if err := p.store.TagLogGroup(logGroupName, defaultAccountID, tagParams(params)); err != nil {
		return nil, err
	}
	return jsonResp(http.StatusOK, map[string]any{})
}

func (p *Provider) untagResource(params map[string]any) (*plugin.Response, error) {
	logGroupName, _ := params["logGroupName"].(string)
	if logGroupName == "" {
		arn, _ := params["resourceArn"].(string)
		logGroupName = logGroupNameFromARN(arn)
	}
	if logGroupName == "" {
		return cwlError("InvalidParameterException", "logGroupName or resourceArn is required", http.StatusBadRequest), nil
	}

	// UntagLogGroup uses "tags" (list), UntagResource uses "tagKeys" (list)
	var tagKeys []string
	if raw, ok := params["tagKeys"].([]any); ok {
		for _, k := range raw {
			if s, ok := k.(string); ok {
				tagKeys = append(tagKeys, s)
			}
		}
	} else if raw, ok := params["tags"].([]any); ok {
		for _, k := range raw {
			if s, ok := k.(string); ok {
				tagKeys = append(tagKeys, s)
			}
		}
	}

	if err := p.store.UntagLogGroup(logGroupName, defaultAccountID, tagKeys); err != nil {
		return nil, err
	}
	return jsonResp(http.StatusOK, map[string]any{})
}

func (p *Provider) listTagsForResource(params map[string]any) (*plugin.Response, error) {
	logGroupName, _ := params["logGroupName"].(string)
	if logGroupName == "" {
		arn, _ := params["resourceArn"].(string)
		logGroupName = logGroupNameFromARN(arn)
	}
	if logGroupName == "" {
		return cwlError("InvalidParameterException", "logGroupName or resourceArn is required", http.StatusBadRequest), nil
	}
	tags, err := p.store.ListTagsForLogGroup(logGroupName, defaultAccountID)
	if err != nil {
		return nil, err
	}
	return jsonResp(http.StatusOK, map[string]any{"tags": tags})
}

// ── Integration: Metric Filters → CloudWatch ──────────────────────────────────

func (p *Provider) dispatchMetricFilters(logGroupName string, events []InputLogEvent) {
	filters, err := p.store.GetMetricFiltersForGroup(logGroupName, defaultAccountID)
	if err != nil || len(filters) == 0 {
		return
	}
	for _, f := range filters {
		// PutMetricData takes up to 1,000 values.
		for matched := range slices.Chunk(matchingEvents(f.FilterPattern, events), 1000) {
			p.putCloudWatchMetric(f.MetricNamespace, f.MetricName, f.MetricValue, len(matched))
		}
	}
}

// matchingEvents returns the events that match a stored filter pattern.
func matchingEvents(filterPattern string, events []InputLogEvent) []InputLogEvent {
	matches, err := compilePattern(filterPattern)
	if err != nil {
		// Stored up to v1.8.0, which searched for the text of any pattern.
		matches = func(message string) bool { return strings.Contains(message, filterPattern) }
	}
	var matched []InputLogEvent
	for _, e := range events {
		if matches(e.Message) {
			matched = append(matched, e)
		}
	}
	return matched
}

// putCloudWatchMetric counts each matching event, as AWS does.
func (p *Provider) putCloudWatchMetric(namespace, metricName, metricValue string, count int) {
	url := fmt.Sprintf("http://localhost:%d/", p.serverPort)
	datum := map[string]any{
		"MetricName": metricName,
		"Value":      metricValue,
		"Unit":       "Count",
	}
	payload := map[string]any{
		"Namespace":  namespace,
		"MetricData": slices.Repeat([]any{datum}, count),
	}
	body, _ := json.Marshal(payload)
	req, err := http.NewRequest("POST", url, bytes.NewReader(body))
	if err != nil {
		return
	}
	req.Header.Set("Content-Type", "application/x-amz-json-1.1")
	req.Header.Set("X-Amz-Target", "GraniteServiceVersion20100801.PutMetricData")
	deliver(req)
}

var deliveryClient = &http.Client{Timeout: 30 * time.Second}

// deliver sends a filter match to another DevCloud service.
func deliver(req *http.Request) {
	resp, err := deliveryClient.Do(req)
	if err != nil {
		slog.Warn("cloudwatchlogs: filter delivery failed", "path", req.URL.Path, "error", err)
		return
	}
	_, _ = io.Copy(io.Discard, resp.Body) // the connection is reused only after a full read
	_ = resp.Body.Close()
	if resp.StatusCode >= 300 {
		slog.Warn("cloudwatchlogs: filter delivery failed", "path", req.URL.Path, "status", resp.StatusCode)
	}
}

// ── Integration: Subscription Filters → Lambda ────────────────────────────────

func (p *Provider) dispatchSubscriptionFilters(logGroupName, streamName string, events []InputLogEvent) {
	filters, err := p.store.GetSubscriptionFiltersForGroup(logGroupName, defaultAccountID)
	if err != nil || len(filters) == 0 {
		return
	}
	for _, f := range filters {
		matchedEvents := matchingEvents(f.FilterPattern, events)
		if len(matchedEvents) == 0 {
			continue
		}
		if strings.HasPrefix(f.DestinationARN, "arn:aws:lambda:") {
			go p.invokeLambdaSubscription(f, logGroupName, streamName, matchedEvents)
		}
	}
}

func (p *Provider) invokeLambdaSubscription(f SubscriptionFilter, logGroupName, streamName string, events []InputLogEvent) {
	logEventsPayload := make([]map[string]any, 0, len(events))
	for _, e := range events {
		logEventsPayload = append(logEventsPayload, map[string]any{
			"id":        fmt.Sprintf("%d", e.Timestamp),
			"timestamp": e.Timestamp,
			"message":   e.Message,
		})
	}
	payload := map[string]any{
		"messageType":         "DATA_MESSAGE",
		"owner":               defaultAccountID,
		"logGroup":            logGroupName,
		"logStream":           streamName,
		"subscriptionFilters": []string{f.FilterName},
		"logEvents":           logEventsPayload,
	}

	payloadJSON, err := json.Marshal(payload)
	if err != nil {
		return
	}

	// Gzip + base64 encode per AWS standard.
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	_, _ = gz.Write(payloadJSON)
	_ = gz.Close()
	encoded := base64.StdEncoding.EncodeToString(buf.Bytes())

	lambdaPayload, _ := json.Marshal(map[string]any{
		"awslogs": map[string]any{
			"data": encoded,
		},
	})

	// Extract function name from ARN: arn:aws:lambda:region:account:function:NAME
	parts := strings.Split(f.DestinationARN, ":")
	if len(parts) < 7 {
		return
	}
	funcName := parts[len(parts)-1]
	url := fmt.Sprintf("http://localhost:%d/2015-03-31/functions/%s/invocations", p.serverPort, funcName)

	req, err := http.NewRequest("POST", url, bytes.NewReader(lambdaPayload))
	if err != nil {
		return
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Amz-Invocation-Type", "Event")
	deliver(req)
}

// ── Helpers ───────────────────────────────────────────────────────────────────

func eventsToMap(events []LogEvent) []map[string]any {
	list := make([]map[string]any, 0, len(events))
	for _, e := range events {
		list = append(list, map[string]any{
			"timestamp":     e.Timestamp,
			"message":       e.Message,
			"ingestionTime": e.IngestionTime,
			"eventId":       fmt.Sprintf("%056d", e.ID),
		})
	}
	return list
}

// storeError answers with the AWS error for a missing or existing resource.
func storeError(err error) (*plugin.Response, error) {
	switch {
	case errors.Is(err, ErrLogGroupNotFound), errors.Is(err, ErrLogStreamNotFound):
		return cwlError("ResourceNotFoundException", err.Error(), http.StatusBadRequest), nil
	case errors.Is(err, ErrLogGroupExists), errors.Is(err, ErrLogStreamExists):
		return cwlError("ResourceAlreadyExistsException", err.Error(), http.StatusBadRequest), nil
	}
	return nil, err
}

func cwlError(code, message string, status int) *plugin.Response {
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
	plugin.DefaultRegistry.Register("cloudwatchlogs", func() plugin.ServicePlugin {
		return &Provider{}
	})
}
