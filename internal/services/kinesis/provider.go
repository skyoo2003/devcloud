// SPDX-License-Identifier: Apache-2.0

// internal/services/kinesis/provider.go
package kinesis

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/skyoo2003/devcloud/internal/plugin"
	"github.com/skyoo2003/devcloud/internal/shared"
	"github.com/skyoo2003/devcloud/internal/storage/sqlite"
)

type Provider struct {
	store *Store
}

func (p *Provider) ServiceID() string             { return "kinesis" }
func (p *Provider) ServiceName() string           { return "Kinesis_20131202" }
func (p *Provider) Protocol() plugin.ProtocolType { return plugin.ProtocolJSON11 }

func (p *Provider) Init(cfg plugin.PluginConfig) error {
	dataDir := cfg.DataDir
	if dataDir == "" {
		dataDir = "."
	}
	var err error
	p.store, err = NewStore(filepath.Join(dataDir, "kinesis"))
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
		return jsonErr("SerializationException", "failed to read body", http.StatusBadRequest), nil
	}
	var params map[string]any
	if len(body) > 0 {
		if err := json.Unmarshal(body, &params); err != nil {
			return jsonErr("SerializationException", "invalid JSON", http.StatusBadRequest), nil
		}
	} else {
		params = map[string]any{}
	}

	action := op
	if action == "" {
		target := req.Header.Get("X-Amz-Target")
		if idx := strings.LastIndex(target, "."); idx >= 0 {
			action = target[idx+1:]
		}
	}

	switch action {
	// Stream CRUD
	case "CreateStream":
		return p.createStream(params)
	case "DeleteStream":
		return p.deleteStream(params)
	case "DescribeStream":
		return p.describeStream(params)
	case "DescribeStreamSummary":
		return p.describeStreamSummary(params)
	case "ListStreams":
		return p.listStreams(params)

	// Record operations
	case "PutRecord":
		return p.putRecord(params)
	case "PutRecords":
		return p.putRecords(params)
	case "GetShardIterator":
		return p.getShardIterator(params)
	case "GetRecords":
		return p.getRecords(params)

	// Shard management
	case "ListShards":
		return p.listShards(params)
	case "SplitShard":
		return p.splitShard(params)
	case "MergeShards":
		return p.mergeShards(params)
	case "UpdateShardCount":
		return p.updateShardCount(params)

	// Consumer operations
	case "RegisterStreamConsumer":
		return p.registerStreamConsumer(params)
	case "DeregisterStreamConsumer":
		return p.deregisterStreamConsumer(params)
	case "DescribeStreamConsumer":
		return p.describeStreamConsumer(params)
	case "ListStreamConsumers":
		return p.listStreamConsumers(params)

	// Tags
	case "AddTagsToStream":
		return p.addTagsToStream(params)
	case "RemoveTagsFromStream":
		return p.removeTagsFromStream(params)
	case "ListTagsForStream":
		return p.listTagsForStream(params)
	case "TagResource":
		return p.tagResource(params)
	case "UntagResource":
		return p.untagResource(params)
	case "ListTagsForResource":
		return p.listTagsForResource(params)

	// Retention
	case "IncreaseStreamRetentionPeriod":
		return p.increaseRetention(params)
	case "DecreaseStreamRetentionPeriod":
		return p.decreaseRetention(params)

	// Encryption
	case "StartStreamEncryption":
		return p.startEncryption(params)
	case "StopStreamEncryption":
		return p.stopEncryption(params)

	// Mode
	case "UpdateStreamMode":
		return p.updateStreamMode(params)

	// Account/limits
	case "DescribeAccountSettings":
		return p.describeAccountSettings()
	case "DescribeLimits":
		return p.describeLimits()

	// Resource policy
	case "GetResourcePolicy":
		return p.getResourcePolicy()
	case "PutResourcePolicy":
		return jsonOK(map[string]any{})
	case "DeleteResourcePolicy":
		return jsonOK(map[string]any{})

	// Enhanced monitoring (stub)
	case "EnableEnhancedMonitoring":
		return p.enhancedMonitoringStub(params)
	case "DisableEnhancedMonitoring":
		return p.enhancedMonitoringStub(params)

	// Not supported / stubs
	case "SubscribeToShard":
		return jsonErr("InvalidArgumentException", "SubscribeToShard is not supported in emulator", http.StatusBadRequest), nil
	case "UpdateAccountSettings":
		return jsonOK(map[string]any{})
	case "UpdateMaxRecordSize":
		return jsonOK(map[string]any{})
	case "UpdateStreamWarmThroughput":
		return jsonOK(map[string]any{"streamARN": "", "streamName": ""})

	default:
		// Fall back to the generic CRUD engine for unimplemented ops.
		return nil, plugin.ErrUnhandledOp
	}
}

func (p *Provider) ListResources(_ context.Context) ([]plugin.Resource, error) {
	streams, err := p.store.ListStreams()
	if err != nil {
		return nil, err
	}
	res := make([]plugin.Resource, 0, len(streams))
	for _, s := range streams {
		res = append(res, plugin.Resource{Type: "stream", ID: s.Name, Name: s.Name})
	}
	return res, nil
}

// --- Stream CRUD ---

func (p *Provider) createStream(params map[string]any) (*plugin.Response, error) {
	const maxShardCount = 1024
	name, _ := params["StreamName"].(string)
	if name == "" {
		return jsonErr("ValidationException", "StreamName is required", http.StatusBadRequest), nil
	}
	shardCount := intParam(params, "ShardCount", 1)
	if shardCount <= 0 || shardCount > maxShardCount {
		return jsonErr("ValidationException", fmt.Sprintf("ShardCount must be between 1 and %d", maxShardCount), http.StatusBadRequest), nil
	}
	mode := "PROVISIONED"
	if md, ok := params["StreamModeDetails"].(map[string]any); ok {
		if m, ok := md["StreamMode"].(string); ok && m != "" {
			mode = m
		}
	}
	arn := shared.BuildARN("kinesis", "stream", name)
	_, err := p.store.CreateStream(name, arn, shardCount, mode)
	if err != nil {
		if sqlite.IsUniqueConstraintError(err) {
			return jsonErr("ResourceInUseException", "stream already exists", http.StatusBadRequest), nil
		}
		return nil, err
	}
	// Handle tags if provided
	if rawTags, ok := params["Tags"].(map[string]any); ok {
		tags := make(map[string]string, len(rawTags))
		for k, v := range rawTags {
			if vs, ok := v.(string); ok {
				tags[k] = vs
			}
		}
		_ = p.store.tags.AddTags(arn, tags)
	}
	return jsonOK(map[string]any{})
}

func (p *Provider) deleteStream(params map[string]any) (*plugin.Response, error) {
	name := p.resolveStreamName(params)
	if name == "" {
		return jsonErr("ValidationException", "StreamName or StreamARN is required", http.StatusBadRequest), nil
	}
	st, err := p.store.GetStream(name)
	if err != nil {
		return jsonErr("ResourceNotFoundException", "stream not found", http.StatusBadRequest), nil
	}
	_ = p.store.tags.DeleteAllTags(st.ARN) //nolint:errcheck
	if err := p.store.DeleteStream(name); err != nil {
		return jsonErr("ResourceNotFoundException", "stream not found", http.StatusBadRequest), nil
	}
	return jsonOK(map[string]any{})
}

func (p *Provider) describeStream(params map[string]any) (*plugin.Response, error) {
	name := p.resolveStreamName(params)
	if name == "" {
		return jsonErr("ValidationException", "StreamName or StreamARN is required", http.StatusBadRequest), nil
	}
	st, err := p.store.GetStream(name)
	if err != nil {
		return jsonErr("ResourceNotFoundException", "stream not found", http.StatusBadRequest), nil
	}
	shards, err := p.store.buffer.listShards(name, shardFilter{})
	if err != nil {
		return shardErr(err)
	}
	return jsonOK(map[string]any{
		"StreamDescription": map[string]any{
			"StreamName":              st.Name,
			"StreamARN":               st.ARN,
			"StreamStatus":            st.Status,
			"StreamModeDetails":       map[string]string{"StreamMode": st.Mode},
			"Shards":                  shardList(shards),
			"HasMoreShards":           false,
			"RetentionPeriodHours":    st.RetentionHours,
			"EncryptionType":          st.Encryption,
			"StreamCreationTimestamp": float64(st.CreatedAt.Unix()),
			"EnhancedMonitoring":      []map[string]any{{"ShardLevelMetrics": []string{}}},
		},
	})
}

func (p *Provider) describeStreamSummary(params map[string]any) (*plugin.Response, error) {
	name := p.resolveStreamName(params)
	if name == "" {
		return jsonErr("ValidationException", "StreamName or StreamARN is required", http.StatusBadRequest), nil
	}
	st, err := p.store.GetStream(name)
	if err != nil {
		return jsonErr("ResourceNotFoundException", "stream not found", http.StatusBadRequest), nil
	}
	consumers, _ := p.store.ListConsumers(st.ARN)
	return jsonOK(map[string]any{
		"StreamDescriptionSummary": map[string]any{
			"StreamName":              st.Name,
			"StreamARN":               st.ARN,
			"StreamStatus":            st.Status,
			"StreamModeDetails":       map[string]string{"StreamMode": st.Mode},
			"RetentionPeriodHours":    st.RetentionHours,
			"StreamCreationTimestamp": float64(st.CreatedAt.Unix()),
			"EncryptionType":          st.Encryption,
			"OpenShardCount":          st.ShardCount,
			"ConsumerCount":           len(consumers),
			"EnhancedMonitoring":      []map[string]any{{"ShardLevelMetrics": []string{}}},
		},
	})
}

func (p *Provider) listStreams(_ map[string]any) (*plugin.Response, error) {
	streams, err := p.store.ListStreams()
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(streams))
	summaries := make([]map[string]any, 0, len(streams))
	for _, s := range streams {
		names = append(names, s.Name)
		summaries = append(summaries, map[string]any{
			"StreamName":              s.Name,
			"StreamARN":               s.ARN,
			"StreamStatus":            s.Status,
			"StreamModeDetails":       map[string]string{"StreamMode": s.Mode},
			"StreamCreationTimestamp": float64(s.CreatedAt.Unix()),
		})
	}
	return jsonOK(map[string]any{
		"StreamNames":     names,
		"StreamSummaries": summaries,
		"HasMoreStreams":  false,
	})
}

// --- Record operations ---

func (p *Provider) putRecord(params map[string]any) (*plugin.Response, error) {
	name := p.resolveStreamName(params)
	if name == "" {
		return jsonErr("ValidationException", "StreamName or StreamARN is required", http.StatusBadRequest), nil
	}
	st, err := p.store.GetStream(name)
	if err != nil {
		return jsonErr("ResourceNotFoundException", "stream not found", http.StatusBadRequest), nil
	}
	partitionKey, _ := params["PartitionKey"].(string)
	if partitionKey == "" {
		return jsonErr("ValidationException", "PartitionKey is required", http.StatusBadRequest), nil
	}
	data, err := extractData(params["Data"])
	if err != nil {
		return jsonErr("ValidationException", "invalid Data", http.StatusBadRequest), nil
	}
	explicitHashKey, _ := params["ExplicitHashKey"].(string)
	shardID, seqNum, err := p.store.buffer.putRecord(name, partitionKey, explicitHashKey, data)
	if err != nil {
		return shardErr(err)
	}
	return jsonOK(map[string]any{
		"ShardId":        shardID,
		"SequenceNumber": seqNum,
		"EncryptionType": st.Encryption,
	})
}

func (p *Provider) putRecords(params map[string]any) (*plugin.Response, error) {
	name := p.resolveStreamName(params)
	if name == "" {
		return jsonErr("ValidationException", "StreamName or StreamARN is required", http.StatusBadRequest), nil
	}
	st, err := p.store.GetStream(name)
	if err != nil {
		return jsonErr("ResourceNotFoundException", "stream not found", http.StatusBadRequest), nil
	}
	rawRecords, _ := params["Records"].([]any)
	results := make([]map[string]any, 0, len(rawRecords))
	failedCount := 0
	for _, raw := range rawRecords {
		rec, _ := raw.(map[string]any)
		pk, _ := rec["PartitionKey"].(string)
		data, err := extractData(rec["Data"])
		if err != nil || pk == "" {
			failedCount++
			results = append(results, map[string]any{
				"ErrorCode":    "ValidationException",
				"ErrorMessage": "invalid record",
			})
			continue
		}
		explicitHashKey, _ := rec["ExplicitHashKey"].(string)
		shardID, seqNum, err := p.store.buffer.putRecord(name, pk, explicitHashKey, data)
		if err != nil {
			code := "InternalFailure"
			if errors.Is(err, errInvalidArgument) {
				code = "InvalidArgumentException"
			}
			failedCount++
			results = append(results, map[string]any{
				"ErrorCode":    code,
				"ErrorMessage": err.Error(),
			})
			continue
		}
		results = append(results, map[string]any{
			"ShardId":        shardID,
			"SequenceNumber": seqNum,
		})
	}
	return jsonOK(map[string]any{
		"FailedRecordCount": failedCount,
		"Records":           results,
		"EncryptionType":    st.Encryption,
	})
}

func (p *Provider) getShardIterator(params map[string]any) (*plugin.Response, error) {
	name := p.resolveStreamName(params)
	if name == "" {
		return jsonErr("ValidationException", "StreamName or StreamARN is required", http.StatusBadRequest), nil
	}
	if _, err := p.store.GetStream(name); err != nil {
		return jsonErr("ResourceNotFoundException", "stream not found", http.StatusBadRequest), nil
	}
	shardID, _ := params["ShardId"].(string)
	if shardID == "" {
		return jsonErr("ValidationException", "ShardId is required", http.StatusBadRequest), nil
	}
	iterType, _ := params["ShardIteratorType"].(string)
	if iterType == "" {
		return jsonErr("ValidationException", "ShardIteratorType is required", http.StatusBadRequest), nil
	}
	startingSeqNum, _ := params["StartingSequenceNumber"].(string)

	iterID, err := p.store.buffer.createIterator(name, shardID, iterType, startingSeqNum, timeParam(params))
	if err != nil {
		return shardErr(err)
	}
	return jsonOK(map[string]any{
		"ShardIterator": iterID,
	})
}

func (p *Provider) getRecords(params map[string]any) (*plugin.Response, error) {
	iterID, _ := params["ShardIterator"].(string)
	if iterID == "" {
		return jsonErr("ValidationException", "ShardIterator is required", http.StatusBadRequest), nil
	}
	limit := intParam(params, "Limit", 10000)
	if limit <= 0 {
		limit = 10000
	}

	result, err := p.store.buffer.getRecords(iterID, limit)
	if err != nil {
		return jsonErr("ExpiredIteratorException", err.Error(), http.StatusBadRequest), nil
	}

	recList := make([]map[string]any, 0, len(result.records))
	for _, r := range result.records {
		recList = append(recList, map[string]any{
			"PartitionKey":                r.PartitionKey,
			"Data":                        base64.StdEncoding.EncodeToString(r.Data),
			"SequenceNumber":              strconv.FormatInt(r.Sequence, 10),
			"ApproximateArrivalTimestamp": float64(r.Timestamp.UnixMilli()) / 1000.0,
		})
	}
	out := map[string]any{
		"Records":            recList,
		"MillisBehindLatest": result.millisBehind,
	}
	// Without it, the client knows that the closed shard has no more records.
	if result.nextIterator != "" {
		out["NextShardIterator"] = result.nextIterator
	}
	if len(result.children) > 0 {
		children := make([]map[string]any, 0, len(result.children))
		for _, c := range result.children {
			parents := []string{c.ParentID}
			if c.AdjacentParentID != "" {
				parents = append(parents, c.AdjacentParentID)
			}
			children = append(children, map[string]any{"ShardId": c.ID, "ParentShards": parents, "HashKeyRange": hashKeyRange(c)})
		}
		out["ChildShards"] = children
	}
	return jsonOK(out)
}

// --- Shard management ---

func (p *Provider) listShards(params map[string]any) (*plugin.Response, error) {
	name := p.resolveStreamName(params)
	if name == "" {
		return jsonErr("ValidationException", "StreamName or StreamARN is required", http.StatusBadRequest), nil
	}
	var filter shardFilter
	if f, ok := params["ShardFilter"].(map[string]any); ok {
		filter.Type, _ = f["Type"].(string)
		filter.ShardID, _ = f["ShardId"].(string)
		filter.Timestamp = timeParam(f)
	} else if id, ok := params["ExclusiveStartShardId"].(string); ok {
		filter = shardFilter{Type: "AFTER_SHARD_ID", ShardID: id}
	}
	shards, err := p.store.buffer.listShards(name, filter)
	if err != nil {
		return shardErr(err)
	}
	return jsonOK(map[string]any{
		"Shards": shardList(shards),
	})
}

func (p *Provider) splitShard(params map[string]any) (*plugin.Response, error) {
	name := p.resolveStreamName(params)
	if name == "" {
		return jsonErr("ValidationException", "StreamName or StreamARN is required", http.StatusBadRequest), nil
	}
	shardID, _ := params["ShardToSplit"].(string)
	start, _ := params["NewStartingHashKey"].(string)
	hashKey, err := parseHashKey(start)
	if err != nil {
		return shardErr(err)
	}
	if err := p.store.reshard(name, func(l *streamShards, now time.Time) error {
		return l.split(shardID, hashKey, now)
	}); err != nil {
		return shardErr(err)
	}
	return jsonOK(map[string]any{})
}

func (p *Provider) mergeShards(params map[string]any) (*plugin.Response, error) {
	name := p.resolveStreamName(params)
	if name == "" {
		return jsonErr("ValidationException", "StreamName or StreamARN is required", http.StatusBadRequest), nil
	}
	shardID, _ := params["ShardToMerge"].(string)
	adjacentID, _ := params["AdjacentShardToMerge"].(string)
	if err := p.store.reshard(name, func(l *streamShards, now time.Time) error {
		_, err := l.merge(shardID, adjacentID, now)
		return err
	}); err != nil {
		return shardErr(err)
	}
	return jsonOK(map[string]any{})
}

// maxTargetShardCount is the default limit of AWS.
const maxTargetShardCount = 10000

func (p *Provider) updateShardCount(params map[string]any) (*plugin.Response, error) {
	name := p.resolveStreamName(params)
	if name == "" {
		return jsonErr("ValidationException", "StreamName or StreamARN is required", http.StatusBadRequest), nil
	}
	st, err := p.store.GetStream(name)
	if err != nil {
		return jsonErr("ResourceNotFoundException", "stream not found", http.StatusBadRequest), nil
	}
	targetCount := intParam(params, "TargetShardCount", st.ShardCount)
	if targetCount <= 0 {
		return jsonErr("ValidationException", "TargetShardCount must be positive", http.StatusBadRequest), nil
	}
	if targetCount > maxTargetShardCount {
		return jsonErr("LimitExceededException", fmt.Sprintf("TargetShardCount must be at most %d", maxTargetShardCount), http.StatusBadRequest), nil
	}
	oldCount := st.ShardCount
	if err := p.store.reshard(name, func(l *streamShards, now time.Time) error {
		return l.scale(targetCount, now)
	}); err != nil {
		return shardErr(err)
	}
	return jsonOK(map[string]any{
		"StreamName":        name,
		"StreamARN":         st.ARN,
		"CurrentShardCount": oldCount,
		"TargetShardCount":  targetCount,
	})
}

// --- Consumer operations ---

func (p *Provider) registerStreamConsumer(params map[string]any) (*plugin.Response, error) {
	streamARN, _ := params["StreamARN"].(string)
	if streamARN == "" {
		return jsonErr("ValidationException", "StreamARN is required", http.StatusBadRequest), nil
	}
	consumerName, _ := params["ConsumerName"].(string)
	if consumerName == "" {
		return jsonErr("ValidationException", "ConsumerName is required", http.StatusBadRequest), nil
	}
	if _, err := p.store.GetStreamByARN(streamARN); err != nil {
		return jsonErr("ResourceNotFoundException", "stream not found", http.StatusBadRequest), nil
	}
	c, err := p.store.RegisterConsumer(consumerName, streamARN)
	if err != nil {
		if sqlite.IsUniqueConstraintError(err) {
			return jsonErr("ResourceInUseException", "consumer already exists", http.StatusBadRequest), nil
		}
		return nil, err
	}
	return jsonOK(map[string]any{
		"Consumer": map[string]any{
			"ConsumerName":              c.Name,
			"ConsumerARN":               c.ARN,
			"ConsumerStatus":            c.Status,
			"ConsumerCreationTimestamp": float64(c.CreatedAt.Unix()),
		},
	})
}

func (p *Provider) deregisterStreamConsumer(params map[string]any) (*plugin.Response, error) {
	consumerARN, _ := params["ConsumerARN"].(string)
	if consumerARN != "" {
		if err := p.store.DeregisterConsumer(consumerARN); err != nil {
			return jsonErr("ResourceNotFoundException", "consumer not found", http.StatusBadRequest), nil
		}
		return jsonOK(map[string]any{})
	}
	streamARN, _ := params["StreamARN"].(string)
	consumerName, _ := params["ConsumerName"].(string)
	if streamARN == "" || consumerName == "" {
		return jsonErr("ValidationException", "ConsumerARN or (StreamARN + ConsumerName) is required", http.StatusBadRequest), nil
	}
	if err := p.store.DeregisterConsumerByName(consumerName, streamARN); err != nil {
		return jsonErr("ResourceNotFoundException", "consumer not found", http.StatusBadRequest), nil
	}
	return jsonOK(map[string]any{})
}

func (p *Provider) describeStreamConsumer(params map[string]any) (*plugin.Response, error) {
	var c *ConsumerMeta
	var err error
	consumerARN, _ := params["ConsumerARN"].(string)
	if consumerARN != "" {
		c, err = p.store.GetConsumer(consumerARN)
	} else {
		streamARN, _ := params["StreamARN"].(string)
		consumerName, _ := params["ConsumerName"].(string)
		if streamARN == "" || consumerName == "" {
			return jsonErr("ValidationException", "ConsumerARN or (StreamARN + ConsumerName) is required", http.StatusBadRequest), nil
		}
		c, err = p.store.GetConsumerByName(consumerName, streamARN)
	}
	if err != nil {
		return jsonErr("ResourceNotFoundException", "consumer not found", http.StatusBadRequest), nil
	}
	return jsonOK(map[string]any{
		"ConsumerDescription": map[string]any{
			"ConsumerName":              c.Name,
			"ConsumerARN":               c.ARN,
			"ConsumerStatus":            c.Status,
			"StreamARN":                 c.StreamARN,
			"ConsumerCreationTimestamp": float64(c.CreatedAt.Unix()),
		},
	})
}

func (p *Provider) listStreamConsumers(params map[string]any) (*plugin.Response, error) {
	streamARN, _ := params["StreamARN"].(string)
	if streamARN == "" {
		return jsonErr("ValidationException", "StreamARN is required", http.StatusBadRequest), nil
	}
	consumers, err := p.store.ListConsumers(streamARN)
	if err != nil {
		return nil, err
	}
	list := make([]map[string]any, 0, len(consumers))
	for _, c := range consumers {
		list = append(list, map[string]any{
			"ConsumerName":              c.Name,
			"ConsumerARN":               c.ARN,
			"ConsumerStatus":            c.Status,
			"ConsumerCreationTimestamp": float64(c.CreatedAt.Unix()),
		})
	}
	return jsonOK(map[string]any{
		"Consumers": list,
	})
}

// --- Tags ---

func (p *Provider) addTagsToStream(params map[string]any) (*plugin.Response, error) {
	name := p.resolveStreamName(params)
	if name == "" {
		return jsonErr("ValidationException", "StreamName or StreamARN is required", http.StatusBadRequest), nil
	}
	st, err := p.store.GetStream(name)
	if err != nil {
		return jsonErr("ResourceNotFoundException", "stream not found", http.StatusBadRequest), nil
	}
	rawTags, _ := params["Tags"].(map[string]any)
	tags := make(map[string]string, len(rawTags))
	for k, v := range rawTags {
		if vs, ok := v.(string); ok {
			tags[k] = vs
		}
	}
	if err := p.store.tags.AddTags(st.ARN, tags); err != nil {
		return nil, err
	}
	return jsonOK(map[string]any{})
}

func (p *Provider) removeTagsFromStream(params map[string]any) (*plugin.Response, error) {
	name := p.resolveStreamName(params)
	if name == "" {
		return jsonErr("ValidationException", "StreamName or StreamARN is required", http.StatusBadRequest), nil
	}
	st, err := p.store.GetStream(name)
	if err != nil {
		return jsonErr("ResourceNotFoundException", "stream not found", http.StatusBadRequest), nil
	}
	keys := extractStringSlice(params, "TagKeys")
	if err := p.store.tags.RemoveTags(st.ARN, keys); err != nil {
		return nil, err
	}
	return jsonOK(map[string]any{})
}

func (p *Provider) listTagsForStream(params map[string]any) (*plugin.Response, error) {
	name := p.resolveStreamName(params)
	if name == "" {
		return jsonErr("ValidationException", "StreamName or StreamARN is required", http.StatusBadRequest), nil
	}
	st, err := p.store.GetStream(name)
	if err != nil {
		return jsonErr("ResourceNotFoundException", "stream not found", http.StatusBadRequest), nil
	}
	tags, err := p.store.tags.ListTags(st.ARN)
	if err != nil {
		return nil, err
	}
	tagList := make([]map[string]string, 0, len(tags))
	for k, v := range tags {
		tagList = append(tagList, map[string]string{"Key": k, "Value": v})
	}
	return jsonOK(map[string]any{
		"Tags":        tagList,
		"HasMoreTags": false,
	})
}

func (p *Provider) tagResource(params map[string]any) (*plugin.Response, error) {
	arn, _ := params["ResourceARN"].(string)
	if arn == "" {
		return jsonErr("ValidationException", "ResourceARN is required", http.StatusBadRequest), nil
	}
	rawTags, _ := params["Tags"].(map[string]any)
	tags := make(map[string]string, len(rawTags))
	for k, v := range rawTags {
		if vs, ok := v.(string); ok {
			tags[k] = vs
		}
	}
	if err := p.store.tags.AddTags(arn, tags); err != nil {
		return nil, err
	}
	return jsonOK(map[string]any{})
}

func (p *Provider) untagResource(params map[string]any) (*plugin.Response, error) {
	arn, _ := params["ResourceARN"].(string)
	if arn == "" {
		return jsonErr("ValidationException", "ResourceARN is required", http.StatusBadRequest), nil
	}
	keys := extractStringSlice(params, "TagKeys")
	if err := p.store.tags.RemoveTags(arn, keys); err != nil {
		return nil, err
	}
	return jsonOK(map[string]any{})
}

func (p *Provider) listTagsForResource(params map[string]any) (*plugin.Response, error) {
	arn, _ := params["ResourceARN"].(string)
	if arn == "" {
		return jsonErr("ValidationException", "ResourceARN is required", http.StatusBadRequest), nil
	}
	tags, err := p.store.tags.ListTags(arn)
	if err != nil {
		return nil, err
	}
	tagList := make([]map[string]string, 0, len(tags))
	for k, v := range tags {
		tagList = append(tagList, map[string]string{"Key": k, "Value": v})
	}
	return jsonOK(map[string]any{
		"Tags": tagList,
	})
}

// --- Retention ---

func (p *Provider) increaseRetention(params map[string]any) (*plugin.Response, error) {
	name := p.resolveStreamName(params)
	if name == "" {
		return jsonErr("ValidationException", "StreamName or StreamARN is required", http.StatusBadRequest), nil
	}
	hours := intParam(params, "RetentionPeriodHours", 0)
	if hours <= 0 {
		return jsonErr("ValidationException", "RetentionPeriodHours is required", http.StatusBadRequest), nil
	}
	if err := p.store.UpdateRetention(name, hours); err != nil {
		return jsonErr("ResourceNotFoundException", "stream not found", http.StatusBadRequest), nil
	}
	return jsonOK(map[string]any{})
}

func (p *Provider) decreaseRetention(params map[string]any) (*plugin.Response, error) {
	name := p.resolveStreamName(params)
	if name == "" {
		return jsonErr("ValidationException", "StreamName or StreamARN is required", http.StatusBadRequest), nil
	}
	hours := intParam(params, "RetentionPeriodHours", 0)
	if hours <= 0 {
		return jsonErr("ValidationException", "RetentionPeriodHours is required", http.StatusBadRequest), nil
	}
	if err := p.store.UpdateRetention(name, hours); err != nil {
		return jsonErr("ResourceNotFoundException", "stream not found", http.StatusBadRequest), nil
	}
	return jsonOK(map[string]any{})
}

// --- Encryption ---

func (p *Provider) startEncryption(params map[string]any) (*plugin.Response, error) {
	name := p.resolveStreamName(params)
	if name == "" {
		return jsonErr("ValidationException", "StreamName or StreamARN is required", http.StatusBadRequest), nil
	}
	if err := p.store.UpdateEncryption(name, "KMS"); err != nil {
		return jsonErr("ResourceNotFoundException", "stream not found", http.StatusBadRequest), nil
	}
	return jsonOK(map[string]any{})
}

func (p *Provider) stopEncryption(params map[string]any) (*plugin.Response, error) {
	name := p.resolveStreamName(params)
	if name == "" {
		return jsonErr("ValidationException", "StreamName or StreamARN is required", http.StatusBadRequest), nil
	}
	if err := p.store.UpdateEncryption(name, "NONE"); err != nil {
		return jsonErr("ResourceNotFoundException", "stream not found", http.StatusBadRequest), nil
	}
	return jsonOK(map[string]any{})
}

// --- Mode ---

func (p *Provider) updateStreamMode(params map[string]any) (*plugin.Response, error) {
	arn, _ := params["StreamARN"].(string)
	if arn == "" {
		return jsonErr("ValidationException", "StreamARN is required", http.StatusBadRequest), nil
	}
	st, err := p.store.GetStreamByARN(arn)
	if err != nil {
		return jsonErr("ResourceNotFoundException", "stream not found", http.StatusBadRequest), nil
	}
	mode := "PROVISIONED"
	if md, ok := params["StreamModeDetails"].(map[string]any); ok {
		if m, ok := md["StreamMode"].(string); ok && m != "" {
			mode = m
		}
	}
	if err := p.store.UpdateMode(st.Name, mode); err != nil {
		return nil, err
	}
	return jsonOK(map[string]any{})
}

// --- Account/limits stubs ---

func (p *Provider) describeAccountSettings() (*plugin.Response, error) {
	return jsonOK(map[string]any{})
}

func (p *Provider) describeLimits() (*plugin.Response, error) {
	return jsonOK(map[string]any{
		"ShardLimit":               200,
		"OpenShardCount":           0,
		"OnDemandStreamCount":      0,
		"OnDemandStreamCountLimit": 10,
	})
}

func (p *Provider) getResourcePolicy() (*plugin.Response, error) {
	return jsonOK(map[string]any{
		"Policy": "{}",
	})
}

func (p *Provider) enhancedMonitoringStub(params map[string]any) (*plugin.Response, error) {
	name := p.resolveStreamName(params)
	st, _ := p.store.GetStream(name)
	streamARN := ""
	if st != nil {
		streamARN = st.ARN
	}
	return jsonOK(map[string]any{
		"StreamName":               name,
		"StreamARN":                streamARN,
		"CurrentShardLevelMetrics": []string{},
		"DesiredShardLevelMetrics": []string{},
	})
}

// --- Helpers ---

func (p *Provider) resolveStreamName(params map[string]any) string {
	if name, ok := params["StreamName"].(string); ok && name != "" {
		return name
	}
	if arn, ok := params["StreamARN"].(string); ok && arn != "" {
		st, err := p.store.GetStreamByARN(arn)
		if err == nil {
			return st.Name
		}
		// Fallback: extract name from ARN
		parts := strings.Split(arn, "/")
		if len(parts) > 1 {
			return parts[len(parts)-1]
		}
	}
	return ""
}

func shardList(shards []Shard) []map[string]any {
	list := make([]map[string]any, 0, len(shards))
	for _, s := range shards {
		sequences := map[string]string{"StartingSequenceNumber": strconv.FormatInt(s.StartSequence, 10)}
		if !s.open() {
			sequences["EndingSequenceNumber"] = strconv.FormatInt(s.EndSequence, 10)
		}
		shard := map[string]any{"ShardId": s.ID, "HashKeyRange": hashKeyRange(s), "SequenceNumberRange": sequences}
		if s.ParentID != "" {
			shard["ParentShardId"] = s.ParentID
		}
		if s.AdjacentParentID != "" {
			shard["AdjacentParentShardId"] = s.AdjacentParentID
		}
		list = append(list, shard)
	}
	return list
}

func hashKeyRange(s Shard) map[string]string {
	return map[string]string{"StartingHashKey": s.HashStart.String(), "EndingHashKey": s.HashEnd.String()}
}

// shardErr answers an error of the shard operations.
func shardErr(err error) (*plugin.Response, error) {
	switch {
	case errors.Is(err, errStreamNotFound), errors.Is(err, errShardNotFound):
		return jsonErr("ResourceNotFoundException", err.Error(), http.StatusBadRequest), nil
	case errors.Is(err, errInvalidArgument):
		return jsonErr("InvalidArgumentException", err.Error(), http.StatusBadRequest), nil
	}
	return nil, err
}

// timeParam reads Timestamp, in seconds since the Unix epoch.
func timeParam(params map[string]any) time.Time {
	f, _ := params["Timestamp"].(float64)
	sec := int64(f)
	return time.Unix(sec, int64((f-float64(sec))*1e9))
}

func extractData(v any) ([]byte, error) {
	switch d := v.(type) {
	case string:
		return base64.StdEncoding.DecodeString(d)
	case []byte:
		return d, nil
	default:
		return nil, fmt.Errorf("unsupported data type")
	}
}

func extractStringSlice(params map[string]any, key string) []string {
	rawKeys, _ := params[key].([]any)
	keys := make([]string, 0, len(rawKeys))
	for _, k := range rawKeys {
		if s, ok := k.(string); ok {
			keys = append(keys, s)
		}
	}
	return keys
}

func intParam(params map[string]any, key string, defaultVal int) int {
	v, ok := params[key]
	if !ok {
		return defaultVal
	}
	switch n := v.(type) {
	case float64:
		return int(n)
	case int:
		return n
	case int64:
		return int(n)
	default:
		return defaultVal
	}
}

func jsonOK(v any) (*plugin.Response, error) {
	return shared.JSONResponse(http.StatusOK, v)
}

func jsonErr(code, message string, status int) *plugin.Response {
	return shared.JSONError(code, message, status)
}

func init() {
	plugin.DefaultRegistry.Register("kinesis", func() plugin.ServicePlugin {
		return &Provider{}
	})
}
