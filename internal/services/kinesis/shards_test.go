// SPDX-License-Identifier: Apache-2.0

package kinesis

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math/big"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/skyoo2003/devcloud/internal/plugin"
	"github.com/stretchr/testify/require"
)

const maxHashKey = "340282366920938463463374607431768211455"

func startProvider(t *testing.T, dir string) *Provider {
	t.Helper()
	p := &Provider{}
	require.NoError(t, p.Init(plugin.PluginConfig{DataDir: dir}))
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	return p
}

func call(t *testing.T, p *Provider, op string, params map[string]any) map[string]any {
	t.Helper()
	body, err := json.Marshal(params)
	require.NoError(t, err)
	resp := callJSON(t, p, "Kinesis_20131202."+op, string(body))
	require.Equal(t, 200, resp.StatusCode, string(resp.Body))
	return parseJSON(t, resp)
}

func refused(t *testing.T, p *Provider, op string, params map[string]any, code string) {
	t.Helper()
	body, err := json.Marshal(params)
	require.NoError(t, err)
	resp := callJSON(t, p, "Kinesis_20131202."+op, string(body))
	require.Equal(t, 400, resp.StatusCode, string(resp.Body))
	require.Contains(t, string(resp.Body), code)
}

type shardJSON struct {
	ShardId, ParentShardId, AdjacentParentShardId string
	HashKeyRange                                  struct{ StartingHashKey, EndingHashKey string }
	SequenceNumberRange                           struct {
		StartingSequenceNumber string
		EndingSequenceNumber   *string
	}
}

func listShards(t *testing.T, p *Provider, params map[string]any) []shardJSON {
	t.Helper()
	params["StreamName"] = "s"
	raw, err := json.Marshal(call(t, p, "ListShards", params)["Shards"])
	require.NoError(t, err)
	var shards []shardJSON
	require.NoError(t, json.Unmarshal(raw, &shards))
	return shards
}

func openShards(t *testing.T, p *Provider) []shardJSON {
	t.Helper()
	return slices.DeleteFunc(listShards(t, p, map[string]any{}), func(s shardJSON) bool { return s.SequenceNumberRange.EndingSequenceNumber != nil })
}

func put(t *testing.T, p *Provider, key string) (shard, sequence string) {
	t.Helper()
	out := call(t, p, "PutRecord", map[string]any{"StreamName": "s", "PartitionKey": key, "Data": base64.StdEncoding.EncodeToString([]byte(key))})
	return out["ShardId"].(string), out["SequenceNumber"].(string)
}

func iterator(t *testing.T, p *Provider, params map[string]any) string {
	t.Helper()
	params["StreamName"] = "s"
	return call(t, p, "GetShardIterator", params)["ShardIterator"].(string)
}

// readKeys returns the partition keys in a shard and the last response.
func readKeys(t *testing.T, p *Provider, shard string) ([]string, map[string]any) {
	t.Helper()
	out := call(t, p, "GetRecords", map[string]any{"ShardIterator": iterator(t, p, map[string]any{"ShardId": shard, "ShardIteratorType": "TRIM_HORIZON"})})
	var keys []string
	for _, r := range out["Records"].([]any) {
		keys = append(keys, r.(map[string]any)["PartitionKey"].(string))
	}
	return keys, out
}

// requireWholeRange checks that the open shards cover every hash key once.
func requireWholeRange(t *testing.T, shards []shardJSON) {
	t.Helper()
	number := func(s string) *big.Int { n, ok := new(big.Int).SetString(s, 10); require.True(t, ok); return n }
	slices.SortFunc(shards, func(a, b shardJSON) int {
		return number(a.HashKeyRange.StartingHashKey).Cmp(number(b.HashKeyRange.StartingHashKey))
	})
	next := big.NewInt(0)
	for _, s := range shards {
		require.Equal(t, next.String(), s.HashKeyRange.StartingHashKey)
		next.Add(number(s.HashKeyRange.EndingHashKey), big.NewInt(1))
	}
	require.Equal(t, maxHashKey, next.Sub(next, big.NewInt(1)).String())
}

func TestStreamsKeepTheirShardsAfterRestart(t *testing.T) {
	dir := t.TempDir()
	p := startProvider(t, dir)
	call(t, p, "CreateStream", map[string]any{"StreamName": "s", "ShardCount": 2})
	call(t, p, "MergeShards", map[string]any{"StreamName": "s", "ShardToMerge": "shardId-000000000000", "AdjacentShardToMerge": "shardId-000000000001"})
	call(t, p, "SplitShard", map[string]any{"StreamName": "s", "ShardToSplit": "shardId-000000000002", "NewStartingHashKey": "100"})
	before := listShards(t, p, map[string]any{})
	require.Len(t, before, 5)
	_, sequence := put(t, p, "key")
	require.NoError(t, p.Shutdown(context.Background()))

	p = startProvider(t, dir)
	require.Equal(t, before, listShards(t, p, map[string]any{}))
	shard, later := put(t, p, "later")
	require.Equal(t, "shardId-000000000004", shard)
	// A consumer that stored its position before the restart gets what is new.
	out := call(t, p, "GetRecords", map[string]any{"ShardIterator": iterator(t, p, map[string]any{"ShardId": shard, "ShardIteratorType": "AFTER_SEQUENCE_NUMBER", "StartingSequenceNumber": sequence})})
	require.Len(t, out["Records"], 1)
	require.Equal(t, later, out["Records"].([]any)[0].(map[string]any)["SequenceNumber"])

	call(t, p, "DeleteStream", map[string]any{"StreamName": "s"})
	call(t, p, "CreateStream", map[string]any{"StreamName": "s", "ShardCount": 1})
	require.Len(t, listShards(t, p, map[string]any{}), 1)
}

// v1.8.0 stored only the number of shards.
func TestStreamFromBeforeTheShardTable(t *testing.T) {
	dir := t.TempDir()
	p := startProvider(t, dir)
	call(t, p, "CreateStream", map[string]any{"StreamName": "s", "ShardCount": 3})
	_, err := p.store.sqlStore.DB().Exec(`DROP TABLE shards; DELETE FROM schema_version WHERE version = 2`)
	require.NoError(t, err)
	require.NoError(t, p.Shutdown(context.Background()))

	p = startProvider(t, dir)
	shards := openShards(t, p)
	require.Len(t, shards, 3)
	requireWholeRange(t, shards)
	put(t, p, "key")
}

func TestSplitShard(t *testing.T) {
	p := newTestProvider(t)
	call(t, p, "CreateStream", map[string]any{"StreamName": "s", "ShardCount": 2})
	// The partition key "a" hashes to 0x0cc1..., so it belongs to the first shard.
	shard, _ := put(t, p, "a")
	require.Equal(t, "shardId-000000000000", shard)
	const half = "85070591730234615865843651857942052864" // 2^126
	call(t, p, "SplitShard", map[string]any{"StreamName": "s", "ShardToSplit": shard, "NewStartingHashKey": half})

	shards := listShards(t, p, map[string]any{})
	require.Len(t, shards, 4)
	require.NotNil(t, shards[0].SequenceNumberRange.EndingSequenceNumber)
	require.Nil(t, shards[1].SequenceNumberRange.EndingSequenceNumber)
	require.Equal(t, shard, shards[2].ParentShardId)
	require.Equal(t, shard, shards[3].ParentShardId)
	require.Equal(t, half, shards[3].HashKeyRange.StartingHashKey)
	requireWholeRange(t, openShards(t, p))

	keys, out := readKeys(t, p, shard)
	require.Equal(t, []string{"a"}, keys)
	require.Nil(t, out["NextShardIterator"])
	require.Len(t, out["ChildShards"], 2)
	next, _ := put(t, p, "a")
	require.Equal(t, "shardId-000000000002", next)
	explicit := call(t, p, "PutRecord", map[string]any{"StreamName": "s", "PartitionKey": "a", "ExplicitHashKey": half, "Data": "YQ=="})
	require.Equal(t, "shardId-000000000003", explicit["ShardId"])

	refused(t, p, "SplitShard", map[string]any{"StreamName": "s", "ShardToSplit": shard, "NewStartingHashKey": "5"}, "InvalidArgumentException")
	refused(t, p, "SplitShard", map[string]any{"StreamName": "s", "ShardToSplit": "shardId-000000000009", "NewStartingHashKey": "5"}, "ResourceNotFoundException")
	for _, key := range []string{"0", half, "x", ""} {
		refused(t, p, "SplitShard", map[string]any{"StreamName": "s", "ShardToSplit": "shardId-000000000002", "NewStartingHashKey": key}, "InvalidArgumentException")
	}
	refused(t, p, "PutRecord", map[string]any{"StreamName": "s", "PartitionKey": "a", "ExplicitHashKey": maxHashKey + "0", "Data": "YQ=="}, "InvalidArgumentException")
	require.Len(t, listShards(t, p, map[string]any{}), 4)
}

func TestMergeShardsKeepsUnreadRecords(t *testing.T) {
	p := newTestProvider(t)
	call(t, p, "CreateStream", map[string]any{"StreamName": "s", "ShardCount": 3})
	written := map[string][]string{}
	for i := range 30 {
		key := fmt.Sprint("key", i)
		shard, _ := put(t, p, key)
		written[shard] = append(written[shard], key)
	}
	require.Len(t, written, 3)
	merge := func(a, b string) map[string]any {
		return map[string]any{"StreamName": "s", "ShardToMerge": a, "AdjacentShardToMerge": b}
	}
	refused(t, p, "MergeShards", merge("shardId-000000000000", "shardId-000000000002"), "InvalidArgumentException")
	refused(t, p, "MergeShards", merge("shardId-000000000000", "shardId-000000000000"), "InvalidArgumentException")
	refused(t, p, "MergeShards", merge("shardId-000000000000", "shardId-000000000007"), "ResourceNotFoundException")
	call(t, p, "MergeShards", merge("shardId-000000000001", "shardId-000000000000"))

	shards := listShards(t, p, map[string]any{})
	require.Len(t, shards, 4)
	require.Equal(t, "shardId-000000000001", shards[3].ParentShardId)
	require.Equal(t, "shardId-000000000000", shards[3].AdjacentParentShardId)
	requireWholeRange(t, openShards(t, p))
	for shard, keys := range written {
		got, out := readKeys(t, p, shard)
		require.Equal(t, keys, got)
		require.Equal(t, shard == "shardId-000000000002", out["NextShardIterator"] != nil)
	}
	summary := call(t, p, "DescribeStreamSummary", map[string]any{"StreamName": "s"})["StreamDescriptionSummary"].(map[string]any)
	require.EqualValues(t, 2, summary["OpenShardCount"])
}

func TestUpdateShardCountKeepsRecords(t *testing.T) {
	p := newTestProvider(t)
	call(t, p, "CreateStream", map[string]any{"StreamName": "s", "ShardCount": 4})
	total := 0
	for _, target := range []int{2, 3, 6, 1, 1} {
		for range 20 {
			put(t, p, fmt.Sprint("key", total))
			total++
		}
		call(t, p, "UpdateShardCount", map[string]any{"StreamName": "s", "TargetShardCount": target, "ScalingType": "UNIFORM_SCALING"})
		shards := openShards(t, p)
		require.Len(t, shards, target)
		requireWholeRange(t, shards)
	}
	read := 0
	for _, s := range listShards(t, p, map[string]any{}) {
		keys, _ := readKeys(t, p, s.ShardId)
		read += len(keys)
	}
	require.Equal(t, total, read)
	refused(t, p, "UpdateShardCount", map[string]any{"StreamName": "s", "TargetShardCount": 2000000000}, "LimitExceededException")
}

func TestListShardsFilter(t *testing.T) {
	p := newTestProvider(t)
	call(t, p, "CreateStream", map[string]any{"StreamName": "s", "ShardCount": 2})
	time.Sleep(5 * time.Millisecond)
	between := float64(time.Now().UnixMilli()) / 1000
	time.Sleep(5 * time.Millisecond)
	call(t, p, "MergeShards", map[string]any{"StreamName": "s", "ShardToMerge": "shardId-000000000000", "AdjacentShardToMerge": "shardId-000000000001"})
	after := float64(time.Now().Add(time.Second).UnixMilli()) / 1000

	for _, tc := range []struct {
		filter map[string]any
		want   int
	}{
		{map[string]any{"Type": "FROM_TRIM_HORIZON"}, 3},
		{map[string]any{"Type": "AT_TRIM_HORIZON"}, 2},
		{map[string]any{"Type": "AT_LATEST"}, 1},
		{map[string]any{"Type": "AFTER_SHARD_ID", "ShardId": "shardId-000000000000"}, 2},
		{map[string]any{"Type": "AT_TIMESTAMP", "Timestamp": between}, 2},
		{map[string]any{"Type": "FROM_TIMESTAMP", "Timestamp": between}, 3},
		{map[string]any{"Type": "FROM_TIMESTAMP", "Timestamp": after}, 1},
	} {
		require.Len(t, listShards(t, p, map[string]any{"ShardFilter": tc.filter}), tc.want, "%v", tc.filter)
	}
	refused(t, p, "ListShards", map[string]any{"StreamName": "s", "ShardFilter": map[string]any{"Type": "OTHER"}}, "InvalidArgumentException")
}

func TestClosedShardExpiresAfterRetention(t *testing.T) {
	dir := t.TempDir()
	p := startProvider(t, dir)
	call(t, p, "CreateStream", map[string]any{"StreamName": "s", "ShardCount": 2})
	call(t, p, "UpdateShardCount", map[string]any{"StreamName": "s", "TargetShardCount": 1})
	now := time.Now()
	p.store.buffer.now = func() time.Time { return now.Add(23 * time.Hour) }
	require.Len(t, listShards(t, p, map[string]any{}), 3)
	p.store.buffer.now = func() time.Time { return now.Add(25 * time.Hour) }
	require.Len(t, listShards(t, p, map[string]any{}), 1)
	refused(t, p, "GetShardIterator", map[string]any{"StreamName": "s", "ShardId": "shardId-000000000000", "ShardIteratorType": "TRIM_HORIZON"}, "ResourceNotFoundException")
}

func TestNoRecordIsLostWhileResharding(t *testing.T) {
	p := newTestProvider(t)
	call(t, p, "CreateStream", map[string]any{"StreamName": "s", "ShardCount": 2})
	var wg sync.WaitGroup
	for w := range 4 {
		wg.Go(func() {
			for i := range 100 {
				put(t, p, fmt.Sprint(w, "-", i))
			}
		})
	}
	for _, target := range []int{4, 1, 3} {
		call(t, p, "UpdateShardCount", map[string]any{"StreamName": "s", "TargetShardCount": target})
	}
	wg.Wait()
	read := 0
	for _, s := range listShards(t, p, map[string]any{}) {
		keys, _ := readKeys(t, p, s.ShardId)
		read += len(keys)
	}
	require.Equal(t, 400, read)
}
