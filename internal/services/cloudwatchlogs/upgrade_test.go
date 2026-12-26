// SPDX-License-Identifier: Apache-2.0

package cloudwatchlogs

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/skyoo2003/devcloud/internal/storage/sqlite"
)

// Up to v1.8.0, events went into streams that did not exist, and a filter pattern
// could be any text.
func TestUpgrade_KeepsEventsAndFilters(t *testing.T) {
	dir := t.TempDir()
	old, err := sqlite.Open(filepath.Join(dir, "cloudwatchlogs.db"), migrations[:2])
	require.NoError(t, err)
	_, err = old.DB().Exec(`
		INSERT INTO log_groups (name, account_id, created_at) VALUES ('g', '000000000000', 1);
		INSERT INTO log_events (group_name, stream_name, account_id, timestamp, message, ingestion_time)
			VALUES ('g', 'no-stream', '000000000000', 5, 'kept', 6), ('g', 'no-stream', '000000000000', 7, 'kept too', 8);`)
	require.NoError(t, err)
	require.NoError(t, old.Close())

	store, err := NewLogsStore(dir)
	require.NoError(t, err)
	p := &Provider{store: store}
	defer func() { _ = store.Close() }()
	events := parseJSON(t, call(t, p, "GetLogEvents", `{"logGroupName":"g","logStreamName":"no-stream"}`))["events"]
	assert.Len(t, events, 2)
	streams, err := store.DescribeLogStreams("g", defaultAccountID)
	require.NoError(t, err)
	require.Len(t, streams, 1)
	assert.Equal(t, [2]int64{5, 7}, [2]int64{streams[0].FirstEventTS, streams[0].LastEventTS})

	now := []InputLogEvent{{Timestamp: time.Now().UnixMilli(), Message: "error: disk"}, {Message: "disk"}}
	assert.Equal(t, now[:1], matchingEvents("error: d", now))
}
