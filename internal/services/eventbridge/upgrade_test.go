// SPDX-License-Identifier: Apache-2.0

package eventbridge

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/skyoo2003/devcloud/internal/shared"
	"github.com/skyoo2003/devcloud/internal/storage/sqlite"
)

// Up to v1.8.0, PutRule accepted a missing bus, and took a bus ARN of another region for a name.
func TestUpgrade_KeepsRulesOfMissingBusesReachable(t *testing.T) {
	dir := t.TempDir()
	old, err := sqlite.Open(filepath.Join(dir, "eventbridge.db"), []sqlite.Migration{migrations[0], migrations[1], shared.TagMigrations[0], migrations[2], migrations[3]})
	require.NoError(t, err)
	for _, bus := range []string{"no-bus", "arn:aws:events:eu-west-1:000000000000:event-bus/other"} {
		_, err = old.DB().Exec(`INSERT INTO rules (name, bus_name, account_id, event_pattern) VALUES ('r', ?, '000000000000', '{"source":["a"]}')`, bus)
		require.NoError(t, err)
		_, err = old.DB().Exec(`INSERT INTO targets (rule_name, bus_name, target_id, arn, account_id) VALUES ('r', ?, 't', 'arn:q', '000000000000')`, bus)
		require.NoError(t, err)
	}
	require.NoError(t, old.Close())

	store, err := NewEBStore(dir)
	require.NoError(t, err)
	p := &Provider{store: store}
	defer func() { _ = store.Close() }()
	for _, bus := range []string{"no-bus", "other", "arn:aws:events:eu-west-1:000000000000:event-bus/other"} {
		body := `{"Rule":"r","EventBusName":"` + bus + `"}`
		assert.Len(t, parseJSON(t, call(t, p, "ListTargetsByRule", body))["Targets"], 1, bus)
	}
}
