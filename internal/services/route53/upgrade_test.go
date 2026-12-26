// SPDX-License-Identifier: Apache-2.0

package route53

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/skyoo2003/devcloud/internal/storage/sqlite"
)

func TestUpgrade_KeepsHealthChecksAndZonesWithOneCallerReference(t *testing.T) {
	dir := t.TempDir()
	old, err := sqlite.Open(filepath.Join(dir, "route53.db"), migrations[:2])
	require.NoError(t, err)
	_, err = old.DB().Exec(`
		INSERT INTO health_checks (health_check_id, caller_reference, type, ip_address, port, resource_path, fully_qualified_domain_name, search_string, account_id, created_at)
			VALUES ('hc', 'ref', 'TCP', '192.0.2.1', 80, '', '', '', 'a', '2026-01-02T03:04:05Z');
		INSERT INTO hosted_zones (id, name, account_id, caller_ref, created_at) VALUES ('Z1', 'a.', 'a', 'ref', 1), ('Z2', 'b.', 'a', 'ref', 2);`)
	require.NoError(t, err)
	require.NoError(t, old.Close())

	store, err := NewRoute53Store(dir)
	require.NoError(t, err)
	defer func() { _ = store.Close() }()
	retry := HealthCheck{ID: "new", CallerReference: "ref", Type: "TCP", IPAddress: "192.0.2.1", Port: 80, RequestInterval: 30, FailureThreshold: 3, AccountID: "a"}
	existing, err := store.CreateHealthCheck(&retry)
	require.NoError(t, err)
	assert.Equal(t, "hc", existing.ID)
	for _, id := range []string{"Z1", "Z2"} {
		_, err := store.GetZone(id, "a")
		assert.NoError(t, err)
	}
}
