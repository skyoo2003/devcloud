// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/skyoo2003/devcloud/internal/config"
	"github.com/skyoo2003/devcloud/internal/plugin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// This checks the guard alone. Do not pass these paths to resetAllData: a bug
// in the guard would then delete them.
func TestCheckResettable(t *testing.T) {
	root := t.TempDir()
	work := filepath.Join(root, "project")
	home := filepath.Join(root, "home")
	require.NoError(t, os.MkdirAll(work, 0o755))
	t.Chdir(work)
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	const dataDir = "state/devcloud"

	for _, dir := range []string{".", "..", string(filepath.Separator), home, root, work, "state", dataDir} {
		assert.Error(t, checkResettable(dir, dataDir), dir)
	}
	for _, dir := range []string{"state/devcloud/s3", "s3", filepath.Join(home, "s3"), filepath.Join(root, "..s3")} {
		assert.NoError(t, checkResettable(dir, dataDir), dir)
	}
}

// A services block leaves the other services without a directory.
func TestResetAllData_WithAServicesBlock(t *testing.T) {
	t.Setenv("DEVCLOUD_DATA_DIR", "")
	data := filepath.Join(t.TempDir(), "data")
	s3 := filepath.Join(data, "s3")
	require.NoError(t, os.MkdirAll(s3, 0o755))
	path := filepath.Join(t.TempDir(), "devcloud.yaml")
	require.NoError(t, os.WriteFile(path, []byte("storage:\n  data_dir: "+data+"\nservices:\n  s3:\n    enabled: true\n    data_dir: "+s3+"\n"), 0o600))
	cfg, _, err := config.Load(path)
	require.NoError(t, err)

	require.NoError(t, resetAllData(cfg, plugin.DefaultRegistry))
	assert.NoDirExists(t, s3)
	assert.DirExists(t, data)
}

// Windows cannot delete an open file, so a data reset fails there if a service
// keeps its database open after Shutdown.
func TestServicesReleaseTheirFilesOnShutdown(t *testing.T) {
	if runtime.GOOS != "windows" {
		t.Skip("only Windows refuses to delete an open file")
	}
	for _, id := range plugin.DefaultRegistry.RegisteredServices() {
		p, ok := plugin.DefaultRegistry.Construct(id)
		require.True(t, ok, id)
		dir := filepath.Join(t.TempDir(), id)
		require.NoError(t, p.Init(plugin.PluginConfig{DataDir: dir}), id)
		require.NoError(t, p.Shutdown(context.Background()), id)
		assert.NoError(t, os.RemoveAll(dir), id)
	}
}
