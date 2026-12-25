// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// asDevCloud makes the test binary run main, so these tests can start, signal
// and kill a real DevCloud process without a separate build.
const asDevCloud = "DEVCLOUD_TEST_RUN_MAIN"

func TestMain(m *testing.M) {
	if os.Getenv(asDevCloud) != "" {
		main()
		return
	}
	os.Exit(m.Run())
}

type server struct {
	t    *testing.T
	cmd  *exec.Cmd
	addr string
	log  *lockedBuffer
	done chan struct{}
}

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func devcloudCommand(t *testing.T, dataDir, addr string, args ...string) *exec.Cmd {
	t.Helper()
	dir := t.TempDir()
	config := filepath.Join(dir, "devcloud.yaml")
	require.NoError(t, os.WriteFile(config, []byte("admin:\n  enabled: true\n"), 0o600))
	_, port, err := net.SplitHostPort(addr)
	require.NoError(t, err)
	cmd := exec.Command(os.Args[0], append([]string{"-config", config}, args...)...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), asDevCloud+"=1", "DEVCLOUD_DATA_DIR="+dataDir,
		"DEVCLOUD_PORT="+port, "DEVCLOUD_SERVICES=s3,sqs,dynamodb,lambda,sns")
	return cmd
}

func freeAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer func() { _ = l.Close() }()
	return l.Addr().String()
}

func startServer(t *testing.T, dataDir string) *server {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("these tests stop the server with signals")
	}
	s := &server{t: t, addr: freeAddr(t), log: &lockedBuffer{}, done: make(chan struct{})}
	s.cmd = devcloudCommand(t, dataDir, s.addr)
	s.cmd.Stdout, s.cmd.Stderr = s.log, s.log
	require.NoError(t, s.cmd.Start())
	go func() { _ = s.cmd.Wait(); close(s.done) }()
	t.Cleanup(s.kill)

	require.Eventually(t, func() bool {
		conn, err := net.Dial("tcp", s.addr)
		if err != nil {
			return false
		}
		_ = conn.Close()
		return true
	}, 30*time.Second, 20*time.Millisecond, "server did not start")
	return s
}

func (s *server) kill() {
	_ = s.cmd.Process.Kill()
	<-s.done
}

func (s *server) do(method, path, body string) (int, string) {
	s.t.Helper()
	req, err := http.NewRequest(method, "http://"+s.addr+path, strings.NewReader(body))
	require.NoError(s.t, err)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(s.t, err, s.log)
	defer func() { _ = resp.Body.Close() }()
	b, err := io.ReadAll(resp.Body)
	require.NoError(s.t, err)
	return resp.StatusCode, string(b)
}

func (s *server) put(path, body string) {
	s.t.Helper()
	status, resp := s.do(http.MethodPut, path, body)
	require.Equal(s.t, http.StatusOK, status, resp)
}

func TestProcess_DataDirectoryHasOneOwner(t *testing.T) {
	data := filepath.Join(t.TempDir(), "data")
	s := startServer(t, data)
	s.put("/b", "")
	s.put("/b/k", "v")

	for name, args := range map[string][]string{"second server": nil, "reset": {"-reset-data"}} {
		out, err := devcloudCommand(t, data, freeAddr(t), args...).CombinedOutput()
		assert.Error(t, err, name)
		assert.Contains(t, string(out), "another DevCloud process is using it", name)
	}

	// A killed server must not leave the directory locked.
	s.kill()
	s = startServer(t, data)
	_, body := s.do(http.MethodGet, "/b/k", "")
	assert.Equal(t, "v", body)
}

func TestProcess_ResetDeletesOnlyDevCloudData(t *testing.T) {
	data := t.TempDir()
	mine := filepath.Join(data, "thesis.txt")
	require.NoError(t, os.WriteFile(mine, []byte("mine"), 0o600))
	s := startServer(t, data)
	s.put("/b", "")
	s.put("/b/k", "v")
	s.kill()

	out, err := devcloudCommand(t, data, freeAddr(t), "-reset-data").CombinedOutput()
	require.NoError(t, err, string(out))
	assert.FileExists(t, mine)
	assert.NoDirExists(t, filepath.Join(data, "s3"))
	assert.NoFileExists(t, filepath.Join(data, "devcloud.db"))
}
