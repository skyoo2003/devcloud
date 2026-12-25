// SPDX-License-Identifier: Apache-2.0

package objectfiles

import (
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

type info struct {
	Name string `json:"name"`
}

func put(t *testing.T, d Dir, name, body string) {
	t.Helper()
	file, err := d.Write(strings.NewReader(body))
	require.NoError(t, err)
	require.NoError(t, d.Commit(name, file, info{name}))
}

func get(t *testing.T, d Dir, name string) string {
	t.Helper()
	var i info
	file, err := d.Get(name, &i)
	require.NoError(t, err)
	require.Equal(t, name, i.Name)
	data, err := d.Read(file)
	require.NoError(t, err)
	return string(data)
}

func count(t *testing.T, d Dir) int {
	t.Helper()
	entries, err := os.ReadDir(d.files())
	require.NoError(t, err)
	return len(entries)
}

func TestCleanDeletesOnlyFilesWithoutARecord(t *testing.T) {
	d := Dir(t.TempDir())
	put(t, d, "k", "first")
	put(t, d, "k", "second")
	put(t, d, "gone", "x")
	require.NoError(t, d.Delete("gone"))
	require.ErrorIs(t, d.Delete("gone"), fs.ErrNotExist)
	require.Equal(t, 1, count(t, d))

	// A crash between Write and Commit.
	_, err := d.Write(strings.NewReader("lost"))
	require.NoError(t, err)
	require.NoError(t, d.Clean(nil))
	require.Equal(t, 1, count(t, d))
	require.Equal(t, "second", get(t, d, "k"))
}

func TestConversionContinuesAfterACrash(t *testing.T) {
	d := Dir(t.TempDir())
	write := func(path, body string) {
		path = filepath.Join(string(d), filepath.FromSlash(path))
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
		require.NoError(t, os.WriteFile(path, []byte(body), 0o600))
	}
	for _, name := range []string{"a", "b/c"} {
		write("data/"+name, "bytes of "+name)
		write("meta/"+name+".json", `{"name":"`+name+`"}`)
	}
	write("meta/cut.json", `{"name":"cu`)
	write("meta/nobytes.json", `{"name":"nobytes"}`)
	// The crash came after the bytes of "a" moved and before its record.
	require.NoError(t, os.MkdirAll(d.files(), 0o755))
	require.NoError(t, os.Rename(filepath.Join(string(d), "data", "a"), filepath.Join(d.files(), Hash("a"))))

	for range 2 {
		require.NoError(t, d.Clean(nil))
		require.Equal(t, "bytes of a", get(t, d, "a"))
		require.Equal(t, "bytes of b/c", get(t, d, "b/c"))
		all, err := List[info](d)
		require.NoError(t, err)
		require.Len(t, all, 2)
	}
}
