// SPDX-License-Identifier: Apache-2.0

// Package objectfiles stores the named objects of one container on disk.
//
// An object is a data file with a random name and a JSON record that points at
// it. The record is named after a hash of the object name, so no object name
// can leave the directory, clash with another one as a path, or be too long for
// the file system. Renaming the record into place is the only step that a
// reader, or a start after a crash, can see.
//
// Callers serialize writes to a Dir.
package objectfiles

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

// Dir is the directory of a container.
type Dir string

type record struct {
	File string          `json:"file"`
	Info json.RawMessage `json:"info"`
}

// Hash returns a file name for an object name.
func Hash(name string) string {
	sum := sha256.Sum256([]byte(name))
	return hex.EncodeToString(sum[:])
}

func (d Dir) records() string { return filepath.Join(string(d), "records") }
func (d Dir) files() string   { return filepath.Join(string(d), "files") }

func (d Dir) recordPath(name string) string {
	return filepath.Join(d.records(), Hash(name)+".json")
}

// Write stores bytes that no object refers to yet and returns their file name
// for Commit.
func (d Dir) Write(r io.Reader) (string, error) {
	return writeNew(d.files(), r)
}

// Commit makes name refer to file, with info as its description. It deletes the
// bytes that name referred to before.
func (d Dir) Commit(name, file string, info any) error {
	previous, err := d.read(d.recordPath(name))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	raw, err := json.Marshal(info)
	if err != nil {
		return err
	}
	if err := d.writeRecord(name, record{File: file, Info: raw}); err != nil {
		return err
	}
	if previous.File != "" && previous.File != file {
		// The object is already replaced. Clean removes what is left here.
		_ = os.Remove(filepath.Join(d.files(), previous.File))
	}
	return nil
}

// Get fills info and returns the name of the data file. The error is
// fs.ErrNotExist when there is no such object.
func (d Dir) Get(name string, info any) (file string, err error) {
	r, err := d.read(d.recordPath(name))
	if err != nil {
		return "", err
	}
	return r.File, json.Unmarshal(r.Info, info)
}

// Read returns the bytes of a data file.
func (d Dir) Read(file string) ([]byte, error) {
	return os.ReadFile(filepath.Join(d.files(), file))
}

// Delete removes an object. The error is fs.ErrNotExist when there is none.
func (d Dir) Delete(name string) error {
	r, err := d.read(d.recordPath(name))
	if err != nil {
		return err
	}
	if err := os.Remove(d.recordPath(name)); err != nil {
		return err
	}
	_ = os.Remove(filepath.Join(d.files(), r.File))
	return nil
}

// List returns the description of every object, in no useful order.
func List[T any](d Dir) ([]T, error) {
	var infos []T
	err := d.each(func(r record) error {
		var info T
		infos = append(infos, info)
		return json.Unmarshal(r.Info, &infos[len(infos)-1])
	})
	return infos, err
}

// Clean prepares the directory at startup. It converts the objects of DevCloud
// v1.5.0 and earlier and deletes data files that a crash left without a record.
// rename, if not nil, corrects the names that those releases recorded.
func (d Dir) Clean(rename func(string) string) error {
	if err := d.convert(rename); err != nil {
		return err
	}
	used := map[string]bool{}
	if err := d.each(func(r record) error { used[r.File] = true; return nil }); err != nil {
		return err
	}
	entries, err := os.ReadDir(d.files())
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	for _, e := range entries {
		if !used[e.Name()] {
			if err := os.Remove(filepath.Join(d.files(), e.Name())); err != nil {
				return err
			}
		}
	}
	return nil
}

// convert moves objects from data/<name> and meta/<name>.json. A data file moves
// to a name that depends only on the object, so that a conversion cut short by
// a crash continues at the next start.
func (d Dir) convert(rename func(string) string) error {
	metaDir, dataDir := filepath.Join(string(d), "meta"), filepath.Join(string(d), "data")
	err := filepath.WalkDir(metaDir, func(path string, e fs.DirEntry, err error) error {
		if err != nil || e.IsDir() || !strings.HasSuffix(path, ".json") {
			return err
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		var info map[string]json.RawMessage
		var name string
		if json.Unmarshal(raw, &info) != nil || json.Unmarshal(info["name"], &name) != nil {
			return nil // cut short by a crash: the old release could not read it either
		}
		if rename != nil {
			name = rename(name)
			if info["name"], err = json.Marshal(name); err != nil {
				return err
			}
		}
		if raw, err = json.Marshal(info); err != nil {
			return err
		}
		rel, err := filepath.Rel(metaDir, strings.TrimSuffix(path, ".json"))
		if err != nil {
			return err
		}
		if err := os.MkdirAll(d.files(), 0o755); err != nil {
			return err
		}
		file := filepath.Join(d.files(), Hash(name))
		if err := os.Rename(filepath.Join(dataDir, rel), file); err != nil {
			if !errors.Is(err, fs.ErrNotExist) {
				return err
			}
			if _, err := os.Stat(file); err != nil {
				return nil // the object has no bytes
			}
		}
		if err := d.writeRecord(name, record{File: Hash(name), Info: raw}); err != nil {
			return err
		}
		return os.Remove(path)
	})
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	return err
}

func (d Dir) each(fn func(record) error) error {
	entries, err := os.ReadDir(d.records())
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	for _, e := range entries {
		if !strings.HasSuffix(e.Name(), ".json") {
			continue // a record that was being written
		}
		r, err := d.read(filepath.Join(d.records(), e.Name()))
		if err != nil {
			return err
		}
		if err := fn(r); err != nil {
			return err
		}
	}
	return nil
}

func (d Dir) read(path string) (r record, err error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return r, err
	}
	return r, json.Unmarshal(raw, &r)
}

func (d Dir) writeRecord(name string, r record) error {
	raw, err := json.Marshal(r)
	if err != nil {
		return err
	}
	tmp, err := writeNew(d.records(), strings.NewReader(string(raw)))
	if err != nil {
		return err
	}
	tmp = filepath.Join(d.records(), tmp)
	if err := os.Rename(tmp, d.recordPath(name)); err != nil {
		return errors.Join(err, os.Remove(tmp))
	}
	return nil
}

func writeNew(dir string, r io.Reader) (string, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", err
	}
	name := rand.Text()
	path := filepath.Join(dir, name)
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return "", err
	}
	_, err = io.Copy(f, r)
	if err = errors.Join(err, f.Close()); err != nil {
		return "", errors.Join(err, os.Remove(path))
	}
	return name, nil
}
