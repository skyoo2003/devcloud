// SPDX-License-Identifier: Apache-2.0

package blob

import (
	"crypto/md5"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/skyoo2003/devcloud/internal/shared/objectfiles"
)

var (
	ErrContainerNotFound      = errors.New("ContainerNotFound")
	ErrContainerAlreadyExists = errors.New("ContainerAlreadyExists")
	ErrBlobNotFound           = errors.New("BlobNotFound")
	ErrBlobAlreadyExists      = errors.New("BlobAlreadyExists")
	ErrConditionNotMet        = errors.New("ConditionNotMet")
	ErrInvalidName            = errors.New("InvalidName")
	ErrInvalidBlock           = errors.New("InvalidBlock")
)

type ContainerInfo struct {
	Name      string            `json:"name"`
	Account   string            `json:"account"`
	CreatedAt time.Time         `json:"createdAt"`
	ETag      string            `json:"etag"`
	Metadata  map[string]string `json:"metadata,omitempty"`
}

type BlobInfo struct {
	Name         string            `json:"name"`
	Container    string            `json:"container"`
	Account      string            `json:"account"`
	Size         int64             `json:"size"`
	ContentType  string            `json:"contentType"`
	MD5          string            `json:"md5"`
	ETag         string            `json:"etag"`
	CreatedAt    time.Time         `json:"createdAt"`
	LastModified time.Time         `json:"lastModified"`
	BlobType     string            `json:"blobType"`
	Metadata     map[string]string `json:"metadata,omitempty"`
}

type PutBlobOptions struct {
	ContentType string
	IfNoneMatch string
	IfMatch     string
	Metadata    map[string]string
}

type FileStore struct {
	mu      sync.RWMutex
	baseDir string
}

func NewFileStore(baseDir string) *FileStore {
	abs, err := filepath.Abs(baseDir)
	if err != nil {
		abs = filepath.Clean(baseDir)
	}
	cleaned := filepath.Clean(abs)
	_ = os.MkdirAll(cleaned, 0755)
	return &FileStore{baseDir: cleaned}
}

func (fs *FileStore) safeContainerDir(account, container string) (string, error) {
	if account == "" || container == "" || account == "." || container == "." {
		return "", ErrInvalidName
	}
	if strings.Contains(account, "..") || strings.Contains(account, "/") || strings.Contains(account, "\\") {
		return "", ErrInvalidName
	}
	if strings.Contains(container, "..") || strings.Contains(container, "/") || strings.Contains(container, "\\") {
		return "", ErrInvalidName
	}
	if !filepath.IsLocal(account) || !filepath.IsLocal(container) {
		return "", ErrInvalidName
	}

	dir := filepath.Clean(filepath.Join(fs.baseDir, account, container))
	basePrefix := fs.baseDir + string(filepath.Separator)
	if !strings.HasPrefix(dir, basePrefix) {
		return "", ErrInvalidName
	}
	rel, err := filepath.Rel(fs.baseDir, dir)
	if err != nil || !filepath.IsLocal(rel) || rel == "." {
		return "", ErrInvalidName
	}
	return dir, nil
}

func (fs *FileStore) CreateContainer(account, container string) (*ContainerInfo, error) {
	fs.mu.Lock()
	defer fs.mu.Unlock()

	dir, err := fs.safeContainerDir(account, container)
	if err != nil {
		return nil, err
	}

	metaFile := filepath.Join(dir, "container.json")
	if _, err := os.Stat(metaFile); err == nil {
		return nil, ErrContainerAlreadyExists
	}

	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, err
	}

	now := time.Now().UTC()
	etag := fmt.Sprintf("\"0x%X\"", now.UnixNano())
	info := &ContainerInfo{
		Name:      container,
		Account:   account,
		CreatedAt: now,
		ETag:      etag,
	}

	data, err := json.Marshal(info)
	if err != nil {
		return nil, err
	}
	if err := os.WriteFile(metaFile, data, 0644); err != nil {
		return nil, err
	}
	return info, nil
}

func (fs *FileStore) DeleteContainer(account, container string) error {
	fs.mu.Lock()
	defer fs.mu.Unlock()

	dir, err := fs.safeContainerDir(account, container)
	if err != nil {
		return err
	}

	metaFile := filepath.Join(dir, "container.json")
	if _, err := os.Stat(metaFile); os.IsNotExist(err) {
		return ErrContainerNotFound
	}

	return os.RemoveAll(dir)
}

func (fs *FileStore) GetContainer(account, container string) (*ContainerInfo, error) {
	fs.mu.RLock()
	defer fs.mu.RUnlock()

	dir, err := fs.safeContainerDir(account, container)
	if err != nil {
		return nil, err
	}

	metaFile := filepath.Join(dir, "container.json")
	data, err := os.ReadFile(metaFile)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, ErrContainerNotFound
		}
		return nil, err
	}

	var info ContainerInfo
	if err := json.Unmarshal(data, &info); err != nil {
		return nil, err
	}
	return &info, nil
}

func (fs *FileStore) ListContainers(account string) ([]ContainerInfo, error) {
	fs.mu.RLock()
	defer fs.mu.RUnlock()

	if account == "" || account == "." || strings.Contains(account, "..") || strings.Contains(account, "/") || strings.Contains(account, "\\") {
		return nil, ErrInvalidName
	}
	if !filepath.IsLocal(account) {
		return nil, ErrInvalidName
	}

	accountDir := filepath.Clean(filepath.Join(fs.baseDir, account))
	basePrefix := fs.baseDir + string(filepath.Separator)
	if !strings.HasPrefix(accountDir, basePrefix) {
		return nil, ErrInvalidName
	}
	rel, err := filepath.Rel(fs.baseDir, accountDir)
	if err != nil || !filepath.IsLocal(rel) || rel == "." {
		return nil, ErrInvalidName
	}

	entries, err := os.ReadDir(accountDir)
	if err != nil {
		if os.IsNotExist(err) {
			return []ContainerInfo{}, nil
		}
		return nil, err
	}

	var list []ContainerInfo
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		metaFile := filepath.Join(accountDir, entry.Name(), "container.json")
		data, err := os.ReadFile(metaFile)
		if err != nil {
			continue
		}
		var info ContainerInfo
		if err := json.Unmarshal(data, &info); err == nil {
			list = append(list, info)
		}
	}
	return list, nil
}

func (fs *FileStore) PutBlob(account, container, blob string, contentType string, r io.Reader) (*BlobInfo, error) {
	return fs.PutBlobWithOptions(account, container, blob, PutBlobOptions{ContentType: contentType}, r)
}

func (fs *FileStore) PutBlobWithOptions(account, container, blob string, opts PutBlobOptions, r io.Reader) (*BlobInfo, error) {
	fs.mu.Lock()
	defer fs.mu.Unlock()

	dir, err := fs.objects(account, container, blob)
	if err != nil {
		return nil, err
	}
	createdAt, err := checkConditions(dir, blob, opts)
	if err != nil {
		return nil, err
	}
	return save(dir, account, container, blob, opts, createdAt, r)
}

// objects returns the blobs of an existing container.
func (fs *FileStore) objects(account, container, blob string) (objectfiles.Dir, error) {
	dir, err := fs.safeContainerDir(account, container)
	if err != nil {
		return "", err
	}
	if _, err := os.Stat(filepath.Join(dir, "container.json")); os.IsNotExist(err) {
		return "", ErrContainerNotFound
	}
	if blob == "" {
		return "", ErrInvalidName
	}
	return objectfiles.Dir(dir), nil
}

// checkConditions returns the creation time of the blob that a write replaces,
// or the zero time.
func checkConditions(dir objectfiles.Dir, blob string, opts PutBlobOptions) (time.Time, error) {
	existing, _, err := find(dir, blob)
	if err != nil && !errors.Is(err, ErrBlobNotFound) {
		return time.Time{}, err
	}
	if opts.IfNoneMatch == "*" && existing != nil {
		return time.Time{}, ErrBlobAlreadyExists
	}
	if opts.IfMatch != "" && (existing == nil || existing.ETag != opts.IfMatch) {
		return time.Time{}, ErrConditionNotMet
	}
	if existing == nil {
		return time.Time{}, nil
	}
	return existing.CreatedAt, nil
}

func find(dir objectfiles.Dir, blob string) (*BlobInfo, string, error) {
	var info BlobInfo
	file, err := dir.Get(blob, &info)
	if errors.Is(err, os.ErrNotExist) {
		return nil, "", ErrBlobNotFound
	}
	if err != nil {
		return nil, "", err
	}
	return &info, file, nil
}

func save(dir objectfiles.Dir, account, container, blob string, opts PutBlobOptions, createdAt time.Time, r io.Reader) (*BlobInfo, error) {
	hasher := md5.New()
	counter := &countingWriter{}
	file, err := dir.Write(io.TeeReader(r, io.MultiWriter(hasher, counter)))
	if err != nil {
		return nil, err
	}

	now := time.Now().UTC()
	contentType := opts.ContentType
	if contentType == "" {
		contentType = "application/octet-stream"
	}
	if createdAt.IsZero() {
		createdAt = now
	}
	info := &BlobInfo{
		Name:         blob,
		Container:    container,
		Account:      account,
		Size:         counter.n,
		ContentType:  contentType,
		MD5:          hex.EncodeToString(hasher.Sum(nil)),
		ETag:         fmt.Sprintf("\"0x%X\"", now.UnixNano()),
		CreatedAt:    createdAt,
		LastModified: now,
		BlobType:     "BlockBlob",
		Metadata:     opts.Metadata,
	}
	if err := dir.Commit(blob, file, info); err != nil {
		return nil, err
	}
	return info, nil
}

type countingWriter struct{ n int64 }

func (w *countingWriter) Write(p []byte) (int, error) {
	w.n += int64(len(p))
	return len(p), nil
}

func (fs *FileStore) StageBlock(account, container, blob, blockID string, r io.Reader) error {
	fs.mu.Lock()
	defer fs.mu.Unlock()

	dir, err := fs.objects(account, container, blob)
	if err != nil {
		return err
	}
	if blockID == "" {
		return ErrInvalidName
	}
	path := blockPath(dir, blob, blockID)
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		return err
	}
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	_, err = io.Copy(f, r)
	return errors.Join(err, f.Close())
}

func blockPath(dir objectfiles.Dir, blob, blockID string) string {
	return filepath.Join(string(dir), "blocks", objectfiles.Hash(blob), objectfiles.Hash(blockID)+".block")
}

func (fs *FileStore) CommitBlockList(account, container, blob string, blockIDs []string, opts PutBlobOptions) (*BlobInfo, error) {
	fs.mu.Lock()
	defer fs.mu.Unlock()

	dir, err := fs.objects(account, container, blob)
	if err != nil {
		return nil, err
	}
	createdAt, err := checkConditions(dir, blob, opts)
	if err != nil {
		return nil, err
	}
	for _, id := range blockIDs {
		if _, err := os.Stat(blockPath(dir, blob, id)); os.IsNotExist(err) {
			return nil, ErrInvalidBlock
		}
	}

	// One block is open at a time, because a blob can have thousands.
	pr, pw := io.Pipe()
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = pw.CloseWithError(copyBlocks(pw, dir, blob, blockIDs))
	}()
	info, err := save(dir, account, container, blob, opts, createdAt, pr)
	_ = pr.Close() // ends the goroutine if save gave up early
	<-done
	if err != nil {
		return nil, err
	}
	_ = os.RemoveAll(filepath.Dir(blockPath(dir, blob, "")))
	return info, nil
}

func copyBlocks(w io.Writer, dir objectfiles.Dir, blob string, blockIDs []string) error {
	for _, id := range blockIDs {
		f, err := os.Open(blockPath(dir, blob, id))
		if err != nil {
			return err
		}
		_, err = io.Copy(w, f)
		_ = f.Close()
		if err != nil {
			return err
		}
	}
	return nil
}

func (fs *FileStore) SetBlobMetadata(account, container, blob string, metadata map[string]string) (*BlobInfo, error) {
	fs.mu.Lock()
	defer fs.mu.Unlock()

	dir, err := fs.objects(account, container, blob)
	if err != nil {
		return nil, err
	}
	info, file, err := find(dir, blob)
	if err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	info.Metadata = metadata
	info.LastModified = now
	info.ETag = fmt.Sprintf("\"0x%X\"", now.UnixNano())
	if err := dir.Commit(blob, file, info); err != nil {
		return nil, err
	}
	return info, nil
}

func (fs *FileStore) SetContainerMetadata(account, container string, metadata map[string]string) (*ContainerInfo, error) {
	fs.mu.Lock()
	defer fs.mu.Unlock()

	containerDir, err := fs.safeContainerDir(account, container)
	if err != nil {
		return nil, err
	}
	metaFile := filepath.Join(containerDir, "container.json")
	data, err := os.ReadFile(metaFile)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, ErrContainerNotFound
		}
		return nil, err
	}

	var info ContainerInfo
	if err := json.Unmarshal(data, &info); err != nil {
		return nil, err
	}

	info.Metadata = metadata
	info.ETag = fmt.Sprintf("\"0x%X\"", time.Now().UTC().UnixNano())

	newBytes, err := json.Marshal(&info)
	if err != nil {
		return nil, err
	}
	if err := os.WriteFile(metaFile, newBytes, 0644); err != nil {
		return nil, err
	}
	return &info, nil
}

func (fs *FileStore) GetBlob(account, container, blob string) (*BlobInfo, []byte, error) {
	fs.mu.RLock()
	defer fs.mu.RUnlock()

	dir, err := fs.objects(account, container, blob)
	if err != nil {
		return nil, nil, err
	}
	info, file, err := find(dir, blob)
	if err != nil {
		return nil, nil, err
	}
	data, err := dir.Read(file)
	if err != nil {
		return nil, nil, err
	}
	return info, data, nil
}

func (fs *FileStore) GetBlobProperties(account, container, blob string) (*BlobInfo, error) {
	fs.mu.RLock()
	defer fs.mu.RUnlock()

	dir, err := fs.objects(account, container, blob)
	if err != nil {
		return nil, err
	}
	info, _, err := find(dir, blob)
	return info, err
}

func (fs *FileStore) DeleteBlob(account, container, blob string) error {
	fs.mu.Lock()
	defer fs.mu.Unlock()

	dir, err := fs.objects(account, container, blob)
	if err != nil {
		return err
	}
	if err := dir.Delete(blob); errors.Is(err, os.ErrNotExist) {
		return ErrBlobNotFound
	} else if err != nil {
		return err
	}
	return nil
}

func (fs *FileStore) ListBlobs(account, container string) ([]BlobInfo, error) {
	fs.mu.RLock()
	defer fs.mu.RUnlock()

	dir, err := fs.safeContainerDir(account, container)
	if err != nil {
		return nil, err
	}
	if _, err := os.Stat(filepath.Join(dir, "container.json")); os.IsNotExist(err) {
		return nil, ErrContainerNotFound
	}
	blobs, err := objectfiles.List[BlobInfo](objectfiles.Dir(dir))
	if err != nil {
		return nil, err
	}
	sort.Slice(blobs, func(i, j int) bool { return blobs[i].Name < blobs[j].Name })
	return blobs, nil
}

// Clean prepares every container at startup. DevCloud v1.5.0 and earlier
// recorded blob names as they stood in the URL, so they are decoded here.
func (fs *FileStore) Clean() error {
	containers, err := filepath.Glob(filepath.Join(fs.baseDir, "*", "*", "container.json"))
	if err != nil {
		return err
	}
	for _, file := range containers {
		if err := objectfiles.Dir(filepath.Dir(file)).Clean(func(name string) string {
			if decoded, err := url.PathUnescape(name); err == nil {
				return decoded
			}
			return name
		}); err != nil {
			return err
		}
	}
	return nil
}
