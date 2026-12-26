// SPDX-License-Identifier: Apache-2.0

package blob

import (
	"bytes"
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

	"github.com/skyoo2003/devcloud/internal/shared"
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
	ErrInvalidBlobType        = errors.New("InvalidBlobType")
	ErrNotModified            = errors.New("NotModified")
	ErrSourceConditionNotMet  = errors.New("SourceConditionNotMet")
	ErrAppendPosition         = errors.New("AppendPositionConditionNotMet")
	ErrMaxBlobSize            = errors.New("MaxBlobSizeConditionNotMet")
	ErrTooManyBlocks          = errors.New("BlockCountExceedsLimit")
)

type ContainerInfo struct {
	Name      string            `json:"name"`
	Account   string            `json:"account"`
	CreatedAt time.Time         `json:"createdAt"`
	ETag      string            `json:"etag"`
	Metadata  map[string]string `json:"metadata,omitempty"`
}

type BlobInfo struct {
	Name      string `json:"name"`
	Container string `json:"container"`
	Account   string `json:"account"`
	Size      int64  `json:"size"`
	Properties
	ETag         string            `json:"etag"`
	CreatedAt    time.Time         `json:"createdAt"`
	LastModified time.Time         `json:"lastModified"`
	BlobType     string            `json:"blobType"`
	Metadata     map[string]string `json:"metadata,omitempty"`
	Blocks       int               `json:"blocks,omitempty"` // of an append blob
	Copy         *CopyInfo         `json:"copy,omitempty"`
}

// Properties are the headers that a client sets and gets back.
type Properties struct {
	ContentType        string `json:"contentType"`
	MD5                string `json:"md5"` // hex if DevCloud computed it, base64 if a client set it
	CacheControl       string `json:"cacheControl,omitempty"`
	ContentEncoding    string `json:"contentEncoding,omitempty"`
	ContentLanguage    string `json:"contentLanguage,omitempty"`
	ContentDisposition string `json:"contentDisposition,omitempty"`
}

// CopyInfo describes the Copy Blob call that made a blob.
type CopyInfo struct {
	ID        string    `json:"id"`
	Source    string    `json:"source"`
	Completed time.Time `json:"completed"`
}

// CopySource is the blob that Copy Blob reads.
type CopySource struct {
	URL, Container, Blob string
	Conditions
}

type PutBlobOptions struct {
	Properties
	Conditions
	BlobType string // BlockBlob if empty
	Metadata map[string]string
}

// Conditions are the conditional headers of a request.
type Conditions struct {
	IfMatch           string
	IfNoneMatch       string
	IfModifiedSince   time.Time
	IfUnmodifiedSince time.Time
}

// check applies the conditions to a blob, which is nil if there is none. When a
// read has several conditions, If-None-Match or If-Modified-Since is enough. A
// write ignores a date next to an ETag condition.
func (c Conditions) check(blob *BlobInfo, write bool) error {
	if c.IfMatch != "" && (blob == nil || !matchesETag(c.IfMatch, blob.ETag)) {
		return ErrConditionNotMet
	}
	if blob == nil {
		return nil
	}
	modified := blob.LastModified.Truncate(time.Second) // the precision of the headers
	if !c.IfUnmodifiedSince.IsZero() && modified.After(c.IfUnmodifiedSince) && (!write || c.IfMatch == "") {
		return ErrConditionNotMet
	}
	same := c.IfNoneMatch != "" && matchesETag(c.IfNoneMatch, blob.ETag)
	old := !c.IfModifiedSince.IsZero() && !modified.After(c.IfModifiedSince)
	if same && (write || old || c.IfModifiedSince.IsZero()) || old && c.IfNoneMatch == "" {
		if write {
			return ErrConditionNotMet
		}
		return ErrNotModified
	}
	return nil
}

func matchesETag(condition, etag string) bool {
	for _, tag := range strings.Split(condition, ",") {
		tag = strings.TrimSpace(tag)
		if tag == "*" || strings.Trim(tag, `"`) == strings.Trim(etag, `"`) {
			return true
		}
	}
	return false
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

	now := shared.UniqueTime()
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

func (fs *FileStore) DeleteContainer(account, container string, conds Conditions) error {
	fs.mu.Lock()
	defer fs.mu.Unlock()

	dir, err := fs.safeContainerDir(account, container)
	if err != nil {
		return err
	}

	info, err := readContainer(dir)
	if err != nil {
		return err
	}
	if err := conds.check(&BlobInfo{ETag: info.ETag, LastModified: info.CreatedAt}, true); err != nil {
		return err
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
	return readContainer(dir)
}

func readContainer(dir string) (*ContainerInfo, error) {
	data, err := os.ReadFile(filepath.Join(dir, "container.json"))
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
	return fs.PutBlobWithOptions(account, container, blob, PutBlobOptions{Properties: Properties{ContentType: contentType}}, r)
}

func (fs *FileStore) PutBlobWithOptions(account, container, blob string, opts PutBlobOptions, r io.Reader) (*BlobInfo, error) {
	fs.mu.Lock()
	defer fs.mu.Unlock()

	dir, err := fs.objects(account, container, blob)
	if err != nil {
		return nil, err
	}
	existing, err := checkConditions(dir, blob, opts)
	if err != nil {
		return nil, err
	}
	return save(dir, account, container, blob, opts, existing.CreatedAt, r)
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

// checkConditions returns the blob that a write replaces, or an empty one.
func checkConditions(dir objectfiles.Dir, blob string, opts PutBlobOptions) (*BlobInfo, error) {
	existing, _, err := find(dir, blob)
	if errors.Is(err, ErrBlobNotFound) {
		return &BlobInfo{}, opts.check(nil, true)
	}
	if err != nil {
		return nil, err
	}
	if opts.IfNoneMatch == "*" {
		return nil, ErrBlobAlreadyExists
	}
	return existing, opts.check(existing, true)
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

func (b *BlobInfo) isAppend() bool { return b.BlobType == "AppendBlob" }

func (b *BlobInfo) blobType() string {
	if b.isAppend() {
		return "AppendBlob"
	}
	return "BlockBlob"
}

func save(dir objectfiles.Dir, account, container, blob string, opts PutBlobOptions, createdAt time.Time, r io.Reader) (*BlobInfo, error) {
	hasher := md5.New()
	counter := &countingWriter{}
	file, err := dir.Write(io.TeeReader(r, io.MultiWriter(hasher, counter)))
	if err != nil {
		return nil, err
	}

	now := shared.UniqueTime()
	props := opts.Properties
	if props.ContentType == "" {
		props.ContentType = "application/octet-stream"
	}
	if props.MD5 == "" && opts.BlobType != "AppendBlob" {
		props.MD5 = hex.EncodeToString(hasher.Sum(nil))
	}
	if opts.BlobType == "" {
		opts.BlobType = "BlockBlob"
	}
	if createdAt.IsZero() {
		createdAt = now
	}
	info := &BlobInfo{
		Name:         blob,
		Container:    container,
		Account:      account,
		Size:         counter.n,
		Properties:   props,
		ETag:         newETag(now),
		CreatedAt:    createdAt,
		LastModified: now,
		BlobType:     opts.BlobType,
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
	if existing, _, err := find(dir, blob); err == nil && existing.isAppend() {
		return ErrInvalidBlobType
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
	existing, err := checkConditions(dir, blob, opts)
	if err != nil {
		return nil, err
	}
	if existing.isAppend() {
		return nil, ErrInvalidBlobType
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
	info, err := save(dir, account, container, blob, opts, existing.CreatedAt, pr)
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

// CopyBlob replaces a blob with the bytes, properties and metadata of another
// one. Metadata in opts replaces that of the source.
func (fs *FileStore) CopyBlob(account, container, blob string, source CopySource, opts PutBlobOptions) (*BlobInfo, error) {
	fs.mu.Lock()
	defer fs.mu.Unlock()

	dir, err := fs.objects(account, container, blob)
	if err != nil {
		return nil, err
	}
	fromDir, err := fs.objects(account, source.Container, source.Blob)
	if err != nil {
		return nil, err
	}
	from, file, err := find(fromDir, source.Blob)
	if err != nil {
		return nil, err
	}
	if err := source.check(from, true); err != nil {
		return nil, ErrSourceConditionNotMet
	}
	existing, err := checkConditions(dir, blob, opts)
	if err != nil {
		return nil, err
	}
	if existing.Name != "" && existing.isAppend() != from.isAppend() {
		return nil, ErrInvalidBlobType
	}
	data, err := fromDir.Read(file)
	if err != nil {
		return nil, err
	}
	now := shared.UniqueTime()
	info := *from
	info.Name, info.Container = blob, container
	info.LastModified, info.ETag, info.CreatedAt = now, newETag(now), now
	if existing.Name != "" {
		info.CreatedAt = existing.CreatedAt
	}
	if len(opts.Metadata) > 0 {
		info.Metadata = opts.Metadata
	}
	info.Copy = &CopyInfo{ID: randomRequestID(), Source: source.URL, Completed: now}
	return &info, replace(dir, blob, bytes.NewReader(data), &info)
}

// AppendBlock adds data to the end of an append blob and returns the offset it
// starts at. A negative position or maxSize is no condition.
//
// shortcut: each call rewrites the blob, so that a crash leaves the old or the
// new one. Append in place when blobs of many megabytes grow in small steps.
func (fs *FileStore) AppendBlock(account, container, blob string, data []byte, conds Conditions, position, maxSize int64) (*BlobInfo, int64, error) {
	fs.mu.Lock()
	defer fs.mu.Unlock()

	dir, err := fs.objects(account, container, blob)
	if err != nil {
		return nil, 0, err
	}
	info, file, err := find(dir, blob)
	if err != nil {
		return nil, 0, err
	}
	if err := conds.check(info, true); err != nil {
		return nil, 0, err
	}
	offset := info.Size
	switch {
	case !info.isAppend():
		return nil, 0, ErrInvalidBlobType
	case position >= 0 && position != offset:
		return nil, 0, ErrAppendPosition
	case maxSize >= 0 && offset+int64(len(data)) > maxSize:
		return nil, 0, ErrMaxBlobSize
	case info.Blocks >= 50000:
		return nil, 0, ErrTooManyBlocks
	}
	old, err := dir.Read(file)
	if err != nil {
		return nil, 0, err
	}
	info.Size += int64(len(data))
	info.Blocks++
	info.LastModified = shared.UniqueTime()
	info.ETag = newETag(info.LastModified)
	return info, offset, replace(dir, blob, io.MultiReader(bytes.NewReader(old), bytes.NewReader(data)), info)
}

func replace(dir objectfiles.Dir, blob string, r io.Reader, info *BlobInfo) error {
	file, err := dir.Write(r)
	if err != nil {
		return err
	}
	return dir.Commit(blob, file, info)
}

func newETag(now time.Time) string { return fmt.Sprintf("\"0x%X\"", now.UnixNano()) }

func (fs *FileStore) SetBlobMetadata(account, container, blob string, metadata map[string]string, conds Conditions) (*BlobInfo, error) {
	return fs.update(account, container, blob, conds, func(info *BlobInfo) { info.Metadata = metadata })
}

func (fs *FileStore) SetBlobProperties(account, container, blob string, props Properties, conds Conditions) (*BlobInfo, error) {
	return fs.update(account, container, blob, conds, func(info *BlobInfo) {
		info.Copy = nil
		if props != (Properties{}) {
			info.Properties = props
		}
	})
}

// update changes the description of a blob and keeps its bytes.
func (fs *FileStore) update(account, container, blob string, conds Conditions, change func(*BlobInfo)) (*BlobInfo, error) {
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
	if err := conds.check(info, true); err != nil {
		return nil, err
	}
	change(info)
	info.LastModified = shared.UniqueTime()
	info.ETag = newETag(info.LastModified)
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
	info.ETag = fmt.Sprintf("\"0x%X\"", shared.UniqueTime().UnixNano())

	newBytes, err := json.Marshal(&info)
	if err != nil {
		return nil, err
	}
	if err := os.WriteFile(metaFile, newBytes, 0644); err != nil {
		return nil, err
	}
	return &info, nil
}

func (fs *FileStore) GetBlob(account, container, blob string, conds Conditions) (*BlobInfo, []byte, error) {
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
	if err := conds.check(info, false); err != nil {
		return nil, nil, err
	}
	data, err := dir.Read(file)
	if err != nil {
		return nil, nil, err
	}
	return info, data, nil
}

func (fs *FileStore) GetBlobProperties(account, container, blob string, conds Conditions) (*BlobInfo, error) {
	fs.mu.RLock()
	defer fs.mu.RUnlock()

	dir, err := fs.objects(account, container, blob)
	if err != nil {
		return nil, err
	}
	info, _, err := find(dir, blob)
	if err != nil {
		return nil, err
	}
	return info, conds.check(info, false)
}

// DeleteBlob checks the conditions and then deletes the blob, unless keep is set.
func (fs *FileStore) DeleteBlob(account, container, blob string, conds Conditions, keep bool) error {
	fs.mu.Lock()
	defer fs.mu.Unlock()

	dir, err := fs.objects(account, container, blob)
	if err != nil {
		return err
	}
	info, _, err := find(dir, blob)
	if err != nil {
		return err
	}
	if err := conds.check(info, true); err != nil || keep {
		return err
	}
	return dir.Delete(blob)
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
