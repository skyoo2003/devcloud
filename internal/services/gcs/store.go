// SPDX-License-Identifier: Apache-2.0

package gcs

import (
	"bytes"
	"crypto/md5"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/skyoo2003/devcloud/internal/shared"
	"github.com/skyoo2003/devcloud/internal/shared/objectfiles"
)

var (
	ErrBucketNotFound      = errors.New("notFound: bucket not found")
	ErrBucketAlreadyExists = errors.New("conflict: bucket already exists")
	ErrBucketNotEmpty      = errors.New("conflict: bucket is not empty")
	ErrObjectNotFound      = errors.New("notFound: object not found")
	ErrConditionNotMet     = errors.New("conditionNotMet: precondition failed")
	ErrInvalidName         = errors.New("invalid: invalid bucket or object name")
)

type BucketInfo struct {
	Kind          string    `json:"kind"`
	ID            string    `json:"id"`
	Name          string    `json:"name"`
	ProjectNumber string    `json:"projectNumber,omitempty"`
	Location      string    `json:"location"`
	StorageClass  string    `json:"storageClass"`
	TimeCreated   time.Time `json:"timeCreated"`
	Updated       time.Time `json:"updated"`
	ETag          string    `json:"etag"`
}

type ObjectInfo struct {
	Kind        string            `json:"kind"`
	ID          string            `json:"id"`
	Name        string            `json:"name"`
	Bucket      string            `json:"bucket"`
	Size        int64             `json:"size,string"`
	ContentType string            `json:"contentType"`
	MD5Hash     string            `json:"md5Hash"`
	CRC32c      string            `json:"crc32c"`
	ETag        string            `json:"etag"`
	TimeCreated time.Time         `json:"timeCreated"`
	Updated     time.Time         `json:"updated"`
	Metadata    map[string]string `json:"metadata,omitempty"`

	Generation     int64 `json:"generation,string"`
	Metageneration int64 `json:"metageneration,string"` // always 1: nothing changes metadata alone
}

// complete adds what records of DevCloud v1.8.0 and earlier do not have. Their
// ETag is the time of the upload, which is the generation too.
func (o *ObjectInfo) complete() {
	if o.Generation == 0 {
		var err error
		if o.Generation, err = strconv.ParseInt(strings.Trim(o.ETag, `"`), 10, 64); err != nil {
			o.Generation = o.Updated.UnixNano()
		}
		o.Metageneration = 1
	}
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

func (fs *FileStore) safeBucketDir(project, bucket string) (string, error) {
	if project == "" {
		project = "default"
	}
	if bucket == "" || bucket == "." || strings.Contains(bucket, "..") || strings.Contains(bucket, "/") || strings.Contains(bucket, "\\") {
		return "", ErrInvalidName
	}
	// A project such as "." or "default/b" is local but names another bucket's directory.
	if !filepath.IsLocal(bucket) || !filepath.IsLocal(project) || project == "." || strings.ContainsAny(project, "/\\") {
		return "", ErrInvalidName
	}

	dir := filepath.Clean(filepath.Join(fs.baseDir, project, bucket))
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

// findBucket returns the directory of an existing bucket. Bucket names are
// global, and clients name the project only when they create or list buckets, so
// the project only settles which one is meant if two projects of an older
// release have the same bucket.
func (fs *FileStore) findBucket(project, bucket string) (string, error) {
	dir, err := fs.safeBucketDir(project, bucket)
	if err != nil {
		return "", err
	}
	if _, err := os.Stat(filepath.Join(dir, "bucket.json")); err == nil {
		return dir, nil
	}
	projects, err := os.ReadDir(fs.baseDir)
	if err != nil {
		return "", err
	}
	for _, p := range projects {
		dir, err := fs.safeBucketDir(p.Name(), bucket)
		if err != nil {
			return "", err
		}
		if _, err := os.Stat(filepath.Join(dir, "bucket.json")); err == nil {
			return dir, nil
		}
	}
	return "", ErrBucketNotFound
}

func (fs *FileStore) objects(project, bucket string) (objectfiles.Dir, error) {
	dir, err := fs.findBucket(project, bucket)
	return objectfiles.Dir(dir), err
}

func (fs *FileStore) CreateBucket(project, bucket, location, storageClass string) (*BucketInfo, error) {
	fs.mu.Lock()
	defer fs.mu.Unlock()

	dir, err := fs.safeBucketDir(project, bucket)
	if err != nil {
		return nil, err
	}

	metaFile := filepath.Join(dir, "bucket.json")
	if _, err := fs.findBucket(project, bucket); err == nil {
		return nil, ErrBucketAlreadyExists
	} else if !errors.Is(err, ErrBucketNotFound) {
		return nil, err
	}

	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, err
	}

	if location == "" {
		location = "US"
	}
	if storageClass == "" {
		storageClass = "STANDARD"
	}
	now := shared.UniqueTime()
	info := &BucketInfo{
		Kind:         "storage#bucket",
		ID:           bucket,
		Name:         bucket,
		Location:     location,
		StorageClass: storageClass,
		TimeCreated:  now,
		Updated:      now,
		ETag:         fmt.Sprintf("\"%d\"", now.UnixNano()),
	}

	raw, err := json.MarshalIndent(info, "", "  ")
	if err != nil {
		return nil, err
	}
	if err := os.WriteFile(metaFile, raw, 0644); err != nil {
		return nil, err
	}
	return info, nil
}

func (fs *FileStore) GetBucket(project, bucket string) (*BucketInfo, error) {
	fs.mu.RLock()
	defer fs.mu.RUnlock()

	dir, err := fs.findBucket(project, bucket)
	if err != nil {
		return nil, err
	}

	metaFile := filepath.Join(dir, "bucket.json")
	raw, err := os.ReadFile(metaFile)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, ErrBucketNotFound
		}
		return nil, err
	}

	var info BucketInfo
	if err := json.Unmarshal(raw, &info); err != nil {
		return nil, err
	}
	return &info, nil
}

func (fs *FileStore) DeleteBucket(project, bucket string) error {
	fs.mu.Lock()
	defer fs.mu.Unlock()

	dir, err := fs.findBucket(project, bucket)
	if err != nil {
		return err
	}
	objects, err := objectfiles.List[ObjectInfo](objectfiles.Dir(dir))
	if err != nil {
		return err
	}
	if len(objects) > 0 {
		return ErrBucketNotEmpty
	}
	return os.RemoveAll(dir)
}

func (fs *FileStore) ListBuckets(project string) ([]BucketInfo, error) {
	fs.mu.RLock()
	defer fs.mu.RUnlock()

	if project == "" {
		project = "default"
	}
	if project == "." || strings.Contains(project, "..") || strings.Contains(project, "/") || strings.Contains(project, "\\") {
		return nil, ErrInvalidName
	}
	if !filepath.IsLocal(project) {
		return nil, ErrInvalidName
	}

	projDir := filepath.Clean(filepath.Join(fs.baseDir, project))
	basePrefix := fs.baseDir + string(filepath.Separator)
	if !strings.HasPrefix(projDir, basePrefix) {
		return nil, ErrInvalidName
	}
	rel, err := filepath.Rel(fs.baseDir, projDir)
	if err != nil || !filepath.IsLocal(rel) || rel == "." {
		return nil, ErrInvalidName
	}

	entries, err := os.ReadDir(projDir)
	if err != nil {
		if os.IsNotExist(err) {
			return []BucketInfo{}, nil
		}
		return nil, err
	}

	var list []BucketInfo
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		bucketName := entry.Name()
		dir, err := fs.safeBucketDir(project, bucketName)
		if err != nil {
			continue
		}
		metaFile := filepath.Clean(filepath.Join(dir, "bucket.json"))
		if !strings.HasPrefix(metaFile, dir+string(filepath.Separator)) {
			continue
		}
		relMeta, err := filepath.Rel(dir, metaFile)
		if err != nil || !filepath.IsLocal(relMeta) {
			continue
		}
		raw, err := os.ReadFile(metaFile)
		if err == nil {
			var info BucketInfo
			if json.Unmarshal(raw, &info) == nil {
				list = append(list, info)
			}
		}
	}
	sort.Slice(list, func(i, j int) bool {
		return list[i].Name < list[j].Name
	})
	return list, nil
}

func computeMD5Base64(data []byte) string {
	sum := md5.Sum(data)
	return base64.StdEncoding.EncodeToString(sum[:])
}

func computeCRC32cBase64(data []byte) string {
	table := crc32.MakeTable(crc32.Castagnoli)
	checksum := crc32.Checksum(data, table)
	b := make([]byte, 4)
	binary.BigEndian.PutUint32(b, checksum)
	return base64.StdEncoding.EncodeToString(b)
}

func (fs *FileStore) PutObject(project, bucket, object, contentType string, data []byte, metadata map[string]string, conds conditions) (*ObjectInfo, error) {
	fs.mu.Lock()
	defer fs.mu.Unlock()

	dir, err := fs.objects(project, bucket)
	if err != nil {
		return nil, err
	}
	if object == "" {
		return nil, ErrInvalidName
	}
	_, live, _, err := fs.findObject(project, bucket, object)
	if err != nil && !errors.Is(err, ErrObjectNotFound) {
		return nil, err
	}
	if err := conds.check(live); err != nil {
		return nil, err
	}
	file, err := dir.Write(bytes.NewReader(data))
	if err != nil {
		return nil, err
	}

	if contentType == "" {
		contentType = "application/octet-stream"
	}
	now := shared.UniqueTime()
	info := &ObjectInfo{
		Kind:        "storage#object",
		ID:          fmt.Sprintf("%s/%s/%d", bucket, object, now.UnixNano()),
		Name:        object,
		Bucket:      bucket,
		Size:        int64(len(data)),
		ContentType: contentType,
		MD5Hash:     computeMD5Base64(data),
		CRC32c:      computeCRC32cBase64(data),
		ETag:        fmt.Sprintf("\"%d\"", now.UnixNano()),
		TimeCreated: now,
		Updated:     now,
		Metadata:    metadata,

		Generation:     now.UnixNano(),
		Metageneration: 1,
	}

	if err := dir.Commit(object, file, info); err != nil {
		return nil, err
	}
	return info, nil
}

func (fs *FileStore) GetObject(project, bucket, object string, conds conditions) (*ObjectInfo, []byte, error) {
	fs.mu.RLock()
	defer fs.mu.RUnlock()

	dir, info, file, err := fs.findObject(project, bucket, object)
	if err != nil {
		return nil, nil, err
	}
	if err := conds.check(info); err != nil {
		return nil, nil, err
	}
	data, err := dir.Read(file)
	if err != nil {
		return nil, nil, err
	}
	return info, data, nil
}

func (fs *FileStore) findObject(project, bucket, object string) (objectfiles.Dir, *ObjectInfo, string, error) {
	dir, err := fs.objects(project, bucket)
	if err != nil {
		return "", nil, "", err
	}
	var info ObjectInfo
	file, err := dir.Get(object, &info)
	if errors.Is(err, os.ErrNotExist) {
		return "", nil, "", ErrObjectNotFound
	} else if err != nil {
		return "", nil, "", err
	}
	info.complete()
	return dir, &info, file, nil
}

func (fs *FileStore) GetObjectMetadata(project, bucket, object string, conds conditions) (*ObjectInfo, error) {
	fs.mu.RLock()
	defer fs.mu.RUnlock()

	_, info, _, err := fs.findObject(project, bucket, object)
	if err != nil {
		return nil, err
	}
	return info, conds.check(info)
}

func (fs *FileStore) DeleteObject(project, bucket, object string, conds conditions) error {
	fs.mu.Lock()
	defer fs.mu.Unlock()

	dir, info, _, err := fs.findObject(project, bucket, object)
	if err != nil {
		return err
	}
	if err := conds.check(info); err != nil {
		return err
	}
	return dir.Delete(object)
}

// ListObjects returns the objects of a bucket in the order of their names.
func (fs *FileStore) ListObjects(project, bucket string) ([]ObjectInfo, error) {
	fs.mu.RLock()
	defer fs.mu.RUnlock()

	dir, err := fs.objects(project, bucket)
	if err != nil {
		return nil, err
	}
	objects, err := objectfiles.List[ObjectInfo](dir)
	if err != nil {
		return nil, err
	}
	for i := range objects {
		objects[i].complete()
	}
	sort.Slice(objects, func(i, j int) bool {
		return objects[i].Name < objects[j].Name
	})
	return objects, nil
}

// Clean prepares every bucket at startup.
func (fs *FileStore) Clean() error {
	buckets, err := filepath.Glob(filepath.Join(fs.baseDir, "*", "*", "bucket.json"))
	if err != nil {
		return err
	}
	for _, file := range buckets {
		if err := objectfiles.Dir(filepath.Dir(file)).Clean(nil); err != nil {
			return err
		}
	}
	return nil
}
