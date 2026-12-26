// SPDX-License-Identifier: Apache-2.0

package s3

import (
	"database/sql"
	"errors"
	"strings"
	"time"

	"github.com/skyoo2003/devcloud/internal/storage/sqlite"
)

// Sentinel errors.
var (
	ErrBucketAlreadyExists = errors.New("bucket already exists")
	ErrBucketNotFound      = errors.New("bucket not found")
	ErrObjectNotFound      = errors.New("object not found")
	ErrUploadNotFound      = errors.New("multipart upload not found")
)

// BucketInfo holds metadata about an S3 bucket.
type BucketInfo struct {
	Name      string
	Region    string
	AccountID string
	CreatedAt time.Time
}

// ObjectMeta holds metadata about an S3 object.
type ObjectMeta struct {
	Bucket       string
	Key          string
	Size         int64
	ContentType  string
	ETag         string
	AccountID    string
	LastModified time.Time
	// File names the object's bytes in the FileStore. It is empty for an object
	// that v1.5.0 or earlier wrote, whose bytes are at <bucket>/<key>.
	File    string
	Headers objectHeaders
	// Tags are stored with a new object. Reads leave them out; see GetObjectTags.
	Tags map[string]string
}

// MultipartUploadInfo holds metadata about an active multipart upload.
type MultipartUploadInfo struct {
	UploadID    string
	Bucket      string
	Key         string
	AccountID   string
	CreatedAt   time.Time
	ContentType string
	Headers     objectHeaders
}

// UploadPartInfo holds metadata about a single uploaded part.
type UploadPartInfo struct {
	UploadID   string
	PartNumber int
	ETag       string
	Size       int64
}

var metadataMigrations = []sqlite.Migration{
	{
		Version: 1,
		SQL: `CREATE TABLE IF NOT EXISTS buckets (
			name       TEXT NOT NULL,
			region     TEXT NOT NULL,
			account_id TEXT NOT NULL,
			created_at INTEGER NOT NULL,
			PRIMARY KEY (name, account_id)
		);`,
	},
	{
		Version: 2,
		SQL: `CREATE TABLE IF NOT EXISTS objects (
			bucket        TEXT NOT NULL,
			key           TEXT NOT NULL,
			size          INTEGER NOT NULL,
			content_type  TEXT NOT NULL,
			etag          TEXT NOT NULL,
			account_id    TEXT NOT NULL,
			last_modified INTEGER NOT NULL,
			PRIMARY KEY (bucket, key, account_id)
		);`,
	},
	{
		Version: 3,
		SQL: `CREATE TABLE IF NOT EXISTS multipart_uploads (
			upload_id  TEXT NOT NULL PRIMARY KEY,
			bucket     TEXT NOT NULL,
			key        TEXT NOT NULL,
			account_id TEXT NOT NULL,
			created_at INTEGER NOT NULL
		);`,
	},
	{
		Version: 4,
		SQL: `CREATE TABLE IF NOT EXISTS upload_parts (
			upload_id   TEXT NOT NULL,
			part_number INTEGER NOT NULL,
			etag        TEXT NOT NULL,
			size        INTEGER NOT NULL,
			PRIMARY KEY (upload_id, part_number)
		);`,
	},
	{
		Version: 5,
		SQL: `CREATE TABLE IF NOT EXISTS bucket_policies (
			bucket     TEXT NOT NULL,
			account_id TEXT NOT NULL,
			policy     TEXT NOT NULL,
			PRIMARY KEY (bucket, account_id)
		);`,
	},
	{
		Version: 6,
		SQL: `CREATE TABLE IF NOT EXISTS bucket_versioning (
			bucket     TEXT NOT NULL,
			account_id TEXT NOT NULL,
			status     TEXT NOT NULL,
			PRIMARY KEY (bucket, account_id)
		);`,
	},
	{
		Version: 7,
		SQL: `CREATE TABLE IF NOT EXISTS bucket_cors (
			bucket     TEXT NOT NULL,
			account_id TEXT NOT NULL,
			cors_xml   TEXT NOT NULL,
			PRIMARY KEY (bucket, account_id)
		);`,
	},
	{
		Version: 8,
		SQL: `CREATE TABLE IF NOT EXISTS bucket_tags (
			bucket     TEXT NOT NULL,
			tag_key    TEXT NOT NULL,
			tag_value  TEXT NOT NULL,
			account_id TEXT NOT NULL,
			PRIMARY KEY (bucket, tag_key, account_id)
		);`,
	},
	{
		Version: 9,
		SQL: `CREATE TABLE IF NOT EXISTS object_tags (
			bucket     TEXT NOT NULL,
			key        TEXT NOT NULL,
			tag_key    TEXT NOT NULL,
			tag_value  TEXT NOT NULL,
			account_id TEXT NOT NULL,
			PRIMARY KEY (bucket, key, tag_key, account_id)
		);`,
	},
	{
		Version: 10,
		SQL: `CREATE TABLE IF NOT EXISTS bucket_acls (
			bucket     TEXT NOT NULL,
			account_id TEXT NOT NULL,
			acl_xml    TEXT NOT NULL,
			PRIMARY KEY (bucket, account_id)
		);`,
	},
	{
		Version: 11,
		SQL: `CREATE TABLE IF NOT EXISTS bucket_notifications (
			bucket     TEXT NOT NULL,
			account_id TEXT NOT NULL,
			config_xml TEXT NOT NULL,
			PRIMARY KEY (bucket, account_id)
		);`,
	},
	{
		Version: 12,
		SQL: `CREATE TABLE IF NOT EXISTS directory_buckets (
			account_id TEXT NOT NULL, bucket TEXT NOT NULL, zone TEXT NOT NULL, incarnation TEXT NOT NULL,
			PRIMARY KEY(account_id,bucket), UNIQUE(account_id,incarnation)
		);
		CREATE TABLE IF NOT EXISTS directory_sessions (
			access_key_id TEXT PRIMARY KEY, token_digest TEXT NOT NULL, account_id TEXT NOT NULL,
			bucket TEXT NOT NULL, incarnation TEXT NOT NULL, mode TEXT NOT NULL, expires_at INTEGER NOT NULL
		);
		CREATE TABLE IF NOT EXISTS rename_receipts (
			account_id TEXT NOT NULL, incarnation TEXT NOT NULL, client_token TEXT NOT NULL,
			canonical_request TEXT NOT NULL, completed_at INTEGER NOT NULL,
			PRIMARY KEY(account_id,incarnation,client_token)
		);`,
	},
	{
		Version: 13,
		SQL: `CREATE TABLE IF NOT EXISTS object_restores (
			bucket TEXT NOT NULL,
			key TEXT NOT NULL,
			account_id TEXT NOT NULL,
			restore_status TEXT NOT NULL,
			expires_at INTEGER NOT NULL,
			PRIMARY KEY(bucket, key, account_id)
		);`,
	},
	{
		Version: 14,
		SQL:     `ALTER TABLE objects ADD COLUMN file TEXT NOT NULL DEFAULT '';`,
	},
	{
		Version: 15,
		SQL: `CREATE TABLE IF NOT EXISTS bucket_configs (
			bucket     TEXT NOT NULL,
			account_id TEXT NOT NULL,
			name       TEXT NOT NULL,
			document   TEXT NOT NULL,
			PRIMARY KEY (bucket, account_id, name)
		);`,
	},
	{
		Version: 16,
		SQL: `ALTER TABLE objects ADD COLUMN headers TEXT NOT NULL DEFAULT '';
		ALTER TABLE multipart_uploads ADD COLUMN headers TEXT NOT NULL DEFAULT '';
		ALTER TABLE multipart_uploads ADD COLUMN content_type TEXT NOT NULL DEFAULT 'binary/octet-stream';`,
	},
}

// MetadataStore is a SQLite-backed store for S3 bucket and object metadata.
type MetadataStore struct {
	store *sqlite.Store
}

// NewMetadataStore opens (or creates) a SQLite database at dbPath, enables WAL
// journal mode, and creates the buckets and objects tables if they don't exist.
func NewMetadataStore(dbPath string) (*MetadataStore, error) {
	store, err := sqlite.Open(dbPath, metadataMigrations)
	if err != nil {
		return nil, err
	}
	return &MetadataStore{store: store}, nil
}

// Close closes the underlying database connection.
func (s *MetadataStore) Close() error {
	return s.store.Close()
}

// CreateBucket inserts a new bucket record. Returns ErrBucketAlreadyExists if
// a bucket with the same name and account already exists.
func (s *MetadataStore) CreateBucket(name, region, accountID string) error {
	_, err := s.store.DB().Exec(
		`INSERT INTO buckets (name, region, account_id, created_at) VALUES (?, ?, ?, ?);`,
		name, region, accountID, time.Now().Unix(),
	)
	if err != nil {
		if sqlite.IsUniqueConstraintError(err) {
			return ErrBucketAlreadyExists
		}
		return err
	}
	return nil
}

// DeleteBucket removes a bucket record and everything stored about the bucket,
// so that a new bucket with the same name starts empty.
func (s *MetadataStore) DeleteBucket(name, accountID string) error {
	tx, err := s.store.DB().Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.Exec(`DELETE FROM upload_parts WHERE upload_id IN (SELECT upload_id FROM multipart_uploads WHERE bucket = ? AND account_id = ?);`, name, accountID); err != nil {
		return err
	}
	if _, err := tx.Exec(`DELETE FROM multipart_uploads WHERE bucket = ? AND account_id = ?;`, name, accountID); err != nil {
		return err
	}
	if err := deleteBucketSettings(tx, name, accountID); err != nil {
		return err
	}
	res, err := tx.Exec(
		`DELETE FROM buckets WHERE name = ? AND account_id = ?;`,
		name, accountID,
	)
	if err != nil {
		return err
	}
	rows, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if rows == 0 {
		return ErrBucketNotFound
	}
	return tx.Commit()
}

func deleteBucketSettings(tx *sql.Tx, name, accountID string) error {
	for _, table := range []string{"bucket_policies", "bucket_versioning", "bucket_cors", "bucket_tags", "object_tags", "object_restores", "bucket_acls", "bucket_notifications", "bucket_configs"} {
		if _, err := tx.Exec("DELETE FROM "+table+" WHERE account_id = ? AND bucket = ?", accountID, name); err != nil {
			return err
		}
	}
	return nil
}

// deleteObjectState removes what is stored about one object besides its row.
func deleteObjectState(tx *sql.Tx, bucket, key, accountID string) error {
	for _, table := range []string{"object_tags", "object_restores"} {
		if _, err := tx.Exec("DELETE FROM "+table+" WHERE bucket = ? AND key = ? AND account_id = ?", bucket, key, accountID); err != nil {
			return err
		}
	}
	return nil
}

// ListBuckets returns all buckets belonging to the given account.
func (s *MetadataStore) ListBuckets(accountID string) ([]BucketInfo, error) {
	rows, err := s.store.DB().Query(
		`SELECT name, region, account_id, created_at FROM buckets WHERE account_id = ? ORDER BY name;`,
		accountID,
	)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	var buckets []BucketInfo
	for rows.Next() {
		var b BucketInfo
		var createdAtUnix int64
		if err := rows.Scan(&b.Name, &b.Region, &b.AccountID, &createdAtUnix); err != nil {
			return nil, err
		}
		b.CreatedAt = time.Unix(createdAtUnix, 0)
		buckets = append(buckets, b)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return buckets, nil
}

// PutObjectMeta inserts or replaces object metadata, with the tags. The tags and
// the restore state of a replaced object do not carry over to the new one.
func (s *MetadataStore) PutObjectMeta(meta ObjectMeta) error {
	lastModified := meta.LastModified
	if lastModified.IsZero() {
		lastModified = time.Now()
	}
	tx, err := s.store.DB().Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if err := deleteObjectState(tx, meta.Bucket, meta.Key, meta.AccountID); err != nil {
		return err
	}
	if _, err := tx.Exec(
		`INSERT OR REPLACE INTO objects (bucket, key, size, content_type, etag, account_id, last_modified, file, headers)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?);`,
		meta.Bucket, meta.Key, meta.Size, meta.ContentType, meta.ETag, meta.AccountID, lastModified.Unix(), meta.File, meta.Headers,
	); err != nil {
		return err
	}
	if err := insertObjectTags(tx, meta.Bucket, meta.Key, meta.AccountID, meta.Tags); err != nil {
		return err
	}
	return tx.Commit()
}

// quoteETag returns the ETag in quotes. Releases up to v1.6.0 stored some without.
func quoteETag(etag string) string {
	return `"` + strings.Trim(etag, `"`) + `"`
}

// GetObjectMeta retrieves metadata for a specific object.
func (s *MetadataStore) GetObjectMeta(bucket, key, accountID string) (*ObjectMeta, error) {
	row := s.store.DB().QueryRow(
		`SELECT bucket, key, size, content_type, etag, account_id, last_modified, file, headers
		 FROM objects WHERE bucket = ? AND key = ? AND account_id = ?;`,
		bucket, key, accountID,
	)
	var meta ObjectMeta
	var lastModifiedUnix int64
	if err := row.Scan(&meta.Bucket, &meta.Key, &meta.Size, &meta.ContentType, &meta.ETag, &meta.AccountID, &lastModifiedUnix, &meta.File, &meta.Headers); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, ErrObjectNotFound
		}
		return nil, err
	}
	meta.LastModified = time.Unix(lastModifiedUnix, 0)
	meta.ETag = quoteETag(meta.ETag)
	return &meta, nil
}

// DeleteObjectMeta removes metadata for a specific object.
func (s *MetadataStore) DeleteObjectMeta(bucket, key, accountID string) error {
	tx, err := s.store.DB().Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if err := deleteObjectState(tx, bucket, key, accountID); err != nil {
		return err
	}
	res, err := tx.Exec(
		`DELETE FROM objects WHERE bucket = ? AND key = ? AND account_id = ?;`,
		bucket, key, accountID,
	)
	if err != nil {
		return err
	}
	rows, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if rows == 0 {
		return ErrObjectNotFound
	}
	return tx.Commit()
}

// ListObjects returns the objects in a bucket whose key starts with prefix and
// sorts after the given key, in key order, up to maxKeys results. Pass
// maxKeys <= 0 for no limit.
//
// The prefix is matched with key bounds rather than LIKE, which ignores ASCII
// case and cannot use the primary key.
func (s *MetadataStore) ListObjects(bucket, prefix, after, accountID string, maxKeys int) ([]ObjectMeta, error) {
	query := `SELECT bucket, key, size, content_type, etag, account_id, last_modified, file, headers
	          FROM objects WHERE bucket = ? AND account_id = ?`
	args := []any{bucket, accountID}
	if after >= prefix {
		query += " AND key > ?"
		args = append(args, after)
	} else {
		query += " AND key >= ?"
		args = append(args, prefix)
	}
	if end := prefixEnd(prefix); end != "" {
		query += " AND key < ?"
		args = append(args, end)
	}
	query += " ORDER BY key"
	if maxKeys > 0 {
		query += " LIMIT ?"
		args = append(args, maxKeys)
	}

	rows, err := s.store.DB().Query(query, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	var objects []ObjectMeta
	for rows.Next() {
		var meta ObjectMeta
		var lastModifiedUnix int64
		if err := rows.Scan(&meta.Bucket, &meta.Key, &meta.Size, &meta.ContentType, &meta.ETag, &meta.AccountID, &lastModifiedUnix, &meta.File, &meta.Headers); err != nil {
			return nil, err
		}
		meta.LastModified = time.Unix(lastModifiedUnix, 0)
		meta.ETag = quoteETag(meta.ETag)
		objects = append(objects, meta)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return objects, nil
}

// ObjectFiles returns the set of files that objects refer to.
func (s *MetadataStore) ObjectFiles() (map[string]bool, error) {
	rows, err := s.store.DB().Query(`SELECT file FROM objects WHERE file <> ''`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	files := map[string]bool{}
	for rows.Next() {
		var file string
		if err := rows.Scan(&file); err != nil {
			return nil, err
		}
		files[file] = true
	}
	return files, rows.Err()
}

// prefixEnd returns the first string that sorts after every string starting
// with prefix, or "" when there is none.
func prefixEnd(prefix string) string {
	b := []byte(prefix)
	for i := len(b) - 1; i >= 0; i-- {
		if b[i] < 0xFF {
			b[i]++
			return string(b[:i+1])
		}
	}
	return ""
}

// --- Multipart Upload methods ---

// CreateMultipartUpload records a new multipart upload.
func (s *MetadataStore) CreateMultipartUpload(uploadID, bucket, key, accountID, contentType string, headers objectHeaders) error {
	_, err := s.store.DB().Exec(
		`INSERT INTO multipart_uploads (upload_id, bucket, key, account_id, created_at, content_type, headers) VALUES (?, ?, ?, ?, ?, ?, ?);`,
		uploadID, bucket, key, accountID, time.Now().Unix(), contentType, headers,
	)
	return err
}

// GetMultipartUpload retrieves a multipart upload by ID.
func (s *MetadataStore) GetMultipartUpload(uploadID string) (*MultipartUploadInfo, error) {
	row := s.store.DB().QueryRow(
		`SELECT upload_id, bucket, key, account_id, created_at, content_type, headers FROM multipart_uploads WHERE upload_id = ?;`,
		uploadID,
	)
	var u MultipartUploadInfo
	var createdAtUnix int64
	if err := row.Scan(&u.UploadID, &u.Bucket, &u.Key, &u.AccountID, &createdAtUnix, &u.ContentType, &u.Headers); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, ErrUploadNotFound
		}
		return nil, err
	}
	u.CreatedAt = time.Unix(createdAtUnix, 0)
	return &u, nil
}

// DeleteMultipartUpload removes a multipart upload record and all its parts.
func (s *MetadataStore) DeleteMultipartUpload(uploadID string) error {
	_, err := s.store.DB().Exec(`DELETE FROM upload_parts WHERE upload_id = ?;`, uploadID)
	if err != nil {
		return err
	}
	_, err = s.store.DB().Exec(`DELETE FROM multipart_uploads WHERE upload_id = ?;`, uploadID)
	return err
}

// ListMultipartUploads returns all active multipart uploads for a bucket.
func (s *MetadataStore) ListMultipartUploads(bucket, accountID string) ([]MultipartUploadInfo, error) {
	rows, err := s.store.DB().Query(
		`SELECT upload_id, bucket, key, account_id, created_at FROM multipart_uploads WHERE bucket = ? AND account_id = ? ORDER BY created_at;`,
		bucket, accountID,
	)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	var uploads []MultipartUploadInfo
	for rows.Next() {
		var u MultipartUploadInfo
		var createdAtUnix int64
		if err := rows.Scan(&u.UploadID, &u.Bucket, &u.Key, &u.AccountID, &createdAtUnix); err != nil {
			return nil, err
		}
		u.CreatedAt = time.Unix(createdAtUnix, 0)
		uploads = append(uploads, u)
	}
	return uploads, rows.Err()
}

// PutUploadPart records or replaces a part's metadata.
func (s *MetadataStore) PutUploadPart(part UploadPartInfo) error {
	_, err := s.store.DB().Exec(
		`INSERT OR REPLACE INTO upload_parts (upload_id, part_number, etag, size) VALUES (?, ?, ?, ?);`,
		part.UploadID, part.PartNumber, part.ETag, part.Size,
	)
	return err
}

// ListUploadParts returns all parts for an upload, ordered by part number.
func (s *MetadataStore) ListUploadParts(uploadID string) ([]UploadPartInfo, error) {
	rows, err := s.store.DB().Query(
		`SELECT upload_id, part_number, etag, size FROM upload_parts WHERE upload_id = ? ORDER BY part_number;`,
		uploadID,
	)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	var parts []UploadPartInfo
	for rows.Next() {
		var p UploadPartInfo
		if err := rows.Scan(&p.UploadID, &p.PartNumber, &p.ETag, &p.Size); err != nil {
			return nil, err
		}
		parts = append(parts, p)
	}
	return parts, rows.Err()
}

// --- Bucket Policy methods ---

// PutBucketPolicy stores a raw JSON policy for a bucket.
func (s *MetadataStore) PutBucketPolicy(bucket, accountID, policy string) error {
	_, err := s.store.DB().Exec(
		`INSERT OR REPLACE INTO bucket_policies (bucket, account_id, policy) VALUES (?, ?, ?);`,
		bucket, accountID, policy,
	)
	return err
}

// GetBucketPolicy retrieves the raw JSON policy for a bucket.
func (s *MetadataStore) GetBucketPolicy(bucket, accountID string) (string, error) {
	var policy string
	err := s.store.DB().QueryRow(
		`SELECT policy FROM bucket_policies WHERE bucket = ? AND account_id = ?;`,
		bucket, accountID,
	).Scan(&policy)
	if errors.Is(err, sql.ErrNoRows) {
		return "", ErrObjectNotFound
	}
	return policy, err
}

// DeleteBucketPolicy removes the policy for a bucket.
func (s *MetadataStore) DeleteBucketPolicy(bucket, accountID string) error {
	_, err := s.store.DB().Exec(
		`DELETE FROM bucket_policies WHERE bucket = ? AND account_id = ?;`,
		bucket, accountID,
	)
	return err
}

// --- Bucket Versioning methods ---

// PutBucketVersioning stores the versioning status for a bucket.
func (s *MetadataStore) PutBucketVersioning(bucket, accountID, status string) error {
	_, err := s.store.DB().Exec(
		`INSERT OR REPLACE INTO bucket_versioning (bucket, account_id, status) VALUES (?, ?, ?);`,
		bucket, accountID, status,
	)
	return err
}

// GetBucketVersioning retrieves the versioning status for a bucket.
func (s *MetadataStore) GetBucketVersioning(bucket, accountID string) (string, error) {
	var status string
	err := s.store.DB().QueryRow(
		`SELECT status FROM bucket_versioning WHERE bucket = ? AND account_id = ?;`,
		bucket, accountID,
	).Scan(&status)
	if errors.Is(err, sql.ErrNoRows) {
		return "Suspended", nil
	}
	return status, err
}

// --- Bucket CORS methods ---

// PutBucketCors stores raw CORS XML for a bucket.
func (s *MetadataStore) PutBucketCors(bucket, accountID, corsXML string) error {
	_, err := s.store.DB().Exec(
		`INSERT OR REPLACE INTO bucket_cors (bucket, account_id, cors_xml) VALUES (?, ?, ?);`,
		bucket, accountID, corsXML,
	)
	return err
}

// GetBucketCors retrieves the stored CORS XML for a bucket.
func (s *MetadataStore) GetBucketCors(bucket, accountID string) (string, error) {
	var corsXML string
	err := s.store.DB().QueryRow(
		`SELECT cors_xml FROM bucket_cors WHERE bucket = ? AND account_id = ?;`,
		bucket, accountID,
	).Scan(&corsXML)
	if errors.Is(err, sql.ErrNoRows) {
		return "", ErrObjectNotFound
	}
	return corsXML, err
}

// DeleteBucketCors removes the CORS configuration for a bucket.
func (s *MetadataStore) DeleteBucketCors(bucket, accountID string) error {
	_, err := s.store.DB().Exec(
		`DELETE FROM bucket_cors WHERE bucket = ? AND account_id = ?;`,
		bucket, accountID,
	)
	return err
}

// --- Bucket Tag methods ---

// PutBucketTags replaces all tags for a bucket.
func (s *MetadataStore) PutBucketTags(bucket, accountID string, tags map[string]string) error {
	tx, err := s.store.DB().Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback() //nolint:errcheck
	if _, err := tx.Exec(`DELETE FROM bucket_tags WHERE bucket = ? AND account_id = ?;`, bucket, accountID); err != nil {
		return err
	}
	for k, v := range tags {
		if _, err := tx.Exec(
			`INSERT INTO bucket_tags (bucket, tag_key, tag_value, account_id) VALUES (?, ?, ?, ?);`,
			bucket, k, v, accountID,
		); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// GetBucketTags retrieves all tags for a bucket.
func (s *MetadataStore) GetBucketTags(bucket, accountID string) (map[string]string, error) {
	rows, err := s.store.DB().Query(
		`SELECT tag_key, tag_value FROM bucket_tags WHERE bucket = ? AND account_id = ?;`,
		bucket, accountID,
	)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	tags := make(map[string]string)
	for rows.Next() {
		var k, v string
		if err := rows.Scan(&k, &v); err != nil {
			return nil, err
		}
		tags[k] = v
	}
	return tags, rows.Err()
}

// DeleteBucketTags removes all tags for a bucket.
func (s *MetadataStore) DeleteBucketTags(bucket, accountID string) error {
	_, err := s.store.DB().Exec(
		`DELETE FROM bucket_tags WHERE bucket = ? AND account_id = ?;`,
		bucket, accountID,
	)
	return err
}

// --- Object Tag methods ---

// PutObjectTags replaces all tags for an object.
func (s *MetadataStore) PutObjectTags(bucket, key, accountID string, tags map[string]string) error {
	tx, err := s.store.DB().Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback() //nolint:errcheck
	if _, err := tx.Exec(`DELETE FROM object_tags WHERE bucket = ? AND key = ? AND account_id = ?;`, bucket, key, accountID); err != nil {
		return err
	}
	if err := insertObjectTags(tx, bucket, key, accountID, tags); err != nil {
		return err
	}
	return tx.Commit()
}

func insertObjectTags(tx *sql.Tx, bucket, key, accountID string, tags map[string]string) error {
	for k, v := range tags {
		if _, err := tx.Exec(
			`INSERT INTO object_tags (bucket, key, tag_key, tag_value, account_id) VALUES (?, ?, ?, ?, ?);`,
			bucket, key, k, v, accountID,
		); err != nil {
			return err
		}
	}
	return nil
}

// GetObjectTags retrieves all tags for an object.
func (s *MetadataStore) GetObjectTags(bucket, key, accountID string) (map[string]string, error) {
	rows, err := s.store.DB().Query(
		`SELECT tag_key, tag_value FROM object_tags WHERE bucket = ? AND key = ? AND account_id = ?;`,
		bucket, key, accountID,
	)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	tags := make(map[string]string)
	for rows.Next() {
		var k, v string
		if err := rows.Scan(&k, &v); err != nil {
			return nil, err
		}
		tags[k] = v
	}
	return tags, rows.Err()
}

// DeleteObjectTags removes all tags for an object.
func (s *MetadataStore) DeleteObjectTags(bucket, key, accountID string) error {
	_, err := s.store.DB().Exec(
		`DELETE FROM object_tags WHERE bucket = ? AND key = ? AND account_id = ?;`,
		bucket, key, accountID,
	)
	return err
}

// --- Bucket ACL methods ---

// PutBucketACL stores raw ACL XML for a bucket.
func (s *MetadataStore) PutBucketACL(bucket, accountID, aclXML string) error {
	_, err := s.store.DB().Exec(
		`INSERT OR REPLACE INTO bucket_acls (bucket, account_id, acl_xml) VALUES (?, ?, ?);`,
		bucket, accountID, aclXML,
	)
	return err
}

// GetBucketACL retrieves the stored ACL XML for a bucket.
func (s *MetadataStore) GetBucketACL(bucket, accountID string) (string, error) {
	var aclXML string
	err := s.store.DB().QueryRow(
		`SELECT acl_xml FROM bucket_acls WHERE bucket = ? AND account_id = ?;`,
		bucket, accountID,
	).Scan(&aclXML)
	if errors.Is(err, sql.ErrNoRows) {
		return "", ErrObjectNotFound
	}
	return aclXML, err
}

// --- Bucket Notification methods ---

// PutBucketNotification stores raw notification config XML for a bucket.
func (s *MetadataStore) PutBucketNotification(bucket, accountID, configXML string) error {
	_, err := s.store.DB().Exec(
		`INSERT OR REPLACE INTO bucket_notifications (bucket, account_id, config_xml) VALUES (?, ?, ?);`,
		bucket, accountID, configXML,
	)
	return err
}

// GetBucketNotification retrieves the stored notification config XML for a bucket.
func (s *MetadataStore) GetBucketNotification(bucket, accountID string) (string, error) {
	var configXML string
	err := s.store.DB().QueryRow(
		`SELECT config_xml FROM bucket_notifications WHERE bucket = ? AND account_id = ?;`,
		bucket, accountID,
	).Scan(&configXML)
	if errors.Is(err, sql.ErrNoRows) {
		return "", ErrObjectNotFound
	}
	return configXML, err
}

// --- Object Restore methods ---

// SetObjectRestore stores or updates the restore status and expiration time for an object.
func (s *MetadataStore) SetObjectRestore(bucket, key, accountID, status string, expiresAt time.Time) error {
	_, err := s.store.DB().Exec(
		`INSERT INTO object_restores (bucket, key, account_id, restore_status, expires_at)
		VALUES (?, ?, ?, ?, ?)
		ON CONFLICT(bucket, key, account_id) DO UPDATE SET
			restore_status = excluded.restore_status,
			expires_at = excluded.expires_at;`,
		bucket, key, accountID, status, expiresAt.Unix(),
	)
	return err
}

// GetObjectRestore retrieves the restore status and expiration time for an object.
func (s *MetadataStore) GetObjectRestore(bucket, key, accountID string) (string, time.Time, error) {
	var status string
	var expiresAt int64
	err := s.store.DB().QueryRow(
		`SELECT restore_status, expires_at FROM object_restores WHERE bucket = ? AND key = ? AND account_id = ?;`,
		bucket, key, accountID,
	).Scan(&status, &expiresAt)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return "", time.Time{}, nil
		}
		return "", time.Time{}, err
	}
	return status, time.Unix(expiresAt, 0), nil
}
