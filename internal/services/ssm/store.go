// SPDX-License-Identifier: Apache-2.0

// internal/services/ssm/store.go
package ssm

import (
	"database/sql"
	"errors"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/skyoo2003/devcloud/internal/storage/sqlite"
)

var (
	ErrParameterNotFound = errors.New("parameter not found")
	ErrParameterExists   = errors.New("parameter already exists")
	ErrVersionNotFound   = errors.New("parameter version not found")
	ErrDocumentNotFound  = errors.New("document not found")
	ErrDocumentExists    = errors.New("document already exists")
)

var migrations = []sqlite.Migration{
	{Version: 1, SQL: `
		CREATE TABLE IF NOT EXISTS parameters (
			name          TEXT NOT NULL,
			account_id    TEXT NOT NULL,
			type          TEXT NOT NULL DEFAULT 'String',
			value         TEXT NOT NULL,
			description   TEXT NOT NULL DEFAULT '',
			version       INTEGER NOT NULL DEFAULT 1,
			last_modified INTEGER NOT NULL,
			PRIMARY KEY (name, account_id)
		);
		CREATE TABLE IF NOT EXISTS parameter_tags (
			name       TEXT NOT NULL,
			account_id TEXT NOT NULL,
			key        TEXT NOT NULL,
			value      TEXT NOT NULL,
			PRIMARY KEY (name, account_id, key)
		);
	`},
	{Version: 2, SQL: `
		CREATE TABLE IF NOT EXISTS parameter_history (
			name          TEXT NOT NULL,
			account_id    TEXT NOT NULL,
			version       INTEGER NOT NULL,
			value         TEXT NOT NULL,
			type          TEXT NOT NULL,
			description   TEXT,
			last_modified INTEGER NOT NULL,
			labels        TEXT,
			PRIMARY KEY (name, account_id, version)
		);
		CREATE TABLE IF NOT EXISTS documents (
			name            TEXT NOT NULL,
			account_id      TEXT NOT NULL,
			content         TEXT NOT NULL,
			document_type   TEXT DEFAULT 'Command',
			document_format TEXT DEFAULT 'JSON',
			version         INTEGER DEFAULT 1,
			default_version INTEGER DEFAULT 1,
			status          TEXT DEFAULT 'Active',
			created_at      INTEGER NOT NULL,
			PRIMARY KEY (name, account_id)
		);
		CREATE TABLE IF NOT EXISTS document_versions (
			name       TEXT NOT NULL,
			account_id TEXT NOT NULL,
			version    INTEGER NOT NULL,
			content    TEXT NOT NULL,
			created_at INTEGER NOT NULL,
			PRIMARY KEY (name, account_id, version)
		);
	`},
	// Up to v1.8.0 the history outlived its parameter, and a parameter created
	// again kept the old values in it. Drop what belongs to no parameter, and
	// make the entry of each present version equal to the parameter.
	{Version: 3, SQL: `
		DELETE FROM parameter_history WHERE NOT EXISTS (
			SELECT 1 FROM parameters p
			WHERE p.name = parameter_history.name AND p.account_id = parameter_history.account_id
			  AND p.version >= parameter_history.version);
		INSERT INTO parameter_history (name, account_id, version, value, type, description, last_modified, labels)
		SELECT name, account_id, version, value, type, description, last_modified, '' FROM parameters WHERE true
		ON CONFLICT (name, account_id, version) DO UPDATE SET
			value = excluded.value, type = excluded.type, description = excluded.description, last_modified = excluded.last_modified;
	`},
}

type Parameter struct {
	Name         string
	AccountID    string
	Type         string
	Value        string
	Description  string
	Version      int
	LastModified time.Time
}

type ParameterHistory struct {
	Name         string
	AccountID    string
	Version      int
	Value        string
	Type         string
	Description  string
	LastModified time.Time
	Labels       []string
}

type Document struct {
	Name           string
	AccountID      string
	Content        string
	DocumentType   string
	DocumentFormat string
	Version        int
	DefaultVersion int
	Status         string
	CreatedAt      time.Time
}

type SSMStore struct {
	store *sqlite.Store
}

func NewSSMStore(dataDir string) (*SSMStore, error) {
	dbPath := filepath.Join(dataDir, "ssm.db")
	s, err := sqlite.Open(dbPath, migrations)
	if err != nil {
		return nil, err
	}
	return &SSMStore{store: s}, nil
}

func (s *SSMStore) Close() error { return s.store.Close() }

// PutParameter creates or overwrites a parameter. overwrite=false returns ErrParameterExists if it exists.
// An overwrite keeps the type when paramType is empty, and the description when
// it is nil.
func (s *SSMStore) PutParameter(name, accountID, paramType, value string, description *string, overwrite bool) (*Parameter, error) {
	tx, err := s.store.DB().Begin()
	if err != nil {
		return nil, err
	}
	defer tx.Rollback() //nolint:errcheck
	p, err := getParameter(tx, name, accountID)
	switch {
	case errors.Is(err, ErrParameterNotFound):
		// Earlier releases left the history and tags of a deleted parameter.
		if err := forget(tx, name, accountID); err != nil {
			return nil, err
		}
		p = &Parameter{Name: name, AccountID: accountID, Type: "String"}
	case err != nil:
		return nil, err
	case !overwrite:
		return nil, ErrParameterExists
	}
	if paramType != "" {
		p.Type = paramType
	}
	if description != nil {
		p.Description = *description
	}
	p.Value = value
	p.Version++
	p.LastModified = time.Unix(time.Now().Unix(), 0)
	_, err = tx.Exec(
		`INSERT INTO parameters (name, account_id, type, value, description, version, last_modified) VALUES (?, ?, ?, ?, ?, ?, ?)
		 ON CONFLICT (name, account_id) DO UPDATE SET type = excluded.type, value = excluded.value,
			description = excluded.description, version = excluded.version, last_modified = excluded.last_modified`,
		name, accountID, p.Type, p.Value, p.Description, p.Version, p.LastModified.Unix(),
	)
	if err != nil {
		return nil, err
	}
	_, err = tx.Exec(
		`INSERT INTO parameter_history (name, account_id, version, value, type, description, last_modified, labels) VALUES (?, ?, ?, ?, ?, ?, ?, '')`,
		name, accountID, p.Version, p.Value, p.Type, p.Description, p.LastModified.Unix(),
	)
	if err != nil {
		return nil, err
	}
	return p, tx.Commit()
}

// forget deletes the history and tags of a parameter. Tags carry no resource
// type, so those of a document with the same name stay.
func forget(tx *sql.Tx, name, accountID string) error {
	if _, err := tx.Exec(`DELETE FROM parameter_history WHERE name = ? AND account_id = ?`, name, accountID); err != nil {
		return err
	}
	_, err := tx.Exec(
		`DELETE FROM parameter_tags WHERE name = ? AND account_id = ?
		 AND NOT EXISTS (SELECT 1 FROM documents d WHERE d.name = parameter_tags.name AND d.account_id = parameter_tags.account_id)`,
		name, accountID,
	)
	return err
}

func (s *SSMStore) GetParameter(name, accountID string) (*Parameter, error) {
	return getParameter(s.store.DB(), name, accountID)
}

// FindParameter also accepts a name with a selector, name:version or
// name:label, and returns the selector as ":version" or ":label".
func (s *SSMStore) FindParameter(reference, accountID string) (*Parameter, string, error) {
	name, selector, ok := strings.Cut(reference, ":")
	p, err := s.GetParameter(name, accountID)
	if err != nil || !ok {
		return p, "", err
	}
	history, err := s.GetParameterHistory(name, accountID)
	if err != nil {
		return nil, "", err
	}
	for _, h := range slices.Backward(history) {
		if strconv.Itoa(h.Version) == selector || slices.Contains(h.Labels, selector) {
			return &Parameter{
				Name: h.Name, AccountID: h.AccountID, Type: h.Type, Value: h.Value,
				Description: h.Description, Version: h.Version, LastModified: h.LastModified,
			}, ":" + selector, nil
		}
	}
	return nil, "", ErrVersionNotFound
}

func getParameter(q interface {
	QueryRow(query string, args ...any) *sql.Row
}, name, accountID string) (*Parameter, error) {
	row := q.QueryRow(
		`SELECT name, account_id, type, value, description, version, last_modified FROM parameters WHERE name = ? AND account_id = ?`,
		name, accountID,
	)
	return scanParameter(row)
}

func scanParameter(row *sql.Row) (*Parameter, error) {
	var p Parameter
	var lastModified int64
	if err := row.Scan(&p.Name, &p.AccountID, &p.Type, &p.Value, &p.Description, &p.Version, &lastModified); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, ErrParameterNotFound
		}
		return nil, err
	}
	p.LastModified = time.Unix(lastModified, 0)
	return &p, nil
}

func (s *SSMStore) GetParametersByPath(path, accountID string, recursive bool) ([]Parameter, error) {
	prefix := strings.TrimSuffix(path, "/") + "/"
	rows, err := s.store.DB().Query(
		`SELECT name, account_id, type, value, description, version, last_modified FROM parameters WHERE account_id = ? AND substr(name, 1, length(?)) = ? ORDER BY name`,
		accountID, prefix, prefix,
	)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var params []Parameter
	for rows.Next() {
		var p Parameter
		var lastModified int64
		if err := rows.Scan(&p.Name, &p.AccountID, &p.Type, &p.Value, &p.Description, &p.Version, &lastModified); err != nil {
			return nil, err
		}
		p.LastModified = time.Unix(lastModified, 0)
		// For non-recursive, filter out deeper-nested names.
		if !recursive && strings.Contains(p.Name[len(prefix):], "/") {
			continue
		}
		params = append(params, p)
	}
	return params, rows.Err()
}

func (s *SSMStore) DeleteParameter(name, accountID string) error {
	tx, err := s.store.DB().Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback() //nolint:errcheck
	res, err := tx.Exec(`DELETE FROM parameters WHERE name = ? AND account_id = ?`, name, accountID)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrParameterNotFound
	}
	if err := forget(tx, name, accountID); err != nil {
		return err
	}
	return tx.Commit()
}

type Tag struct {
	Key   string
	Value string
}

func (s *SSMStore) PutTag(name, accountID, key, value string) error {
	_, err := s.store.DB().Exec(
		`INSERT INTO parameter_tags (name, account_id, key, value) VALUES (?, ?, ?, ?)
		 ON CONFLICT(name, account_id, key) DO UPDATE SET value = excluded.value`,
		name, accountID, key, value,
	)
	return err
}

func (s *SSMStore) DeleteTag(name, accountID, key string) error {
	_, err := s.store.DB().Exec(
		`DELETE FROM parameter_tags WHERE name = ? AND account_id = ? AND key = ?`,
		name, accountID, key,
	)
	return err
}

func (s *SSMStore) ListTags(name, accountID string) ([]Tag, error) {
	rows, err := s.store.DB().Query(
		`SELECT key, value FROM parameter_tags WHERE name = ? AND account_id = ? ORDER BY key`,
		name, accountID,
	)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var tags []Tag
	for rows.Next() {
		var t Tag
		if err := rows.Scan(&t.Key, &t.Value); err != nil {
			return nil, err
		}
		tags = append(tags, t)
	}
	return tags, rows.Err()
}

func (s *SSMStore) DescribeParameters(accountID string) ([]Parameter, error) {
	rows, err := s.store.DB().Query(
		`SELECT name, account_id, type, value, description, version, last_modified FROM parameters WHERE account_id = ? ORDER BY name`,
		accountID,
	)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var params []Parameter
	for rows.Next() {
		var p Parameter
		var lastModified int64
		if err := rows.Scan(&p.Name, &p.AccountID, &p.Type, &p.Value, &p.Description, &p.Version, &lastModified); err != nil {
			return nil, err
		}
		p.LastModified = time.Unix(lastModified, 0)
		params = append(params, p)
	}
	return params, rows.Err()
}

// GetParameterHistory returns all versions of a parameter.
func (s *SSMStore) GetParameterHistory(name, accountID string) ([]ParameterHistory, error) {
	rows, err := s.store.DB().Query(
		`SELECT name, account_id, version, value, type, description, last_modified, labels FROM parameter_history WHERE name = ? AND account_id = ? ORDER BY version`,
		name, accountID,
	)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var history []ParameterHistory
	for rows.Next() {
		var h ParameterHistory
		var lastModified int64
		var labelsStr string
		if err := rows.Scan(&h.Name, &h.AccountID, &h.Version, &h.Value, &h.Type, &h.Description, &lastModified, &labelsStr); err != nil {
			return nil, err
		}
		h.LastModified = time.Unix(lastModified, 0)
		if labelsStr != "" {
			h.Labels = strings.Split(labelsStr, ",")
		}
		history = append(history, h)
	}
	return history, rows.Err()
}

// LabelParameterVersion moves labels to a version of a parameter. A label is on
// one version at a time.
func (s *SSMStore) LabelParameterVersion(name, accountID string, version int, labels []string) error {
	history, err := s.GetParameterHistory(name, accountID)
	if err != nil {
		return err
	}
	if !slices.ContainsFunc(history, func(h ParameterHistory) bool { return h.Version == version }) {
		return ErrVersionNotFound
	}
	tx, err := s.store.DB().Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback() //nolint:errcheck
	for _, h := range history {
		kept := slices.DeleteFunc(h.Labels, func(l string) bool { return slices.Contains(labels, l) })
		if h.Version == version {
			kept = append(kept, labels...)
		}
		if _, err := tx.Exec(
			`UPDATE parameter_history SET labels = ? WHERE name = ? AND account_id = ? AND version = ?`,
			strings.Join(kept, ","), name, accountID, h.Version,
		); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// Document operations

func (s *SSMStore) CreateDocument(name, accountID, content, docType, docFormat string) (*Document, error) {
	now := time.Now().Unix()
	_, err := s.store.DB().Exec(
		`INSERT INTO documents (name, account_id, content, document_type, document_format, version, default_version, status, created_at) VALUES (?, ?, ?, ?, ?, 1, 1, 'Active', ?)`,
		name, accountID, content, docType, docFormat, now,
	)
	if err != nil {
		if strings.Contains(err.Error(), "UNIQUE") {
			return nil, ErrDocumentExists
		}
		return nil, err
	}
	_, err = s.store.DB().Exec(
		`INSERT INTO document_versions (name, account_id, version, content, created_at) VALUES (?, ?, 1, ?, ?)`,
		name, accountID, content, now,
	)
	if err != nil {
		return nil, err
	}
	return &Document{
		Name: name, AccountID: accountID, Content: content,
		DocumentType: docType, DocumentFormat: docFormat,
		Version: 1, DefaultVersion: 1, Status: "Active",
		CreatedAt: time.Unix(now, 0),
	}, nil
}

func (s *SSMStore) GetDocument(name, accountID string, version int) (*Document, error) {
	var d Document
	var createdAt int64
	var err error
	if version > 0 {
		row := s.store.DB().QueryRow(
			`SELECT d.name, d.account_id, dv.content, d.document_type, d.document_format, dv.version, d.default_version, d.status, d.created_at
			 FROM documents d JOIN document_versions dv ON d.name = dv.name AND d.account_id = dv.account_id
			 WHERE d.name = ? AND d.account_id = ? AND dv.version = ?`,
			name, accountID, version,
		)
		err = row.Scan(&d.Name, &d.AccountID, &d.Content, &d.DocumentType, &d.DocumentFormat, &d.Version, &d.DefaultVersion, &d.Status, &createdAt)
	} else {
		row := s.store.DB().QueryRow(
			`SELECT name, account_id, content, document_type, document_format, version, default_version, status, created_at FROM documents WHERE name = ? AND account_id = ?`,
			name, accountID,
		)
		err = row.Scan(&d.Name, &d.AccountID, &d.Content, &d.DocumentType, &d.DocumentFormat, &d.Version, &d.DefaultVersion, &d.Status, &createdAt)
	}
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, ErrDocumentNotFound
		}
		return nil, err
	}
	d.CreatedAt = time.Unix(createdAt, 0)
	return &d, nil
}

func (s *SSMStore) UpdateDocument(name, accountID, content string) (*Document, error) {
	existing, err := s.GetDocument(name, accountID, 0)
	if err != nil {
		return nil, err
	}
	newVersion := existing.Version + 1
	now := time.Now().Unix()
	_, err = s.store.DB().Exec(
		`UPDATE documents SET content = ?, version = ?, default_version = ? WHERE name = ? AND account_id = ?`,
		content, newVersion, newVersion, name, accountID,
	)
	if err != nil {
		return nil, err
	}
	_, err = s.store.DB().Exec(
		`INSERT INTO document_versions (name, account_id, version, content, created_at) VALUES (?, ?, ?, ?, ?)`,
		name, accountID, newVersion, content, now,
	)
	if err != nil {
		return nil, err
	}
	existing.Content = content
	existing.Version = newVersion
	existing.DefaultVersion = newVersion
	return existing, nil
}

func (s *SSMStore) DeleteDocument(name, accountID string) error {
	res, err := s.store.DB().Exec(`DELETE FROM documents WHERE name = ? AND account_id = ?`, name, accountID)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrDocumentNotFound
	}
	_, _ = s.store.DB().Exec(`DELETE FROM document_versions WHERE name = ? AND account_id = ?`, name, accountID)
	return nil
}

func (s *SSMStore) ListDocuments(accountID string) ([]Document, error) {
	rows, err := s.store.DB().Query(
		`SELECT name, account_id, content, document_type, document_format, version, default_version, status, created_at FROM documents WHERE account_id = ? ORDER BY name`,
		accountID,
	)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var docs []Document
	for rows.Next() {
		var d Document
		var createdAt int64
		if err := rows.Scan(&d.Name, &d.AccountID, &d.Content, &d.DocumentType, &d.DocumentFormat, &d.Version, &d.DefaultVersion, &d.Status, &createdAt); err != nil {
			return nil, err
		}
		d.CreatedAt = time.Unix(createdAt, 0)
		docs = append(docs, d)
	}
	return docs, rows.Err()
}
