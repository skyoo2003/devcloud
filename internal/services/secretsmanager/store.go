// SPDX-License-Identifier: Apache-2.0

// internal/services/secretsmanager/store.go
package secretsmanager

import (
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/skyoo2003/devcloud/internal/storage/sqlite"
)

var (
	ErrSecretNotFound = &Error{"ResourceNotFoundException", "Secrets Manager can't find the specified secret."}
	ErrSecretDeleted  = &Error{"InvalidRequestException", "You can't perform this operation on the secret because it was marked for deletion."}
)

// Error is a refusal that the client gets as it is.
type Error struct{ Code, Message string }

func (e *Error) Error() string { return e.Message }

const (
	stageCurrent  = "AWSCURRENT"
	stagePrevious = "AWSPREVIOUS"
	stagePending  = "AWSPENDING"
)

var migrations = []sqlite.Migration{
	{Version: 1, SQL: `
		CREATE TABLE IF NOT EXISTS secrets (
			arn         TEXT PRIMARY KEY,
			name        TEXT NOT NULL UNIQUE,
			account_id  TEXT NOT NULL,
			description TEXT NOT NULL DEFAULT '',
			kms_key_id  TEXT NOT NULL DEFAULT '',
			created_at  INTEGER NOT NULL,
			deleted_at  INTEGER
		);
		CREATE TABLE IF NOT EXISTS secret_versions (
			secret_arn     TEXT NOT NULL,
			version_id     TEXT NOT NULL,
			version_stages TEXT NOT NULL DEFAULT 'AWSCURRENT',
			secret_binary  BLOB,
			secret_string  TEXT,
			created_at     INTEGER NOT NULL,
			PRIMARY KEY (secret_arn, version_id)
		);
	`},
	{Version: 2, SQL: `
		CREATE TABLE IF NOT EXISTS secret_tags (
			secret_arn TEXT NOT NULL,
			tag_key    TEXT NOT NULL,
			tag_value  TEXT NOT NULL DEFAULT '',
			PRIMARY KEY (secret_arn, tag_key)
		);
	`},
	{Version: 3, SQL: `
		ALTER TABLE secrets ADD COLUMN rotation_enabled INTEGER NOT NULL DEFAULT 0;
		ALTER TABLE secrets ADD COLUMN rotation_lambda_arn TEXT NOT NULL DEFAULT '';
		ALTER TABLE secrets ADD COLUMN rotation_rules TEXT NOT NULL DEFAULT '';
		ALTER TABLE secrets ADD COLUMN resource_policy TEXT NOT NULL DEFAULT '';
	`},
	// Up to v1.8.0, RotateSecret put an empty version in front of the value.
	// Drop versions without a value, and make the newest one left current again.
	{Version: 4, SQL: `
		DELETE FROM secret_versions
		WHERE COALESCE(secret_string, '') = '' AND COALESCE(LENGTH(secret_binary), 0) = 0;
		UPDATE secret_versions
		SET version_stages = REPLACE(version_stages, 'AWSPREVIOUS', '') || ',AWSCURRENT'
		WHERE rowid IN (SELECT MAX(rowid) FROM secret_versions GROUP BY secret_arn)
		  AND secret_arn NOT IN (SELECT secret_arn FROM secret_versions WHERE version_stages LIKE '%AWSCURRENT%');
	`},
}

type Secret struct {
	ARN               string
	Name              string
	AccountID         string
	Description       string
	KMSKeyID          string
	CreatedAt         time.Time
	DeletedAt         *time.Time
	RotationEnabled   bool
	RotationLambdaARN string
	RotationRules     string // JSON
	ResourcePolicy    string // JSON
}

type SecretVersion struct {
	SecretARN     string
	SecretName    string
	VersionID     string
	VersionStages []string
	SecretValue
	CreatedAt time.Time
}

// SecretValue is what a version holds: one of the two, never both.
type SecretValue struct {
	String string
	Binary string // base64, as on the wire and in the database
}

func (v SecretValue) empty() bool { return v == SecretValue{} }

type SecretStore struct {
	store *sqlite.Store
}

func NewSecretStore(dataDir string) (*SecretStore, error) {
	dbPath := filepath.Join(dataDir, "secretsmanager.db")
	s, err := sqlite.Open(dbPath, migrations)
	if err != nil {
		return nil, err
	}
	return &SecretStore{store: s}, nil
}

func (s *SecretStore) Close() error { return s.store.Close() }

func (s *SecretStore) CreateSecret(arn, name, accountID, description, kmsKeyID, versionID string, value SecretValue) (*Secret, error) {
	now := time.Now().Unix()
	tx, err := s.store.DB().Begin()
	if err != nil {
		return nil, err
	}
	defer tx.Rollback() //nolint:errcheck

	_, err = tx.Exec(
		`INSERT INTO secrets (arn, name, account_id, description, kms_key_id, created_at) VALUES (?, ?, ?, ?, ?, ?)`,
		arn, name, accountID, description, kmsKeyID, now,
	)
	if err != nil {
		if sqlite.IsUniqueConstraintError(err) {
			return nil, fmt.Errorf("secret already exists: %s", name)
		}
		return nil, err
	}
	if !value.empty() {
		if _, err := putVersion(tx, arn, versionID, value, nil); err != nil {
			return nil, err
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return &Secret{ARN: arn, Name: name, AccountID: accountID, Description: description, KMSKeyID: kmsKeyID, CreatedAt: time.Unix(now, 0)}, nil
}

func (s *SecretStore) GetSecret(nameOrARN string) (*Secret, error) {
	row := s.store.DB().QueryRow(
		`SELECT arn, name, account_id, description, kms_key_id, created_at, deleted_at,
		        rotation_enabled, rotation_lambda_arn, rotation_rules, resource_policy
		 FROM secrets WHERE (arn = ? OR name = ?)`,
		nameOrARN, nameOrARN,
	)
	return scanSecret(row)
}

func scanSecret(row *sql.Row) (*Secret, error) {
	var sec Secret
	var createdAt int64
	var deletedAt sql.NullInt64
	var rotEnabled int
	if err := row.Scan(
		&sec.ARN, &sec.Name, &sec.AccountID, &sec.Description, &sec.KMSKeyID,
		&createdAt, &deletedAt,
		&rotEnabled, &sec.RotationLambdaARN, &sec.RotationRules, &sec.ResourcePolicy,
	); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, ErrSecretNotFound
		}
		return nil, err
	}
	sec.CreatedAt = time.Unix(createdAt, 0)
	if deletedAt.Valid {
		t := time.Unix(deletedAt.Int64, 0)
		sec.DeletedAt = &t
	}
	sec.RotationEnabled = rotEnabled != 0
	return &sec, nil
}

func (s *SecretStore) ListSecrets(accountID string) ([]Secret, error) {
	rows, err := s.store.DB().Query(
		`SELECT arn, name, account_id, description, kms_key_id, created_at, deleted_at,
		        rotation_enabled, rotation_lambda_arn, rotation_rules, resource_policy
		 FROM secrets WHERE account_id = ? AND deleted_at IS NULL ORDER BY created_at`,
		accountID,
	)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var secrets []Secret
	for rows.Next() {
		var sec Secret
		var createdAt int64
		var deletedAt sql.NullInt64
		var rotEnabled int
		if err := rows.Scan(
			&sec.ARN, &sec.Name, &sec.AccountID, &sec.Description, &sec.KMSKeyID,
			&createdAt, &deletedAt,
			&rotEnabled, &sec.RotationLambdaARN, &sec.RotationRules, &sec.ResourcePolicy,
		); err != nil {
			return nil, err
		}
		sec.CreatedAt = time.Unix(createdAt, 0)
		sec.RotationEnabled = rotEnabled != 0
		secrets = append(secrets, sec)
	}
	return secrets, rows.Err()
}

func (s *SecretStore) DeleteSecret(nameOrARN string) error {
	now := time.Now().Unix()
	res, err := s.store.DB().Exec(
		`UPDATE secrets SET deleted_at = ? WHERE (arn = ? OR name = ?) AND deleted_at IS NULL`,
		now, nameOrARN, nameOrARN,
	)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrSecretNotFound
	}
	return nil
}

// PurgeSecret removes a secret with its versions and tags at once.
func (s *SecretStore) PurgeSecret(arn string) error {
	tx, err := s.store.DB().Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback() //nolint:errcheck
	for _, stmt := range []string{
		`DELETE FROM secret_versions WHERE secret_arn = ?`,
		`DELETE FROM secret_tags WHERE secret_arn = ?`,
		`DELETE FROM secrets WHERE arn = ?`,
	} {
		if _, err := tx.Exec(stmt, arn); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// activeSecret returns a secret that is not scheduled for deletion.
func (s *SecretStore) activeSecret(nameOrARN string) (*Secret, error) {
	sec, err := s.GetSecret(nameOrARN)
	if err != nil {
		return nil, err
	}
	if sec.DeletedAt != nil {
		return nil, ErrSecretDeleted
	}
	return sec, nil
}

func (s *SecretStore) PutSecretValue(nameOrARN, versionID string, value SecretValue, stages []string) (*SecretVersion, error) {
	sec, err := s.activeSecret(nameOrARN)
	if err != nil {
		return nil, err
	}
	tx, err := s.store.DB().Begin()
	if err != nil {
		return nil, err
	}
	defer tx.Rollback() //nolint:errcheck
	attached, err := putVersion(tx, sec.ARN, versionID, value, stages)
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return &SecretVersion{SecretARN: sec.ARN, SecretName: sec.Name, VersionID: versionID, VersionStages: attached, SecretValue: value}, nil
}

// putVersion stores a value and returns the stages of its version. Without
// stages the version becomes AWSCURRENT, and so does the first of a secret.
func putVersion(tx *sql.Tx, arn, versionID string, value SecretValue, stages []string) ([]string, error) {
	versions, err := readVersions(tx, arn)
	if err != nil {
		return nil, err
	}
	i := slices.IndexFunc(versions, func(v SecretVersionInfo) bool { return v.VersionID == versionID })
	if i >= 0 {
		stored, err := readValue(tx, arn, versionID)
		if err != nil {
			return nil, err
		}
		if stored == value {
			return versions[i].VersionStages, nil
		}
		// A rotation creates its version before the function supplies the value.
		if !stored.empty() {
			return nil, &Error{"ResourceExistsException", fmt.Sprintf("You can't use ClientRequestToken %s because that value is already in use for a version of secret %s.", versionID, arn)}
		}
	}
	if len(stages) == 0 || len(versions) == 0 && !slices.Contains(stages, stageCurrent) {
		stages = append(slices.Clone(stages), stageCurrent)
	}
	// The binary column is a BLOB that has always held base64 text.
	_, err = tx.Exec(
		`INSERT INTO secret_versions (secret_arn, version_id, version_stages, secret_string, secret_binary, created_at) VALUES (?, ?, '', ?, ?, ?)
		 ON CONFLICT (secret_arn, version_id) DO UPDATE SET secret_string = excluded.secret_string, secret_binary = excluded.secret_binary`,
		arn, versionID, value.String, []byte(value.Binary), time.Now().Unix(),
	)
	if err != nil {
		return nil, err
	}
	return attachStages(tx, arn, versionID, stages)
}

// attachStages moves stages to a version and returns all the stages it then
// has. Each stage is on one version, and the version that loses AWSCURRENT gets
// AWSPREVIOUS.
func attachStages(tx *sql.Tx, arn, versionID string, stages []string) ([]string, error) {
	versions, err := readVersions(tx, arn)
	if err != nil {
		return nil, err
	}
	move := func(stage, to string) (from string) {
		for i := range versions {
			v := &versions[i]
			had := slices.Contains(v.VersionStages, stage)
			switch {
			case v.VersionID == to && !had:
				v.VersionStages = append(v.VersionStages, stage)
			case v.VersionID != to && had:
				v.VersionStages = slices.DeleteFunc(v.VersionStages, func(s string) bool { return s == stage })
				from = v.VersionID
			}
		}
		return from
	}
	for _, stage := range stages {
		if from := move(stage, versionID); stage == stageCurrent && from != "" {
			move(stagePrevious, from)
		}
	}
	var attached []string
	for _, v := range versions {
		if v.VersionID == versionID {
			attached = v.VersionStages
		}
		if err := writeStages(tx, arn, v); err != nil {
			return nil, err
		}
	}
	return attached, nil
}

func writeStages(tx *sql.Tx, arn string, v SecretVersionInfo) error {
	_, err := tx.Exec(`UPDATE secret_versions SET version_stages = ? WHERE secret_arn = ? AND version_id = ?`,
		strings.Join(v.VersionStages, ","), arn, v.VersionID)
	return err
}

type querier interface {
	Query(query string, args ...any) (*sql.Rows, error)
	QueryRow(query string, args ...any) *sql.Row
}

// readVersions returns the versions of a secret, oldest first.
func readVersions(q querier, arn string) ([]SecretVersionInfo, error) {
	rows, err := q.Query(`SELECT version_id, version_stages, created_at FROM secret_versions WHERE secret_arn = ? ORDER BY rowid`, arn)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var versions []SecretVersionInfo
	for rows.Next() {
		var v SecretVersionInfo
		var stages string
		var createdAt int64
		if err := rows.Scan(&v.VersionID, &stages, &createdAt); err != nil {
			return nil, err
		}
		v.CreatedAt = time.Unix(createdAt, 0)
		v.VersionStages = strings.FieldsFunc(stages, func(r rune) bool { return r == ',' })
		versions = append(versions, v)
	}
	return versions, rows.Err()
}

func readValue(q querier, arn, versionID string) (SecretValue, error) {
	var text sql.NullString
	var binary []byte
	err := q.QueryRow(`SELECT secret_string, secret_binary FROM secret_versions WHERE secret_arn = ? AND version_id = ?`, arn, versionID).Scan(&text, &binary)
	return SecretValue{String: text.String, Binary: string(binary)}, err
}

func (s *SecretStore) GetSecretValue(nameOrARN, versionID, versionStage string) (*SecretVersion, error) {
	sec, err := s.activeSecret(nameOrARN)
	if err != nil {
		return nil, err
	}
	versions, err := readVersions(s.store.DB(), sec.ARN)
	if err != nil {
		return nil, err
	}
	notFound := &Error{"ResourceNotFoundException", "Secrets Manager can't find the specified secret value for VersionId: " + versionID}
	if versionID == "" {
		if versionStage == "" {
			versionStage = stageCurrent
		}
		notFound.Message = "Secrets Manager can't find the specified secret value for staging label: " + versionStage
	}
	for _, v := range slices.Backward(versions) {
		if versionID != "" && v.VersionID != versionID {
			continue
		}
		if versionStage != "" && !slices.Contains(v.VersionStages, versionStage) {
			if versionID != "" {
				return nil, &Error{"InvalidRequestException", "You provided a VersionStage that is not associated to the provided VersionId."}
			}
			continue
		}
		value, err := readValue(s.store.DB(), sec.ARN, v.VersionID)
		if err != nil {
			return nil, err
		}
		if value.empty() {
			return nil, notFound
		}
		return &SecretVersion{SecretARN: sec.ARN, SecretName: sec.Name, VersionID: v.VersionID, VersionStages: v.VersionStages, SecretValue: value, CreatedAt: v.CreatedAt}, nil
	}
	return nil, notFound
}

// UpdateSecret changes the metadata and, when value is not empty, stores it as
// the current version. A nil description stays as it is.
func (s *SecretStore) UpdateSecret(nameOrARN string, description *string, kmsKeyID, versionID string, value SecretValue) (*Secret, error) {
	sec, err := s.activeSecret(nameOrARN)
	if err != nil {
		return nil, err
	}
	if description != nil {
		sec.Description = *description
	}
	if kmsKeyID != "" {
		sec.KMSKeyID = kmsKeyID
	}
	tx, err := s.store.DB().Begin()
	if err != nil {
		return nil, err
	}
	defer tx.Rollback() //nolint:errcheck
	_, err = tx.Exec(
		`UPDATE secrets SET description = ?, kms_key_id = ? WHERE arn = ?`,
		sec.Description, sec.KMSKeyID, sec.ARN,
	)
	if err != nil {
		return nil, err
	}
	if !value.empty() {
		if _, err := putVersion(tx, sec.ARN, versionID, value, nil); err != nil {
			return nil, err
		}
	}
	return sec, tx.Commit()
}

func (s *SecretStore) RestoreSecret(nameOrARN string) (*Secret, error) {
	sec, err := s.GetSecret(nameOrARN)
	if err != nil {
		return nil, err
	}
	if sec.DeletedAt == nil {
		return sec, nil
	}
	_, err = s.store.DB().Exec(
		`UPDATE secrets SET deleted_at = NULL WHERE arn = ?`,
		sec.ARN,
	)
	if err != nil {
		return nil, err
	}
	sec.DeletedAt = nil
	return sec, nil
}

type Tag struct {
	Key   string
	Value string
}

func (s *SecretStore) TagResource(nameOrARN string, tags []Tag) error {
	sec, err := s.GetSecret(nameOrARN)
	if err != nil {
		return err
	}
	tx, err := s.store.DB().Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback() //nolint:errcheck
	for _, t := range tags {
		_, err = tx.Exec(
			`INSERT OR REPLACE INTO secret_tags (secret_arn, tag_key, tag_value) VALUES (?, ?, ?)`,
			sec.ARN, t.Key, t.Value,
		)
		if err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *SecretStore) GetTags(arn string) ([]Tag, error) {
	rows, err := s.store.DB().Query(
		`SELECT tag_key, tag_value FROM secret_tags WHERE secret_arn = ? ORDER BY tag_key`,
		arn,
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

func (s *SecretStore) UntagResource(nameOrARN string, tagKeys []string) error {
	sec, err := s.GetSecret(nameOrARN)
	if err != nil {
		return err
	}
	tx, err := s.store.DB().Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback() //nolint:errcheck
	for _, k := range tagKeys {
		_, err = tx.Exec(`DELETE FROM secret_tags WHERE secret_arn = ? AND tag_key = ?`, sec.ARN, k)
		if err != nil {
			return err
		}
	}
	return tx.Commit()
}

// RotateSecret enables rotation and records lambda ARN + rules. With a
// versionID it also creates the AWSPENDING version that the rotation function
// fills; it has no value and cannot be read until then. It reports false when
// that version exists already, which means the request is a repeated one.
func (s *SecretStore) RotateSecret(arn, lambdaARN, rulesJSON, versionID string) (bool, error) {
	tx, err := s.store.DB().Begin()
	if err != nil {
		return false, err
	}
	defer tx.Rollback() //nolint:errcheck
	_, err = tx.Exec(
		`UPDATE secrets SET rotation_enabled = 1, rotation_lambda_arn = ?, rotation_rules = ? WHERE arn = ?`,
		lambdaARN, rulesJSON, arn,
	)
	if err != nil {
		return false, err
	}
	if versionID != "" {
		versions, err := readVersions(tx, arn)
		if err != nil {
			return false, err
		}
		for _, v := range versions {
			if v.VersionID == versionID {
				return false, nil
			}
			if slices.Contains(v.VersionStages, stagePending) && !slices.Contains(v.VersionStages, stageCurrent) {
				return false, &Error{"InvalidRequestException", "A previous rotation isn't complete. Remove the staging label AWSPENDING from version " + v.VersionID + " to start another one."}
			}
		}
		if _, err := tx.Exec(`INSERT INTO secret_versions (secret_arn, version_id, version_stages, created_at) VALUES (?, ?, '', ?)`, arn, versionID, time.Now().Unix()); err != nil {
			return false, err
		}
		if _, err := attachStages(tx, arn, versionID, []string{stagePending}); err != nil {
			return false, err
		}
	}
	return true, tx.Commit()
}

// DropEmptyVersion deletes the version of a rotation that got no value.
func (s *SecretStore) DropEmptyVersion(arn, versionID string) error {
	_, err := s.store.DB().Exec(
		`DELETE FROM secret_versions WHERE secret_arn = ? AND version_id = ? AND secret_string IS NULL AND secret_binary IS NULL`,
		arn, versionID,
	)
	return err
}

// CancelRotateSecret disables rotation.
func (s *SecretStore) CancelRotateSecret(nameOrARN string) (*Secret, error) {
	sec, err := s.GetSecret(nameOrARN)
	if err != nil {
		return nil, err
	}
	_, err = s.store.DB().Exec(
		`UPDATE secrets SET rotation_enabled = 0, rotation_lambda_arn = '', rotation_rules = '' WHERE arn = ?`,
		sec.ARN,
	)
	if err != nil {
		return nil, err
	}
	sec.RotationEnabled = false
	sec.RotationLambdaARN = ""
	sec.RotationRules = ""
	return sec, nil
}

type SecretVersionInfo struct {
	VersionID     string
	VersionStages []string
	CreatedAt     time.Time
}

// ListSecretVersionIds returns all versions for a secret.
func (s *SecretStore) ListSecretVersionIds(nameOrARN string, includeDeprecated bool) ([]SecretVersionInfo, error) {
	sec, err := s.GetSecret(nameOrARN)
	if err != nil {
		return nil, err
	}
	versions, err := readVersions(s.store.DB(), sec.ARN)
	if includeDeprecated {
		return versions, err
	}
	return slices.DeleteFunc(versions, func(v SecretVersionInfo) bool { return len(v.VersionStages) == 0 }), err
}

// UpdateSecretVersionStage moves a stage label between versions.
func (s *SecretStore) UpdateSecretVersionStage(nameOrARN, stage, moveToVersionID, removeFromVersionID string) error {
	sec, err := s.activeSecret(nameOrARN)
	if err != nil {
		return err
	}
	tx, err := s.store.DB().Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback() //nolint:errcheck
	versions, err := readVersions(tx, sec.ARN)
	if err != nil {
		return err
	}

	var holder *SecretVersionInfo
	targetExists := false
	for i := range versions {
		if slices.Contains(versions[i].VersionStages, stage) {
			holder = &versions[i]
		}
		targetExists = targetExists || versions[i].VersionID == moveToVersionID
	}
	refuse := func(format string, args ...any) error {
		return &Error{"InvalidParameterException", fmt.Sprintf(format, args...)}
	}
	switch {
	case holder == nil && removeFromVersionID != "":
		return refuse("Staging label %s isn't currently attached to version %s.", stage, removeFromVersionID)
	case holder != nil && removeFromVersionID == "":
		return refuse("The parameter RemoveFromVersionId can't be empty. Staging label %s is currently attached to version %s, so you must explicitly reference that version in RemoveFromVersionId.", stage, holder.VersionID)
	case holder != nil && removeFromVersionID != holder.VersionID:
		return refuse("When you move staging label %s, if you specify RemoveFromVersionId, it must be set to the version that currently has the staging label %s.", stage, holder.VersionID)
	case moveToVersionID == "" && removeFromVersionID == "":
		return refuse("You must specify MoveToVersionId or RemoveFromVersionId.")
	case moveToVersionID == "" && stage == stageCurrent:
		return refuse("You can only move staging label AWSCURRENT to a different secret version. It can't be completely removed.")
	case moveToVersionID == "":
		holder.VersionStages = slices.DeleteFunc(holder.VersionStages, func(s string) bool { return s == stage })
		err = writeStages(tx, sec.ARN, *holder)
	case !targetExists:
		return &Error{"ResourceNotFoundException", "Secrets Manager can't find the specified secret version: " + moveToVersionID}
	default:
		_, err = attachStages(tx, sec.ARN, moveToVersionID, []string{stage})
	}
	if err != nil {
		return err
	}
	return tx.Commit()
}

// PutResourcePolicy stores a resource policy on the secret.
func (s *SecretStore) PutResourcePolicy(nameOrARN, policy string) (*Secret, error) {
	sec, err := s.GetSecret(nameOrARN)
	if err != nil {
		return nil, err
	}
	_, err = s.store.DB().Exec(
		`UPDATE secrets SET resource_policy = ? WHERE arn = ?`,
		policy, sec.ARN,
	)
	if err != nil {
		return nil, err
	}
	sec.ResourcePolicy = policy
	return sec, nil
}

// GetResourcePolicy returns the stored resource policy.
func (s *SecretStore) GetResourcePolicy(nameOrARN string) (*Secret, error) {
	return s.GetSecret(nameOrARN)
}

// DeleteResourcePolicy clears the resource policy.
func (s *SecretStore) DeleteResourcePolicy(nameOrARN string) (*Secret, error) {
	return s.PutResourcePolicy(nameOrARN, "")
}
