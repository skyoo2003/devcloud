// SPDX-License-Identifier: Apache-2.0

package azuretable

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/skyoo2003/devcloud/internal/shared"
	"github.com/skyoo2003/devcloud/internal/storage/sqlite"
)

var (
	ErrTableNotFound       = errors.New("TableNotFound")
	ErrTableAlreadyExists  = errors.New("TableAlreadyExists")
	ErrEntityNotFound      = errors.New("EntityNotFound")
	ErrEntityAlreadyExists = errors.New("EntityAlreadyExists")
	ErrInvalidTableName    = errors.New("InvalidTableName")
	ErrConditionNotMet     = errors.New("UpdateConditionNotSatisfied")
)

type TableInfo struct {
	TableName string `json:"TableName"`
}

type Entity = map[string]any

type Store struct {
	mu    sync.RWMutex
	store *sqlite.Store
}

var migrations = []sqlite.Migration{
	{
		Version: 1,
		SQL: `
CREATE TABLE IF NOT EXISTS tables (
    account TEXT NOT NULL,
    name TEXT NOT NULL,
    created_at TIMESTAMP NOT NULL,
    PRIMARY KEY (account, name)
);

CREATE TABLE IF NOT EXISTS entities (
    account TEXT NOT NULL,
    table_name TEXT NOT NULL,
    partition_key TEXT NOT NULL,
    row_key TEXT NOT NULL,
    data TEXT NOT NULL,
    timestamp TIMESTAMP NOT NULL,
    etag TEXT NOT NULL,
    PRIMARY KEY (account, table_name, partition_key, row_key)
);
CREATE INDEX IF NOT EXISTS idx_entities_table ON entities (account, table_name);
`,
	},
}

func NewStore(dataDir string) (*Store, error) {
	dbPath := filepath.Join(dataDir, "table.db")
	s, err := sqlite.Open(dbPath, migrations)
	if err != nil {
		return nil, err
	}
	return &Store{store: s}, nil
}

func (s *Store) Close() error {
	return s.store.Close()
}

func (s *Store) CreateTable(account, name string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if name == "" || strings.Contains(name, "/") || strings.Contains(name, "\\") {
		return ErrInvalidTableName
	}
	if account == "" {
		account = "devstoreaccount1"
	}

	var exists int
	err := s.store.DB().QueryRow("SELECT COUNT(*) FROM tables WHERE account = ? AND name = ?", account, name).Scan(&exists)
	if err != nil {
		return err
	}
	if exists > 0 {
		return ErrTableAlreadyExists
	}

	_, err = s.store.DB().Exec("INSERT INTO tables (account, name, created_at) VALUES (?, ?, ?)",
		account, name, shared.UniqueTime())
	return err
}

func (s *Store) DeleteTable(account, name string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if account == "" {
		account = "devstoreaccount1"
	}

	res, err := s.store.DB().Exec("DELETE FROM tables WHERE account = ? AND name = ?", account, name)
	if err != nil {
		return err
	}
	rows, err := res.RowsAffected()
	if err != nil || rows == 0 {
		return ErrTableNotFound
	}

	_, _ = s.store.DB().Exec("DELETE FROM entities WHERE account = ? AND table_name = ?", account, name)
	return nil
}

func (s *Store) ListTables(account string) ([]TableInfo, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if account == "" {
		account = "devstoreaccount1"
	}

	rows, err := s.store.DB().Query("SELECT name FROM tables WHERE account = ? ORDER BY name ASC", account)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	list := []TableInfo{}
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		list = append(list, TableInfo{TableName: name})
	}
	return list, rows.Err()
}

// requireTable returns ErrTableNotFound if there is no such table.
func (s *Store) requireTable(account, name string) error {
	var count int
	err := s.store.DB().QueryRow("SELECT COUNT(*) FROM tables WHERE account = ? AND name = ?", account, name).Scan(&count)
	if err == nil && count == 0 {
		err = ErrTableNotFound
	}
	return err
}

func (s *Store) InsertEntity(account, tableName string, entity Entity) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if account == "" {
		account = "devstoreaccount1"
	}

	if err := s.requireTable(account, tableName); err != nil {
		return err
	}

	pk, _ := entity["PartitionKey"].(string)
	rk, _ := entity["RowKey"].(string)
	if pk == "" || rk == "" {
		return errors.New("PartitionKey and RowKey are required")
	}

	now := shared.UniqueTime()
	etag := fmt.Sprintf("W/\"datetime'%s'\"", now.Format(time.RFC3339Nano))
	entity["Timestamp"] = now.Format(time.RFC3339)
	entity["odata.etag"] = etag

	dataBytes, err := json.Marshal(entity)
	if err != nil {
		return err
	}

	var exists int
	_ = s.store.DB().QueryRow("SELECT COUNT(*) FROM entities WHERE account = ? AND table_name = ? AND partition_key = ? AND row_key = ?",
		account, tableName, pk, rk).Scan(&exists)
	if exists > 0 {
		return ErrEntityAlreadyExists
	}

	_, err = s.store.DB().Exec(
		"INSERT INTO entities (account, table_name, partition_key, row_key, data, timestamp, etag) VALUES (?, ?, ?, ?, ?, ?, ?)",
		account, tableName, pk, rk, string(dataBytes), now, etag)
	return err
}

func (s *Store) GetEntity(account, tableName, pk, rk string) (Entity, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if account == "" {
		account = "devstoreaccount1"
	}

	var dataStr string
	err := s.store.DB().QueryRow(
		"SELECT data FROM entities WHERE account = ? AND table_name = ? AND partition_key = ? AND row_key = ?",
		account, tableName, pk, rk).Scan(&dataStr)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, ErrEntityNotFound
		}
		return nil, err
	}

	var entity Entity
	if err := json.Unmarshal([]byte(dataStr), &entity); err != nil {
		return nil, err
	}
	return entity, nil
}

// UpdateEntity replaces an entity, or merges properties into it, and returns the
// new ETag. Without ifMatch it creates an entity that does not exist.
func (s *Store) UpdateEntity(account, tableName, pk, rk string, entity Entity, merge bool, ifMatch string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if account == "" {
		account = "devstoreaccount1"
	}
	if err := s.requireTable(account, tableName); err != nil {
		return "", err
	}

	existingDataStr, err := s.matchEntity(account, tableName, pk, rk, ifMatch)
	if err != nil && (!errors.Is(err, ErrEntityNotFound) || ifMatch != "") {
		return "", err
	}

	targetEntity := make(Entity)
	if merge && err == nil {
		if err := json.Unmarshal([]byte(existingDataStr), &targetEntity); err != nil {
			return "", err
		}
	}
	for k, v := range entity {
		if v == nil {
			continue // the same as an absent property
		}
		if _, typed := entity[k+"@odata.type"]; !typed {
			delete(targetEntity, k+"@odata.type") // of the value that v replaces
		}
		targetEntity[k] = v
	}
	targetEntity["PartitionKey"] = pk
	targetEntity["RowKey"] = rk
	now := shared.UniqueTime()
	etag := fmt.Sprintf("W/\"datetime'%s'\"", now.Format(time.RFC3339Nano))
	targetEntity["Timestamp"] = now.Format(time.RFC3339)
	targetEntity["odata.etag"] = etag

	dataBytes, err := json.Marshal(targetEntity)
	if err != nil {
		return "", err
	}

	_, err = s.store.DB().Exec(
		"INSERT OR REPLACE INTO entities (account, table_name, partition_key, row_key, data, timestamp, etag) VALUES (?, ?, ?, ?, ?, ?, ?)",
		account, tableName, pk, rk, string(dataBytes), now, etag)
	return etag, err
}

// matchEntity returns the stored entity. ifMatch is the ETag that it must have;
// "" and "*" allow any.
func (s *Store) matchEntity(account, tableName, pk, rk, ifMatch string) (string, error) {
	var data, etag string
	err := s.store.DB().QueryRow(
		"SELECT data, etag FROM entities WHERE account = ? AND table_name = ? AND partition_key = ? AND row_key = ?",
		account, tableName, pk, rk).Scan(&data, &etag)
	if errors.Is(err, sql.ErrNoRows) {
		return "", ErrEntityNotFound
	}
	if err == nil && ifMatch != "" && ifMatch != "*" && ifMatch != etag {
		return "", ErrConditionNotMet
	}
	return data, err
}

func (s *Store) DeleteEntity(account, tableName, pk, rk, ifMatch string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if account == "" {
		account = "devstoreaccount1"
	}

	if _, err := s.matchEntity(account, tableName, pk, rk, ifMatch); err != nil {
		return err
	}
	_, err := s.store.DB().Exec(
		"DELETE FROM entities WHERE account = ? AND table_name = ? AND partition_key = ? AND row_key = ?",
		account, tableName, pk, rk)
	return err
}

// EntityKey is the key of an entity in its table.
type EntityKey struct{ PartitionKey, RowKey string }

// QueryEntities returns up to limit entities that match, in the order of their
// keys and starting at from, and the key of the one after them, if any.
func (s *Store) QueryEntities(account, tableName string, match func(Entity) bool, from EntityKey, limit int) ([]Entity, *EntityKey, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if account == "" {
		account = "devstoreaccount1"
	}
	if err := s.requireTable(account, tableName); err != nil {
		return nil, nil, err
	}

	rows, err := s.store.DB().Query(
		`SELECT partition_key, row_key, data FROM entities WHERE account = ? AND table_name = ?
			AND (partition_key, row_key) >= (?, ?) ORDER BY partition_key, row_key`,
		account, tableName, from.PartitionKey, from.RowKey)
	if err != nil {
		return nil, nil, err
	}
	defer func() { _ = rows.Close() }()

	list := []Entity{}
	for rows.Next() {
		var key EntityKey
		var data string
		if err := rows.Scan(&key.PartitionKey, &key.RowKey, &data); err != nil {
			return nil, nil, err
		}
		var ent Entity
		if err := json.Unmarshal([]byte(data), &ent); err != nil {
			return nil, nil, fmt.Errorf("read entity %q %q: %w", key.PartitionKey, key.RowKey, err)
		}
		if !match(ent) {
			continue
		}
		if len(list) == limit {
			return list, &key, nil
		}
		list = append(list, ent)
	}
	return list, nil, rows.Err()
}
