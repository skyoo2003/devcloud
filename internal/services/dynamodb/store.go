// SPDX-License-Identifier: Apache-2.0

package dynamodb

import (
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	sqlitedriver "modernc.org/sqlite"

	"github.com/skyoo2003/devcloud/internal/storage/sqlite"
)

// Sentinel errors for DynamoStore operations.
var (
	ErrTableAlreadyExists = errors.New("table already exists")
	ErrTableNotFound      = errors.New("table not found")
	ErrItemNotFound       = errors.New("item not found")

	errBadStartKey = errors.New("invalid ExclusiveStartKey")
)

// KeyDef describes a DynamoDB key attribute definition.
// Type must be "S" (string), "N" (number), or "B" (binary).
// KeyType is "HASH" or "RANGE" (used for index key schemas).
type KeyDef struct {
	Name    string `json:"Name"`
	Type    string `json:"Type"`    // attribute type: S, N, B
	KeyType string `json:"KeyType"` // HASH or RANGE
}

// IndexDef describes a Global or Local Secondary Index.
type IndexDef struct {
	IndexName      string   `json:"IndexName"`
	KeySchema      []KeyDef `json:"KeySchema"`
	ProjectionType string   `json:"ProjectionType"` // ALL, KEYS_ONLY, INCLUDE

	NonKeyAttributes []string   `json:"NonKeyAttributes,omitempty"`
	Throughput       Throughput `json:"Throughput,omitzero"`
}

// Throughput is provisioned capacity. DevCloud reports it and does not enforce it.
type Throughput struct {
	ReadCapacityUnits  int64 `json:"ReadCapacityUnits"`
	WriteCapacityUnits int64 `json:"WriteCapacityUnits"`
}

// TTLConfig stores TTL configuration for a table.
type TTLConfig struct {
	AttributeName string `json:"AttributeName"`
	Enabled       bool   `json:"Enabled"`
}

// StreamSpec captures the DynamoDB StreamSpecification attached to a table.
type StreamSpec struct {
	Enabled  bool   `json:"Enabled"`
	ViewType string `json:"ViewType,omitempty"`
}

// TableInfo holds metadata for a DynamoDB table.
type TableInfo struct {
	Name                   string     `json:"Name"`
	PartitionKey           KeyDef     `json:"PartitionKey"`
	SortKey                *KeyDef    `json:"SortKey,omitempty"`
	Status                 string     `json:"Status"`
	CreatedAt              time.Time  `json:"CreatedAt"`
	GlobalSecondaryIndexes []IndexDef `json:"GlobalSecondaryIndexes,omitempty"`
	LocalSecondaryIndexes  []IndexDef `json:"LocalSecondaryIndexes,omitempty"`
	BillingMode            string     `json:"BillingMode,omitempty"`
	TableArn               string     `json:"TableArn,omitempty"`
	StreamSpec             StreamSpec `json:"StreamSpecification,omitempty"`
	LatestStreamArn        string     `json:"LatestStreamArn,omitempty"`
	LatestStreamLabel      string     `json:"LatestStreamLabel,omitempty"`

	Throughput          Throughput `json:"Throughput,omitzero"`
	DeletionProtection  bool       `json:"DeletionProtection,omitempty"`
	PointInTimeRecovery bool       `json:"PointInTimeRecovery,omitempty"`
}

// AttributeValue mirrors the DynamoDB AttributeValue union type. omitzero, unlike
// omitempty, keeps an empty list, map or binary.
type AttributeValue struct {
	S    *string                    `json:"S,omitzero"`
	N    *string                    `json:"N,omitzero"`
	B    []byte                     `json:"B,omitzero"`
	BOOL *bool                      `json:"BOOL,omitzero"`
	NULL *bool                      `json:"NULL,omitzero"`
	L    []*AttributeValue          `json:"L,omitzero"`
	M    map[string]*AttributeValue `json:"M,omitzero"`
	SS   []string                   `json:"SS,omitzero"` // String Set
	NS   []string                   `json:"NS,omitzero"` // Number Set
	BS   [][]byte                   `json:"BS,omitzero"` // Binary Set
}

// Item is a DynamoDB item: a map of attribute names to values.
type Item map[string]*AttributeValue

var migrations = []sqlite.Migration{
	{Version: 1, SQL: `
		CREATE TABLE IF NOT EXISTS ddb_tables (
			name TEXT PRIMARY KEY,
			info TEXT NOT NULL
		);
		CREATE TABLE IF NOT EXISTS ddb_items (
			table_name TEXT NOT NULL,
			pk         TEXT NOT NULL,
			sk         TEXT NOT NULL DEFAULT '',
			data       TEXT NOT NULL,
			PRIMARY KEY (table_name, pk, sk)
		);
		CREATE TABLE IF NOT EXISTS ddb_ttl (
			table_name TEXT PRIMARY KEY,
			config     TEXT NOT NULL
		);
		CREATE TABLE IF NOT EXISTS ddb_tags (
			resource_arn TEXT PRIMARY KEY,
			tags         TEXT NOT NULL
		);
	`},
	{Version: 2, SQL: `
		-- Denormalized projection of secondary indexes, keyed by the base-table
		-- item identity so an item's rows can be re-synced on every write. Lets
		-- QueryGSI do an indexed lookup instead of scanning the whole table.
		CREATE TABLE IF NOT EXISTS ddb_gsi (
			table_name TEXT NOT NULL,
			index_name TEXT NOT NULL,
			gsi_pk     TEXT NOT NULL,
			item_pk    TEXT NOT NULL,
			item_sk    TEXT NOT NULL DEFAULT '',
			data       TEXT NOT NULL,
			PRIMARY KEY (table_name, index_name, item_pk, item_sk)
		);
		CREATE INDEX IF NOT EXISTS idx_ddb_gsi_lookup
			ON ddb_gsi (table_name, index_name, gsi_pk);
	`},
	{Version: 3, SQL: `
		-- Index RANGE-key value, so QueryGSI can return items ordered by the
		-- index sort key (base-table item_pk/item_sk are the row identity, not
		-- the index order).
		ALTER TABLE ddb_gsi ADD COLUMN gsi_sk TEXT NOT NULL DEFAULT '';
	`},
	{Version: 4, SQL: `
		CREATE TABLE IF NOT EXISTS ddb_kinesis_destinations (
			table_name TEXT NOT NULL,
			stream_arn TEXT NOT NULL,
			status     TEXT NOT NULL DEFAULT 'ACTIVE',
			PRIMARY KEY (table_name, stream_arn)
		);
		CREATE TABLE IF NOT EXISTS ddb_backups (
			backup_arn  TEXT NOT NULL PRIMARY KEY,
			backup_name TEXT NOT NULL,
			table_name  TEXT NOT NULL,
			table_info  TEXT NOT NULL,
			created_at  DATETIME NOT NULL
		);
		CREATE TABLE IF NOT EXISTS ddb_exports (
			export_arn TEXT NOT NULL PRIMARY KEY,
			table_arn  TEXT NOT NULL,
			s3_bucket  TEXT NOT NULL,
			s3_prefix  TEXT NOT NULL DEFAULT '',
			status     TEXT NOT NULL DEFAULT 'COMPLETED',
			created_at DATETIME NOT NULL
		);
		CREATE TABLE IF NOT EXISTS ddb_imports (
			import_arn TEXT NOT NULL PRIMARY KEY,
			table_arn  TEXT NOT NULL,
			s3_bucket  TEXT NOT NULL,
			s3_prefix  TEXT NOT NULL DEFAULT '',
			status     TEXT NOT NULL DEFAULT 'COMPLETED',
			created_at DATETIME NOT NULL
		);
	`},
	{Version: 5, SQL: `
		-- The items of the backups in ddb_backups, as rows of ddb_items.
		CREATE TABLE ddb_backup_items (
			backup_arn TEXT NOT NULL,
			pk         TEXT NOT NULL,
			sk         TEXT NOT NULL,
			data       TEXT NOT NULL,
			PRIMARY KEY (backup_arn, pk, sk)
		);
		-- Transactions already done, by ClientRequestToken. created_at is in
		-- milliseconds.
		CREATE TABLE ddb_request_tokens (
			operation  TEXT NOT NULL,
			token      TEXT NOT NULL,
			request    TEXT NOT NULL,
			response   BLOB NOT NULL,
			created_at INTEGER NOT NULL,
			PRIMARY KEY (operation, token)
		);
		CREATE INDEX idx_ddb_request_tokens_age ON ddb_request_tokens (created_at);
	`},
	{Version: 6, SQL: `
		-- Number keys used to be stored as they were spelled, so 1 and 1.0 were two
		-- items. Give each number its canonical spelling. If a table has an item for
		-- more than one spelling, the others keep their row as it is: see itemKey.
		CREATE TABLE ddb_rekey (
			table_name TEXT, pk TEXT, sk TEXT, new_pk TEXT, new_sk TEXT,
			PRIMARY KEY (table_name, pk, sk)
		);
		INSERT INTO ddb_rekey
			SELECT table_name, min(pk), sk, new_pk, new_sk FROM (
				SELECT i.table_name, i.pk, i.sk,
					COALESCE(ddb_number_key(t.info, '', 'HASH', i.data), i.pk) AS new_pk,
					COALESCE(ddb_number_key(t.info, '', 'RANGE', i.data), i.sk) AS new_sk
				FROM ddb_items i JOIN ddb_tables t ON t.name = i.table_name
				WHERE t.info LIKE '%"Type":"N"%'
			) AS k
			WHERE (pk <> new_pk OR sk <> new_sk) AND NOT EXISTS (
				SELECT 1 FROM ddb_items c WHERE c.table_name = k.table_name AND c.pk = new_pk AND c.sk = new_sk)
			GROUP BY table_name, new_pk, new_sk;
		UPDATE ddb_items SET pk = r.new_pk, sk = r.new_sk FROM ddb_rekey r
			WHERE ddb_items.table_name = r.table_name AND ddb_items.pk = r.pk AND ddb_items.sk = r.sk;
		UPDATE ddb_gsi SET item_pk = r.new_pk, item_sk = r.new_sk FROM ddb_rekey r
			WHERE ddb_gsi.table_name = r.table_name AND ddb_gsi.item_pk = r.pk AND ddb_gsi.item_sk = r.sk;
		DROP TABLE ddb_rekey;
		UPDATE ddb_gsi SET
			gsi_pk = COALESCE(ddb_number_key(t.info, index_name, 'HASH', data), gsi_pk),
			gsi_sk = COALESCE(ddb_number_key(t.info, index_name, 'RANGE', data), gsi_sk)
			FROM ddb_tables t WHERE t.name = ddb_gsi.table_name AND t.info LIKE '%"Type":"N"%';
	`},
}

func init() {
	sqlitedriver.MustRegisterDeterministicScalarFunction("ddb_number_key", 4,
		func(_ *sqlitedriver.FunctionContext, args []driver.Value) (driver.Value, error) {
			var text [4]string
			for i, a := range args {
				text[i], _ = a.(string)
			}
			return numberKey(text[0], text[1], text[2], text[3])
		})
}

// numberKey returns the canonical number that an item holds in a key of its table
// or of an index, or nil if it holds no number there. Migration 6 depends on it.
func numberKey(tableInfo, index, kind, data string) (driver.Value, error) {
	var table TableInfo
	if err := json.Unmarshal([]byte(tableInfo), &table); err != nil {
		return nil, err
	}
	var item Item
	if err := json.Unmarshal([]byte(data), &item); err != nil {
		return nil, err
	}
	key := table.SortKey
	if kind == "HASH" {
		key = &table.PartitionKey
	}
	if index != "" {
		idx := findIndex(&table, index)
		if idx == nil {
			return nil, nil
		}
		key = indexKey(*idx, kind)
	}
	if key == nil || typeOf(item[key.Name]) != "N" {
		return nil, nil
	}
	return attributeStringValue(item[key.Name])
}

// DynamoStore is a SQLite-backed store for DynamoDB tables and items. Table
// metadata is cached in memory (loaded on open); items live in SQLite.
type DynamoStore struct {
	db     *sqlite.Store
	tables map[string]*TableInfo
	mu     sync.RWMutex
	tagsMu sync.Mutex // serializes the tag read-modify-write in PutTags/RemoveTags
	tx     *sql.Tx    // set only on the store that Atomically passes to its callback
}

// NewDynamoStore opens (or creates) a SQLite database under dir and loads
// existing table metadata.
func NewDynamoStore(dir string) (*DynamoStore, error) {
	db, err := sqlite.Open(filepath.Join(dir, "dynamodb.db"), migrations)
	if err != nil {
		return nil, fmt.Errorf("open dynamodb store: %w", err)
	}

	s := &DynamoStore{
		db:     db,
		tables: make(map[string]*TableInfo),
	}

	if err := s.loadTableMeta(); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("load table metadata: %w", err)
	}

	return s, nil
}

// loadTableMeta reads all persisted table metadata into the in-memory map.
func (s *DynamoStore) loadTableMeta() error {
	rows, err := s.db.DB().Query(`SELECT info FROM ddb_tables`)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var raw string
		if err := rows.Scan(&raw); err != nil {
			return err
		}
		var info TableInfo
		if err := json.Unmarshal([]byte(raw), &info); err != nil {
			return err
		}
		s.tables[info.Name] = &info
	}
	return rows.Err()
}

// Atomically runs fn on a store whose item reads and writes share one SQLite
// transaction, and rolls all of them back if fn returns an error. The caller
// must keep other writers out until it returns.
func (s *DynamoStore) Atomically(fn func(*DynamoStore) error) error {
	return s.inTx(func(tx *sql.Tx) error {
		return fn(&DynamoStore{db: s.db, tables: s.tables, tx: tx})
	})
}

// inTx runs fn in the store's open transaction, or in a new one of its own.
func (s *DynamoStore) inTx(fn func(*sql.Tx) error) error {
	if s.tx != nil {
		return fn(s.tx)
	}
	tx, err := s.db.DB().Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }() // no-op after Commit
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit()
}

// query reads through the store's open transaction, if it has one.
func (s *DynamoStore) query(query string, args ...any) (*sql.Rows, error) {
	if s.tx != nil {
		return s.tx.Query(query, args...)
	}
	return s.db.DB().Query(query, args...)
}

// Close closes the underlying database.
func (s *DynamoStore) Close() error {
	return s.db.Close()
}

// attributeStringValue extracts the string representation of an AttributeValue key
// field. Every spelling of a number has the same one.
func attributeStringValue(av *AttributeValue) (string, error) {
	if av == nil {
		return "", fmt.Errorf("attribute value is nil")
	}
	if av.S != nil {
		return *av.S, nil
	}
	if av.N != nil {
		n, err := canonicalNumber(*av.N)
		if err != nil {
			return *av.N, nil //nolint:nilerr // numbers out of range are stored as they are
		}
		return n, nil
	}
	if av.B != nil {
		return string(av.B), nil
	}
	return "", fmt.Errorf("unsupported attribute value type for key")
}

// keyValues derives the partition and (optional) sort key string values for an
// item or key map, given its table's schema.
func keyValues(table *TableInfo, item Item) (pk, sk string, err error) {
	pkAttr, ok := item[table.PartitionKey.Name]
	if !ok {
		return "", "", fmt.Errorf("missing partition key attribute %q", table.PartitionKey.Name)
	}
	pk, err = attributeStringValue(pkAttr)
	if err != nil {
		return "", "", fmt.Errorf("partition key value: %w", err)
	}
	if table.SortKey != nil {
		skAttr, ok := item[table.SortKey.Name]
		if !ok {
			return "", "", fmt.Errorf("missing sort key attribute %q", table.SortKey.Name)
		}
		sk, err = attributeStringValue(skAttr)
		if err != nil {
			return "", "", fmt.Errorf("sort key value: %w", err)
		}
	}
	return pk, sk, nil
}

// itemKey returns the key of the row that holds an item: its canonical key,
// unless there is a row for exactly the spelling of the number in it. Migration 6
// leaves such a row where a table already had two spellings of one key.
func (s *DynamoStore) itemKey(table *TableInfo, item Item) (pk, sk string, err error) {
	if pk, sk, err = keyValues(table, item); err != nil {
		return "", "", err
	}
	spelledPK, spelledSK := pk, sk
	if av := item[table.PartitionKey.Name]; av.N != nil {
		spelledPK = *av.N
	}
	if table.SortKey != nil && item[table.SortKey.Name].N != nil {
		spelledSK = *item[table.SortKey.Name].N
	}
	if spelledPK == pk && spelledSK == sk {
		return pk, sk, nil
	}
	rows, err := s.queryItems(`SELECT data FROM ddb_items WHERE table_name = ? AND pk = ? AND sk = ?`,
		[]any{table.Name, spelledPK, spelledSK})
	if err == nil && len(rows) > 0 {
		return spelledPK, spelledSK, nil
	}
	return pk, sk, err
}

// CreateTable creates a new table. Returns ErrTableAlreadyExists if the table exists.
func (s *DynamoStore) CreateTable(info TableInfo) error {
	return s.createTable(info, "")
}

// createTable creates a table with the items that source selects as pk, sk and
// data, or creates nothing. An empty source selects none.
func (s *DynamoStore) createTable(info TableInfo, source string, args ...any) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, exists := s.tables[info.Name]; exists {
		return ErrTableAlreadyExists
	}

	if info.Status == "" {
		info.Status = "ACTIVE"
	}
	if info.CreatedAt.IsZero() {
		info.CreatedAt = time.Now().UTC()
	}
	if info.TableArn == "" {
		info.TableArn = fmt.Sprintf("arn:aws:dynamodb:us-east-1:123456789012:table/%s", info.Name)
	}

	data, err := json.Marshal(info)
	if err != nil {
		return fmt.Errorf("marshal table info: %w", err)
	}

	err = s.inTx(func(tx *sql.Tx) error {
		if _, err := tx.Exec(
			`INSERT OR REPLACE INTO ddb_tables (name, info) VALUES (?, ?)`, info.Name, string(data)); err != nil {
			return fmt.Errorf("persist table metadata: %w", err)
		}
		if source == "" {
			return nil
		}
		if _, err := tx.Exec(`INSERT INTO ddb_items (table_name, pk, sk, data) SELECT ?, pk, sk, data FROM `+source,
			append([]any{info.Name}, args...)...); err != nil {
			return fmt.Errorf("copy items: %w", err)
		}
		return backfill(tx, &info, allIndexes(&info))
	})
	if err != nil {
		return err
	}

	s.tables[info.Name] = &info
	return nil
}

// DeleteTable removes a table and all its items. Returns ErrTableNotFound if missing.
func (s *DynamoStore) DeleteTable(name string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	info, exists := s.tables[name]
	if !exists {
		return ErrTableNotFound
	}

	// Delete items, index rows, and metadata atomically so a mid-way failure
	// can't leave orphaned rows — and so a recreated same-name table doesn't
	// inherit the deleted table's TTL config or tags.
	tx, err := s.db.DB().Begin()
	if err != nil {
		return err
	}
	if _, err := tx.Exec(`DELETE FROM ddb_items WHERE table_name = ?`, name); err != nil {
		_ = tx.Rollback()
		return fmt.Errorf("delete table items: %w", err)
	}
	if _, err := tx.Exec(`DELETE FROM ddb_gsi WHERE table_name = ?`, name); err != nil {
		_ = tx.Rollback()
		return fmt.Errorf("delete table index rows: %w", err)
	}
	if _, err := tx.Exec(`DELETE FROM ddb_ttl WHERE table_name = ?`, name); err != nil {
		_ = tx.Rollback()
		return fmt.Errorf("delete table ttl config: %w", err)
	}
	if _, err := tx.Exec(`DELETE FROM ddb_tags WHERE resource_arn = ?`, info.TableArn); err != nil {
		_ = tx.Rollback()
		return fmt.Errorf("delete table tags: %w", err)
	}
	if _, err := tx.Exec(`DELETE FROM ddb_tables WHERE name = ?`, name); err != nil {
		_ = tx.Rollback()
		return fmt.Errorf("delete table metadata: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit delete table: %w", err)
	}

	delete(s.tables, name)
	return nil
}

// ListTables returns the names of all tables.
func (s *DynamoStore) ListTables() []string {
	s.mu.RLock()
	defer s.mu.RUnlock()

	names := make([]string, 0, len(s.tables))
	for name := range s.tables {
		names = append(names, name)
	}
	return names
}

// GetTable returns metadata for the named table. Returns ErrTableNotFound if missing.
func (s *DynamoStore) GetTable(name string) (*TableInfo, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	info, exists := s.tables[name]
	if !exists {
		return nil, ErrTableNotFound
	}
	cp := *info
	return &cp, nil
}

// UpdateTable applies updates to a table's metadata and persists them. It fills a
// global index that updates adds, and empties one that it removes.
func (s *DynamoStore) UpdateTable(name string, updates func(*TableInfo)) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	info, exists := s.tables[name]
	if !exists {
		return ErrTableNotFound
	}
	// Apply updates to a copy and persist before mutating the cache, so a failed
	// write doesn't leave the in-memory metadata ahead of what's on disk.
	updated := *info
	updates(&updated)
	data, err := json.Marshal(&updated)
	if err != nil {
		return fmt.Errorf("marshal table info: %w", err)
	}
	err = s.inTx(func(tx *sql.Tx) error {
		if _, err := tx.Exec(`UPDATE ddb_tables SET info = ? WHERE name = ?`, string(data), name); err != nil {
			return err
		}
		for _, idx := range info.GlobalSecondaryIndexes {
			if findIndex(&updated, idx.IndexName) == nil {
				if _, err := tx.Exec(`DELETE FROM ddb_gsi WHERE table_name = ? AND index_name = ?`, name, idx.IndexName); err != nil {
					return err
				}
			}
		}
		var added []IndexDef
		for _, idx := range updated.GlobalSecondaryIndexes {
			if findIndex(info, idx.IndexName) == nil {
				added = append(added, idx)
			}
		}
		return backfill(tx, &updated, added)
	})
	if err != nil {
		return err
	}
	*info = updated
	return nil
}

// PutItem stores (upserts) an item in the specified table. The item key is
// derived from the table's partition key (and optional sort key) values.
func (s *DynamoStore) PutItem(tableName string, item Item) error {
	// Hold the read lock across the DB write so a concurrent DeleteTable (which
	// takes the write lock) can't delete the table's rows mid-write and leave
	// this put's item/index rows orphaned.
	s.mu.RLock()
	defer s.mu.RUnlock()
	table, exists := s.tables[tableName]
	if !exists {
		return ErrTableNotFound
	}

	pk, sk, err := s.itemKey(table, item)
	if err != nil {
		return err
	}

	data, err := json.Marshal(item)
	if err != nil {
		return fmt.Errorf("marshal item: %w", err)
	}

	// Upsert the item and re-sync its secondary-index projection atomically.
	return s.inTx(func(tx *sql.Tx) error {
		if _, err := tx.Exec(
			`INSERT OR REPLACE INTO ddb_items (table_name, pk, sk, data) VALUES (?, ?, ?, ?)`,
			tableName, pk, sk, string(data)); err != nil {
			return err
		}
		return syncItemGSI(tx, table, pk, sk, item, string(data))
	})
}

// syncItemGSI rebuilds the ddb_gsi rows for a single item: it drops the item's
// existing projections (so an update that changes or removes an index key can't
// leave stale rows) and re-inserts one row per index for which the item carries
// every index key attribute. An item missing an index HASH or RANGE attribute is
// omitted from that index (a sparse index), matching DynamoDB; a present-but-non-
// scalar key value is a hard error, not a silent skip.
func syncItemGSI(tx *sql.Tx, table *TableInfo, itemPK, itemSK string, item Item, data string) error {
	if !hasSecondaryIndexes(table) {
		return nil
	}
	if _, err := tx.Exec(
		`DELETE FROM ddb_gsi WHERE table_name = ? AND item_pk = ? AND item_sk = ?`,
		table.Name, itemPK, itemSK); err != nil {
		return err
	}
	for _, idx := range allIndexes(table) {
		if err := indexItem(tx, table, idx, itemPK, itemSK, item, data); err != nil {
			return err
		}
	}
	return nil
}

// indexItem adds an item to an index, unless the item lacks an index key.
func indexItem(tx *sql.Tx, table *TableInfo, idx IndexDef, itemPK, itemSK string, item Item, data string) error {
	gsiPK, ok, err := indexKeyValue(item, idx, "HASH")
	if err != nil {
		return err
	}
	if !ok {
		return nil // sparse index: item lacks the index HASH attribute
	}
	gsiSK, ok, err := indexKeyValue(item, idx, "RANGE")
	if err != nil {
		return err
	}
	if indexKey(idx, "RANGE") != nil && !ok {
		return nil // composite index: item lacks the index RANGE attribute
	}
	_, err = tx.Exec(
		`INSERT OR REPLACE INTO ddb_gsi (table_name, index_name, gsi_pk, gsi_sk, item_pk, item_sk, data) VALUES (?, ?, ?, ?, ?, ?, ?)`,
		table.Name, idx.IndexName, gsiPK, gsiSK, itemPK, itemSK, data)
	return err
}

// backfill adds the stored items of a table to indexes that are new to it. Like
// DynamoDB, it leaves out an item whose key attribute has the wrong type.
func backfill(tx *sql.Tx, table *TableInfo, indexes []IndexDef) error {
	if len(indexes) == 0 {
		return nil
	}
	rows, err := tx.Query(`SELECT pk, sk, data FROM ddb_items WHERE table_name = ?`, table.Name)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	var stored [][3]string // read first: the transaction has one connection
	for rows.Next() {
		var r [3]string
		if err := rows.Scan(&r[0], &r[1], &r[2]); err != nil {
			return err
		}
		stored = append(stored, r)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for _, r := range stored {
		var item Item
		if err := json.Unmarshal([]byte(r[2]), &item); err != nil {
			return err
		}
		for _, idx := range indexes {
			wrongType := func(key KeyDef) bool {
				return item[key.Name] != nil && key.Type != "" && typeOf(item[key.Name]) != key.Type
			}
			if slices.ContainsFunc(idx.KeySchema, wrongType) {
				continue
			}
			if err := indexItem(tx, table, idx, r[0], r[1], item, r[2]); err != nil {
				return err
			}
		}
	}
	return nil
}

// GetItem retrieves an item by its key attributes. Returns ErrItemNotFound if missing.
func (s *DynamoStore) GetItem(tableName string, key Item) (*Item, error) {
	s.mu.RLock()
	table, exists := s.tables[tableName]
	s.mu.RUnlock()
	if !exists {
		return nil, ErrTableNotFound
	}

	pk, sk, err := s.itemKey(table, key)
	if err != nil {
		return nil, err
	}

	items, err := s.queryItems(
		`SELECT data FROM ddb_items WHERE table_name = ? AND pk = ? AND sk = ?`,
		[]any{tableName, pk, sk})
	if err != nil {
		return nil, err
	}
	if len(items) == 0 {
		return nil, ErrItemNotFound
	}
	return &items[0], nil
}

// DeleteItem removes an item by its key attributes. Returns ErrItemNotFound if missing.
func (s *DynamoStore) DeleteItem(tableName string, key Item) error {
	// Hold the read lock across the DB write for the same reason as PutItem: keep
	// a concurrent DeleteTable from racing this delete's transaction.
	s.mu.RLock()
	defer s.mu.RUnlock()
	table, exists := s.tables[tableName]
	if !exists {
		return ErrTableNotFound
	}

	pk, sk, err := s.itemKey(table, key)
	if err != nil {
		return err
	}

	return s.inTx(func(tx *sql.Tx) error {
		res, err := tx.Exec(
			`DELETE FROM ddb_items WHERE table_name = ? AND pk = ? AND sk = ?`, tableName, pk, sk)
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n == 0 {
			return ErrItemNotFound
		}
		if !hasSecondaryIndexes(table) {
			return nil
		}
		_, err = tx.Exec(
			`DELETE FROM ddb_gsi WHERE table_name = ? AND item_pk = ? AND item_sk = ?`,
			tableName, pk, sk)
		return err
	})
}

// sortBound is one comparison that a sort key must satisfy, such as >= "a". op
// goes into SQL as is, so it must never come from a request unchecked.
type sortBound struct{ op, value string }

// beginsWith bounds a sort key to a prefix. A byte range rather than LIKE:
// SQLite's LIKE is ASCII case-insensitive and cannot use the primary key.
func beginsWith(prefix string) []sortBound {
	bounds := []sortBound{{">=", prefix}}
	if upper := prefixUpperBound(prefix); upper != "" {
		bounds = append(bounds, sortBound{"<", upper})
	}
	return bounds
}

// ItemQuery selects items that share a partition key, in sort key order.
type ItemQuery struct {
	Table        string
	Index        string // empty for the table itself
	PartitionKey string
	SortKey      []sortBound
	StartAfter   Item // key attributes of the last item already read, if any
	Limit        int  // 0 for no limit
	Descending   bool
}

// Query returns the items q selects. An unknown index has no items.
func (s *DynamoStore) Query(q ItemQuery) ([]Item, error) {
	s.mu.RLock()
	table, exists := s.tables[q.Table]
	s.mu.RUnlock()
	if !exists {
		return nil, ErrTableNotFound
	}

	stmt := `SELECT data FROM ddb_items WHERE table_name = ? AND pk = ?`
	args := []any{q.Table, q.PartitionKey}
	column, key := "sk", table.SortKey
	if q.Index != "" {
		idx := findIndex(table, q.Index)
		if idx == nil {
			return nil, nil
		}
		stmt = `SELECT data FROM ddb_gsi WHERE table_name = ? AND index_name = ? AND gsi_pk = ?`
		args = []any{q.Table, q.Index, q.PartitionKey}
		column, key = "gsi_sk", indexKey(*idx, "RANGE")
	}

	sorted := column
	if key != nil {
		sorted = orderByColumn(column, key.Type)
	}
	for _, b := range q.SortKey {
		stmt += " AND " + sorted + " " + b.op + " ?"
		args = append(args, b.value)
	}

	// The order must be total, or a page could end between two rows that compare
	// equal and the next page would skip one.
	columns := []string{column}
	if sorted != column {
		columns = []string{sorted, column} // 1 and 1.0 are equal numbers
	}
	if q.Index != "" {
		columns = append(columns, "item_pk", "item_sk") // index keys are not unique
	}
	var after []any
	if q.StartAfter != nil {
		pk, sk, err := s.itemKey(table, q.StartAfter)
		if err != nil {
			return nil, fmt.Errorf("%w: %w", errBadStartKey, err)
		}
		last := sk
		if q.Index != "" {
			last = ""
			if key != nil {
				if last, err = attributeStringValue(q.StartAfter[key.Name]); err != nil {
					return nil, fmt.Errorf("%w: %q: %w", errBadStartKey, key.Name, err)
				}
			}
		}
		after = []any{last}
		if sorted != column {
			after = append(after, last)
		}
		if q.Index != "" {
			after = append(after, pk, sk)
		}
	}
	return s.queryPage(stmt, args, columns, after, q.Limit, q.Descending)
}

// Scan returns the items of a table in key order, after startAfter if it is
// set, up to limit items if it is not 0.
func (s *DynamoStore) Scan(tableName string, startAfter Item, limit int) ([]Item, error) {
	s.mu.RLock()
	table, exists := s.tables[tableName]
	s.mu.RUnlock()
	if !exists {
		return nil, ErrTableNotFound
	}
	var after []any
	if startAfter != nil {
		pk, sk, err := s.itemKey(table, startAfter)
		if err != nil {
			return nil, fmt.Errorf("%w: %w", errBadStartKey, err)
		}
		after = []any{pk, sk}
	}
	return s.queryPage(`SELECT data FROM ddb_items WHERE table_name = ?`, []any{tableName},
		[]string{"pk", "sk"}, after, limit, false)
}

// queryPage completes a SELECT that ends in its WHERE clause. columns order the
// rows, and after holds their values in the last row already read.
func (s *DynamoStore) queryPage(query string, args []any, columns []string, after []any, limit int, descending bool) ([]Item, error) {
	beyond, direction := ">", ""
	if descending {
		beyond, direction = "<", " DESC"
	}
	if after != nil {
		query += " AND (" + strings.Join(columns, ", ") + ") " + beyond +
			" (?" + strings.Repeat(", ?", len(after)-1) + ")"
		args = append(args, after...)
	}
	query += " ORDER BY " + strings.Join(columns, direction+", ") + direction
	if limit > 0 {
		query += " LIMIT ?"
		args = append(args, limit)
	}
	return s.queryItems(query, args)
}

// hasSecondaryIndexes reports whether the table has any secondary index.
func hasSecondaryIndexes(table *TableInfo) bool {
	return len(table.GlobalSecondaryIndexes) > 0 || len(table.LocalSecondaryIndexes) > 0
}

// allIndexes returns the table's global and local secondary indexes as a fresh
// slice. It never aliases the cached TableInfo's backing arrays, so callers can
// range over it concurrently without racing on a shared append.
func allIndexes(table *TableInfo) []IndexDef {
	out := make([]IndexDef, 0, len(table.GlobalSecondaryIndexes)+len(table.LocalSecondaryIndexes))
	out = append(out, table.GlobalSecondaryIndexes...)
	out = append(out, table.LocalSecondaryIndexes...)
	return out
}

// findIndex returns the table's index with the given name, or nil.
func findIndex(table *TableInfo, name string) *IndexDef {
	for _, idx := range allIndexes(table) {
		if idx.IndexName == name {
			return &idx
		}
	}
	return nil
}

// indexKey returns the index's key definition of the given kind ("HASH" or
// "RANGE"), or nil if the index has no such key.
func indexKey(idx IndexDef, kind string) *KeyDef {
	for i := range idx.KeySchema {
		if idx.KeySchema[i].KeyType == kind {
			return &idx.KeySchema[i]
		}
	}
	return nil
}

// indexKeyValue returns the item's string value for the index key of the given
// kind. ok is false when the index has no such key or the item lacks the
// attribute (a sparse index); a present-but-non-scalar value is an error.
func indexKeyValue(item Item, idx IndexDef, kind string) (value string, ok bool, err error) {
	key := indexKey(idx, kind)
	if key == nil {
		return "", false, nil
	}
	av, present := item[key.Name]
	if !present {
		return "", false, nil
	}
	v, err := attributeStringValue(av)
	if err != nil {
		return "", false, fmt.Errorf("index %q key %q: %w", idx.IndexName, key.Name, err)
	}
	return v, true, nil
}

// orderByColumn returns the ORDER BY expression for a sort/range key column of
// the given attribute type. Numeric ('N') keys must sort numerically, not by the
// lexicographic byte order of their TEXT storage (so 2, 10 sorts before 100).
// The NUMTEXT collation compares by true numeric value, exact across DynamoDB's
// full 38-digit precision (a float CAST is lossy past 2^53).
func orderByColumn(col, keyType string) string {
	if keyType == "N" {
		return col + " COLLATE NUMTEXT"
	}
	return col
}

// prefixUpperBound returns the least string strictly greater than every string
// beginning with prefix, for a half-open range scan (sk >= prefix AND sk <
// bound). It returns "" when prefix is empty or all 0xFF bytes, meaning no upper
// bound is needed.
func prefixUpperBound(prefix string) string {
	b := []byte(prefix)
	for i := len(b) - 1; i >= 0; i-- {
		if b[i] < 0xFF {
			b[i]++
			return string(b[:i+1])
		}
	}
	return ""
}

// queryItems runs a SELECT that returns a single "data" column of JSON items.
func (s *DynamoStore) queryItems(query string, args []any) ([]Item, error) {
	rows, err := s.query(query, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var items []Item
	for rows.Next() {
		var raw string
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		var item Item
		if err := json.Unmarshal([]byte(raw), &item); err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	return items, rows.Err()
}

// PutTTLConfig stores TTL config for a table.
func (s *DynamoStore) PutTTLConfig(tableName string, cfg TTLConfig) error {
	data, err := json.Marshal(cfg)
	if err != nil {
		return err
	}
	_, err = s.db.DB().Exec(
		`INSERT OR REPLACE INTO ddb_ttl (table_name, config) VALUES (?, ?)`, tableName, string(data))
	return err
}

// GetTTLConfig retrieves TTL config for a table. Returns an empty config if unset.
func (s *DynamoStore) GetTTLConfig(tableName string) (*TTLConfig, error) {
	var raw string
	err := s.db.DB().QueryRow(`SELECT config FROM ddb_ttl WHERE table_name = ?`, tableName).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return &TTLConfig{}, nil
	}
	if err != nil {
		return nil, err
	}
	var cfg TTLConfig
	if err := json.Unmarshal([]byte(raw), &cfg); err != nil {
		return nil, err
	}
	return &cfg, nil
}

// GetTags retrieves tags for a resource ARN.
func (s *DynamoStore) GetTags(resourceArn string) (map[string]string, error) {
	tags := make(map[string]string)
	var raw string
	err := s.db.DB().QueryRow(`SELECT tags FROM ddb_tags WHERE resource_arn = ?`, resourceArn).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return tags, nil
	}
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal([]byte(raw), &tags); err != nil {
		return nil, err
	}
	return tags, nil
}

// PutTags stores tags for a resource ARN (merges with existing).
func (s *DynamoStore) PutTags(resourceArn string, newTags map[string]string) error {
	s.tagsMu.Lock()
	defer s.tagsMu.Unlock()
	existing, err := s.GetTags(resourceArn)
	if err != nil {
		return err
	}
	for k, v := range newTags {
		existing[k] = v
	}
	return s.writeTags(resourceArn, existing)
}

// RemoveTags removes specified tag keys for a resource ARN.
func (s *DynamoStore) RemoveTags(resourceArn string, tagKeys []string) error {
	s.tagsMu.Lock()
	defer s.tagsMu.Unlock()
	existing, err := s.GetTags(resourceArn)
	if err != nil {
		return err
	}
	for _, k := range tagKeys {
		delete(existing, k)
	}
	return s.writeTags(resourceArn, existing)
}

func (s *DynamoStore) writeTags(resourceArn string, tags map[string]string) error {
	data, err := json.Marshal(tags)
	if err != nil {
		return err
	}
	_, err = s.db.DB().Exec(
		`INSERT OR REPLACE INTO ddb_tags (resource_arn, tags) VALUES (?, ?)`, resourceArn, string(data))
	return err
}
