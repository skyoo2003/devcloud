// SPDX-License-Identifier: Apache-2.0

// internal/services/kinesis/store.go
package kinesis

import (
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/skyoo2003/devcloud/internal/shared"
	"github.com/skyoo2003/devcloud/internal/storage/sqlite"
)

var errStreamNotFound = errors.New("stream not found")
var errConsumerNotFound = errors.New("consumer not found")

var migrations = []sqlite.Migration{
	{Version: 1, SQL: `
		CREATE TABLE IF NOT EXISTS streams (
			name            TEXT PRIMARY KEY,
			arn             TEXT NOT NULL UNIQUE,
			status          TEXT NOT NULL DEFAULT 'ACTIVE',
			shard_count     INTEGER NOT NULL DEFAULT 1,
			retention_hours INTEGER NOT NULL DEFAULT 24,
			mode            TEXT NOT NULL DEFAULT 'PROVISIONED',
			encryption      TEXT NOT NULL DEFAULT 'NONE',
			created_at      INTEGER NOT NULL
		);
		CREATE TABLE IF NOT EXISTS stream_consumers (
			arn             TEXT PRIMARY KEY,
			name            TEXT NOT NULL,
			stream_arn      TEXT NOT NULL,
			status          TEXT NOT NULL DEFAULT 'ACTIVE',
			created_at      INTEGER NOT NULL,
			UNIQUE(name, stream_arn)
		);
	`},
	{Version: 2, SQL: `
		CREATE TABLE shards (
			stream_name        TEXT NOT NULL,
			shard_id           TEXT NOT NULL,
			parent_id          TEXT NOT NULL,
			adjacent_parent_id TEXT NOT NULL,
			hash_start         TEXT NOT NULL,
			hash_end           TEXT NOT NULL,
			start_sequence     INTEGER NOT NULL,
			end_sequence       INTEGER NOT NULL,
			PRIMARY KEY (stream_name, shard_id)
		);
	`},
}

// StreamMeta holds the metadata stored in SQLite.
type StreamMeta struct {
	Name           string
	ARN            string
	Status         string
	ShardCount     int
	RetentionHours int
	Mode           string
	Encryption     string
	CreatedAt      time.Time
}

// ConsumerMeta holds consumer metadata stored in SQLite.
type ConsumerMeta struct {
	ARN       string
	Name      string
	StreamARN string
	Status    string
	CreatedAt time.Time
}

// Store combines SQLite persistence of streams and shards with records in memory.
type Store struct {
	sqlStore *sqlite.Store
	tags     *shared.TagStore
	buffer   *StreamBuffer
}

func NewStore(dataDir string) (*Store, error) {
	allMigrations := append(migrations, shared.TagMigrations...)
	dbPath := filepath.Join(dataDir, "kinesis.db")
	_, statErr := os.Stat(dbPath)
	db, err := sqlite.Open(dbPath, allMigrations)
	if err != nil {
		return nil, err
	}
	s := &Store{
		sqlStore: db,
		tags:     shared.NewTagStore(db),
		buffer:   newStreamBuffer(),
	}
	// A query would create a database that nothing needs yet.
	if statErr == nil {
		if err := s.loadShards(); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("load shards: %w", err)
		}
	}
	return s, nil
}

func (s *Store) Close() error { return s.sqlStore.Close() }

func (s *Store) CreateStream(name, arn string, shardCount int, mode string) (*StreamMeta, error) {
	if shardCount <= 0 {
		shardCount = 1
	}
	if mode == "" {
		mode = "PROVISIONED"
	}
	s.buffer.mu.Lock()
	defer s.buffer.mu.Unlock()
	created := s.buffer.now()
	now := created.Unix()
	l := newShards(shardCount, 24, created)
	err := s.inTx(func(tx *sql.Tx) error {
		if _, err := tx.Exec(
			`INSERT INTO streams (name, arn, shard_count, mode, created_at) VALUES (?, ?, ?, ?, ?)`,
			name, arn, shardCount, mode, now,
		); err != nil {
			return err
		}
		return saveShards(tx, name, l)
	})
	if err != nil {
		return nil, err
	}
	s.buffer.streams[name] = l
	return &StreamMeta{
		Name: name, ARN: arn, Status: "ACTIVE", ShardCount: shardCount,
		RetentionHours: 24, Mode: mode, Encryption: "NONE",
		CreatedAt: time.Unix(now, 0),
	}, nil
}

func (s *Store) GetStream(name string) (*StreamMeta, error) {
	row := s.sqlStore.DB().QueryRow(
		`SELECT name, arn, status, shard_count, retention_hours, mode, encryption, created_at
		 FROM streams WHERE name = ?`, name)
	return scanStreamMeta(row)
}

func (s *Store) GetStreamByARN(arn string) (*StreamMeta, error) {
	row := s.sqlStore.DB().QueryRow(
		`SELECT name, arn, status, shard_count, retention_hours, mode, encryption, created_at
		 FROM streams WHERE arn = ?`, arn)
	return scanStreamMeta(row)
}

func (s *Store) ListStreams() ([]StreamMeta, error) {
	rows, err := s.sqlStore.DB().Query(
		`SELECT name, arn, status, shard_count, retention_hours, mode, encryption, created_at
		 FROM streams ORDER BY created_at`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var streams []StreamMeta
	for rows.Next() {
		st, err := scanStreamMeta(rows)
		if err != nil {
			return nil, err
		}
		streams = append(streams, *st)
	}
	return streams, rows.Err()
}

func (s *Store) DeleteStream(name string) error {
	st, err := s.GetStream(name)
	if err != nil {
		return err
	}
	b := s.buffer
	b.mu.Lock()
	defer b.mu.Unlock()
	err = s.inTx(func(tx *sql.Tx) error {
		if _, err := tx.Exec(`DELETE FROM stream_consumers WHERE stream_arn = ?`, st.ARN); err != nil {
			return err
		}
		if _, err := tx.Exec(`DELETE FROM shards WHERE stream_name = ?`, name); err != nil {
			return err
		}
		res, err := tx.Exec(`DELETE FROM streams WHERE name = ?`, name)
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n == 0 {
			return errStreamNotFound
		}
		return nil
	})
	if err != nil {
		return err
	}
	delete(b.streams, name)
	for id, it := range b.iterators {
		if it.StreamName == name {
			delete(b.iterators, id)
		}
	}
	return nil
}

func (s *Store) UpdateRetention(name string, hours int) error {
	res, err := s.sqlStore.DB().Exec(
		`UPDATE streams SET retention_hours = ? WHERE name = ?`, hours, name)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return errStreamNotFound
	}
	s.buffer.setRetention(name, hours)
	return nil
}

func (s *Store) UpdateEncryption(name, encryption string) error {
	res, err := s.sqlStore.DB().Exec(
		`UPDATE streams SET encryption = ? WHERE name = ?`, encryption, name)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return errStreamNotFound
	}
	return nil
}

func (s *Store) UpdateMode(name, mode string) error {
	res, err := s.sqlStore.DB().Exec(
		`UPDATE streams SET mode = ? WHERE name = ?`, mode, name)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return errStreamNotFound
	}
	return nil
}

// Consumer operations

func (s *Store) RegisterConsumer(name, streamARN string) (*ConsumerMeta, error) {
	now := time.Now().Unix()
	consumerARN := fmt.Sprintf("%s/consumer/%s:%d", streamARN, name, now)
	_, err := s.sqlStore.DB().Exec(
		`INSERT INTO stream_consumers (arn, name, stream_arn, created_at) VALUES (?, ?, ?, ?)`,
		consumerARN, name, streamARN, now,
	)
	if err != nil {
		return nil, err
	}
	return &ConsumerMeta{
		ARN: consumerARN, Name: name, StreamARN: streamARN,
		Status: "ACTIVE", CreatedAt: time.Unix(now, 0),
	}, nil
}

func (s *Store) DeregisterConsumer(consumerARN string) error {
	res, err := s.sqlStore.DB().Exec(`DELETE FROM stream_consumers WHERE arn = ?`, consumerARN)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return errConsumerNotFound
	}
	return nil
}

func (s *Store) DeregisterConsumerByName(name, streamARN string) error {
	res, err := s.sqlStore.DB().Exec(
		`DELETE FROM stream_consumers WHERE name = ? AND stream_arn = ?`, name, streamARN)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return errConsumerNotFound
	}
	return nil
}

func (s *Store) GetConsumer(consumerARN string) (*ConsumerMeta, error) {
	row := s.sqlStore.DB().QueryRow(
		`SELECT arn, name, stream_arn, status, created_at FROM stream_consumers WHERE arn = ?`,
		consumerARN)
	return scanConsumer(row)
}

func (s *Store) GetConsumerByName(name, streamARN string) (*ConsumerMeta, error) {
	row := s.sqlStore.DB().QueryRow(
		`SELECT arn, name, stream_arn, status, created_at
		 FROM stream_consumers WHERE name = ? AND stream_arn = ?`,
		name, streamARN)
	return scanConsumer(row)
}

func (s *Store) ListConsumers(streamARN string) ([]ConsumerMeta, error) {
	rows, err := s.sqlStore.DB().Query(
		`SELECT arn, name, stream_arn, status, created_at
		 FROM stream_consumers WHERE stream_arn = ? ORDER BY created_at`,
		streamARN)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var consumers []ConsumerMeta
	for rows.Next() {
		c, err := scanConsumer(rows)
		if err != nil {
			return nil, err
		}
		consumers = append(consumers, *c)
	}
	return consumers, rows.Err()
}

func scanStreamMeta(s sqlite.Scanner) (*StreamMeta, error) {
	var st StreamMeta
	var createdAt int64
	err := s.Scan(&st.Name, &st.ARN, &st.Status, &st.ShardCount, &st.RetentionHours,
		&st.Mode, &st.Encryption, &createdAt)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, errStreamNotFound
		}
		return nil, err
	}
	st.CreatedAt = time.Unix(createdAt, 0)
	return &st, nil
}

func scanConsumer(s sqlite.Scanner) (*ConsumerMeta, error) {
	var c ConsumerMeta
	var createdAt int64
	err := s.Scan(&c.ARN, &c.Name, &c.StreamARN, &c.Status, &createdAt)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, errConsumerNotFound
		}
		return nil, err
	}
	c.CreatedAt = time.Unix(createdAt, 0)
	return &c, nil
}
