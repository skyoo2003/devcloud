// SPDX-License-Identifier: Apache-2.0

package sqlite

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"

	sqlite "modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
)

// driverName is the driver modernc.org/sqlite registers on import. It is a pure
// Go translation of SQLite, chosen because DevCloud's released binaries are
// built with CGO_ENABLED=0: a cgo-only driver still compiles under that flag
// and then exits at startup, which is how every tagged binary through v0.2.0
// shipped unable to open its own database.
const driverName = "sqlite"

// NUMTEXT orders TEXT columns holding numeric strings by true numeric value
// (exact across DynamoDB's full 38-digit precision), which a float CAST cannot
// do past 2^53. Registration is process-wide here, so every connection carries
// it without a per-connection hook.
func init() {
	sqlite.MustRegisterCollationUtf8("NUMTEXT", compareNumericText)
}

func compareNumericText(a, b string) int {
	ra, oka := new(big.Rat).SetString(a)
	rb, okb := new(big.Rat).SetString(b)
	if oka && okb {
		return ra.Cmp(rb)
	}
	return strings.Compare(a, b) // non-numeric values fall back to byte order
}

type Migration struct {
	Version int
	SQL     string
}

// Scanner is implemented by *sql.Row and *sql.Rows; it scans one row into dest.
type Scanner interface {
	Scan(dest ...any) error
}

type Store struct {
	db   *sql.DB
	path string
}

var deferred atomic.Bool

// DeferOpen sets whether later Open calls leave a database that does not exist
// yet uncreated until the store is first used. An existing database is always
// opened at once, so damaged data and failed upgrades still fail Open. A
// deferred store reports a failure from its first query, and tries again on the
// next one.
func DeferOpen(on bool) { deferred.Store(on) }

// Open opens the database at dbPath and applies the migrations it lacks.
func Open(dbPath string, migrations []Migration) (*Store, error) {
	// An in-memory database lives only as long as its connection, so it cannot be
	// migrated on one and used on another.
	if !deferred.Load() || dbPath == ":memory:" {
		return openNow(dbPath, migrations)
	}
	if _, err := os.Stat(dbPath); !errors.Is(err, os.ErrNotExist) {
		return openNow(dbPath, migrations)
	}
	connector, err := sqlite.NewConnector(dsn(dbPath))
	if err != nil {
		return nil, fmt.Errorf("open sqlite: %w", err)
	}
	db := sql.OpenDB(&deferredConnector{Connector: connector, path: dbPath, migrations: migrations})
	db.SetMaxIdleConns(maxIdleConns)
	return &Store{db: db, path: dbPath}, nil
}

// deferredConnector creates and migrates the database before its first
// connection.
type deferredConnector struct {
	driver.Connector
	path       string
	migrations []Migration

	mu    sync.Mutex
	ready bool
}

func (c *deferredConnector) Connect(ctx context.Context) (driver.Conn, error) {
	if err := c.prepare(); err != nil {
		return nil, err
	}
	return c.Connector.Connect(ctx)
}

func (c *deferredConnector) prepare() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ready {
		return nil
	}
	s, err := openNow(c.path, c.migrations)
	if err == nil {
		err = s.Close()
	}
	if err != nil {
		slog.Error("failed to open database", "path", c.path, "error", err)
		return err
	}
	c.ready = true
	return nil
}

// dsn carries busy_timeout so every pooled connection gets it. It is
// per-connection state, unlike journal_mode, which the database file remembers:
// a single Exec would configure whichever connection happened to answer and
// leave the rest at SQLite's default of no waiting. mattn/go-sqlite3 applied 5s
// unconditionally; modernc.org/sqlite installs no busy handler unless asked, so
// without this a second concurrent writer fails instantly with SQLITE_BUSY
// instead of waiting its turn.
//
// synchronous is per-connection too. With WAL, NORMAL syncs at checkpoints
// rather than on every commit: a crash of DevCloud loses nothing, a power
// failure can undo the last commits, and neither corrupts the file.
//
// _txlock=immediate takes the write lock when a transaction begins. A deferred
// transaction that has read fails at its first write if another connection
// wrote meanwhile, and busy_timeout does not cover that error. The driver
// leaves read-only transactions deferred.
func dsn(dbPath string) string {
	return dbPath + "?_pragma=busy_timeout(5000)&_pragma=synchronous(NORMAL)&_txlock=immediate"
}

// maxIdleConns replaces the 2 that database/sql keeps by default, with which a
// third concurrent reader reopens the file, and refills its page cache, on
// every query.
const maxIdleConns = 16

func openNow(dbPath string, migrations []Migration) (*Store, error) {
	if err := os.MkdirAll(filepath.Dir(dbPath), 0o755); err != nil {
		return nil, fmt.Errorf("create data dir: %w", err)
	}

	db, err := sql.Open(driverName, dsn(dbPath))
	if err != nil {
		return nil, fmt.Errorf("open sqlite: %w", err)
	}

	db.SetMaxIdleConns(maxIdleConns)

	if _, err := db.Exec("PRAGMA journal_mode=WAL;"); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("enable WAL: %w", err)
	}

	s := &Store{db: db, path: dbPath}
	if err := s.migrate(migrations); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("migrate: %w", err)
	}

	return s, nil
}

// LockFile creates the file at path if needed and locks it until this process
// ends, however it ends. It fails at once when another process holds the lock.
// It uses a SQLite transaction because that works on every platform DevCloud
// ships for, without a dependency.
func LockFile(path string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return fmt.Errorf("create data dir: %w", err)
	}
	db, err := sql.Open(driverName, path+"?_pragma=journal_mode(OFF)&_txlock=exclusive")
	if err != nil {
		return fmt.Errorf("open lock file: %w", err)
	}
	// The open transaction is the lock, so nothing ends it.
	if _, err := db.Begin(); err != nil {
		_ = db.Close()
		var sqliteErr *sqlite.Error
		if errors.As(err, &sqliteErr) && sqliteErr.Code()&0xff == sqlite3.SQLITE_BUSY {
			return errors.New("another DevCloud process is using it")
		}
		return fmt.Errorf("lock %s: %w", path, err)
	}
	return nil
}

func (s *Store) DB() *sql.DB {
	return s.db
}

func (s *Store) Close() error {
	return s.db.Close()
}

func (s *Store) migrate(migrations []Migration) error {
	_, err := s.db.Exec(`CREATE TABLE IF NOT EXISTS schema_version (version INTEGER PRIMARY KEY)`)
	if err != nil {
		return fmt.Errorf("create schema_version: %w", err)
	}

	// Each version is looked up on its own. The highest one says nothing about
	// the others: shared.TagMigrations is version 1000 in every store that has it.
	for _, m := range migrations {
		var applied bool
		row := s.db.QueryRow(`SELECT EXISTS (SELECT 1 FROM schema_version WHERE version = ?)`, m.Version)
		if err := row.Scan(&applied); err != nil {
			return fmt.Errorf("read schema version: %w", err)
		}
		if applied {
			continue
		}
		if err := s.apply(m); err != nil {
			return fmt.Errorf("migration v%d: %w", m.Version, err)
		}
	}

	return nil
}

// apply runs a migration and records its version in one transaction. A crash
// between the two would make the next start run the migration again, and
// ALTER TABLE fails the second time.
func (s *Store) apply(m Migration) error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.Exec(m.SQL); err != nil {
		return err
	}
	if _, err := tx.Exec(`INSERT INTO schema_version (version) VALUES (?)`, m.Version); err != nil {
		return fmt.Errorf("record version: %w", err)
	}
	return tx.Commit()
}

func IsUniqueConstraintError(err error) bool {
	if err == nil {
		return false
	}
	return strings.Contains(err.Error(), "UNIQUE constraint failed")
}
