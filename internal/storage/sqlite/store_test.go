// SPDX-License-Identifier: Apache-2.0

package sqlite

import (
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestOpen_CreatesDatabaseAndRunsMigrations(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "test.db")
	migrations := []Migration{
		{Version: 1, SQL: `CREATE TABLE items (id TEXT PRIMARY KEY, name TEXT NOT NULL)`},
	}

	store, err := Open(dbPath, migrations)
	require.NoError(t, err)
	defer func() { _ = store.Close() }()

	_, err = store.DB().Exec(`INSERT INTO items (id, name) VALUES ('1', 'test')`)
	assert.NoError(t, err)
}

func TestOpen_SkipsAlreadyAppliedMigrations(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "test.db")
	migrations := []Migration{
		{Version: 1, SQL: `CREATE TABLE items (id TEXT PRIMARY KEY, name TEXT NOT NULL)`},
	}

	store, err := Open(dbPath, migrations)
	require.NoError(t, err)
	_ = store.Close()

	store2, err := Open(dbPath, migrations)
	require.NoError(t, err)
	defer func() { _ = store2.Close() }()
}

func TestOpen_AppliesNewMigrations(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "test.db")

	store, err := Open(dbPath, []Migration{
		{Version: 1, SQL: `CREATE TABLE items (id TEXT PRIMARY KEY, name TEXT NOT NULL)`},
	})
	require.NoError(t, err)
	_ = store.Close()

	store2, err := Open(dbPath, []Migration{
		{Version: 1, SQL: `CREATE TABLE items (id TEXT PRIMARY KEY, name TEXT NOT NULL)`},
		{Version: 2, SQL: `ALTER TABLE items ADD COLUMN description TEXT NOT NULL DEFAULT ''`},
	})
	require.NoError(t, err)
	defer func() { _ = store2.Close() }()

	_, err = store2.DB().Exec(`INSERT INTO items (id, name, description) VALUES ('1', 'test', 'desc')`)
	assert.NoError(t, err)
}

// TestCompareNumericText guards the NUMTEXT comparator on the cases a float CAST
// gets wrong: consecutive integers past 2^53 (which collapse to one double) and
// near-equal high-precision decimals. It also covers numeric-vs-text ordering,
// signs, and the non-numeric byte-order fallback.
func TestOpen_AppliesAMigrationBelowTheHighestVersion(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.db")
	first := Migration{Version: 1, SQL: `CREATE TABLE t (a TEXT)`}
	tags := Migration{Version: 1000, SQL: `CREATE TABLE tags (k TEXT)`}
	old, err := Open(path, []Migration{first, tags})
	require.NoError(t, err)
	require.NoError(t, old.Close())

	added := Migration{Version: 2, SQL: `ALTER TABLE t ADD COLUMN b TEXT`}
	store, err := Open(path, []Migration{first, added, tags})
	require.NoError(t, err)
	defer func() { _ = store.Close() }()
	_, err = store.DB().Exec(`INSERT INTO t (a, b) VALUES ('1', '2')`)
	require.NoError(t, err)
}

func TestCompareNumericText(t *testing.T) {
	cases := []struct {
		a, b string
		want int
	}{
		{"9007199254740992", "9007199254740993", -1}, // 2^53 vs 2^53+1 (float: tie)
		{"9007199254740994", "9007199254740993", 1},  // 2^53+2 vs 2^53+1 (float: tie)
		{"1.0000000000000001", "1.0000000000000002", -1},
		{"2", "10", -1}, // numeric, not lexicographic
		{"10", "2", 1},
		{"-5", "3", -1},
		{"100", "100", 0},
		{"abc", "abd", -1}, // non-numeric → byte order
		{"5", "x", -1},     // one side non-numeric → byte order
	}
	for _, c := range cases {
		assert.Equalf(t, c.want, compareNumericText(c.a, c.b), "compareNumericText(%q, %q)", c.a, c.b)
	}
}

// TestNumtextCollationOrdering proves the collation is registered on the
// connection and changes ORDER BY: plain TEXT order sorts "10","100","2" but
// COLLATE NUMTEXT sorts them numerically.
func TestNumtextCollationOrdering(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "test.db")
	store, err := Open(dbPath, []Migration{
		{Version: 1, SQL: `CREATE TABLE nums (v TEXT NOT NULL)`},
	})
	require.NoError(t, err)
	defer func() { _ = store.Close() }()

	for _, v := range []string{"100", "2", "10"} {
		_, err := store.DB().Exec(`INSERT INTO nums (v) VALUES (?)`, v)
		require.NoError(t, err)
	}

	read := func(orderBy string) []string {
		rows, err := store.DB().Query(`SELECT v FROM nums ORDER BY ` + orderBy)
		require.NoError(t, err)
		defer func() { _ = rows.Close() }()
		var out []string
		for rows.Next() {
			var v string
			require.NoError(t, rows.Scan(&v))
			out = append(out, v)
		}
		return out
	}

	assert.Equal(t, []string{"10", "100", "2"}, read("v"))                 // byte order
	assert.Equal(t, []string{"2", "10", "100"}, read("v COLLATE NUMTEXT")) // numeric order
}

// TestOpen_SecondWriterWaitsForTheLock pins the busy timeout Open puts in the
// DSN. The gateway serves requests concurrently and Open sets no connection
// limit, so two handlers writing the same service database hold two different
// SQLite connections and contend for one write lock. Without a busy handler the
// loser fails in under a millisecond and the SDK caller sees a spurious
// "database is locked".
func TestOpen_SecondWriterWaitsForTheLock(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "test.db")
	store, err := Open(dbPath, []Migration{
		{Version: 1, SQL: `CREATE TABLE items (id TEXT PRIMARY KEY)`},
	})
	require.NoError(t, err)
	defer func() { _ = store.Close() }()

	// One connection takes the write lock and holds it well inside the timeout.
	tx, err := store.DB().Begin()
	require.NoError(t, err)
	_, err = tx.Exec(`INSERT INTO items (id) VALUES ('held')`)
	require.NoError(t, err)

	// start is read before the goroutine launches. Taken after, the sleep could
	// already be underway and the rollback land less than hold after start,
	// failing the assertion on scheduling alone.
	const hold = 200 * time.Millisecond
	start := time.Now()
	go func() {
		time.Sleep(hold)
		_ = tx.Rollback()
	}()

	_, err = store.DB().Exec(`INSERT INTO items (id) VALUES ('waited')`)
	elapsed := time.Since(start)

	require.NoError(t, err, "second writer got SQLITE_BUSY instead of waiting for the lock")
	assert.GreaterOrEqual(t, elapsed, hold, "second writer returned before the lock was released")
}

func TestDeferOpen_CreatesTheDatabaseOnFirstUse(t *testing.T) {
	DeferOpen(true)
	defer DeferOpen(false)
	dir := filepath.Join(t.TempDir(), "svc")
	store, err := Open(filepath.Join(dir, "test.db"), []Migration{
		{Version: 1, SQL: `CREATE TABLE items (id INTEGER PRIMARY KEY)`},
	})
	require.NoError(t, err)
	defer func() { _ = store.Close() }()
	assert.NoDirExists(t, dir)

	// Racing first requests must all find the migrated schema.
	var wg sync.WaitGroup
	errs := make([]error, 8)
	for i := range errs {
		wg.Go(func() { _, errs[i] = store.DB().Exec(`INSERT INTO items (id) VALUES (?)`, i) })
	}
	wg.Wait()
	require.NoError(t, errors.Join(errs...))
	var n int
	require.NoError(t, store.DB().QueryRow(`SELECT COUNT(*) FROM items`).Scan(&n))
	assert.Equal(t, len(errs), n)
}

func TestDeferOpen_FirstQueryReportsAFailedOpenAndRetries(t *testing.T) {
	DeferOpen(true)
	defer DeferOpen(false)
	dir := filepath.Join(t.TempDir(), "svc")
	store, err := Open(filepath.Join(dir, "test.db"), nil)
	require.NoError(t, err)
	defer func() { _ = store.Close() }()
	require.NoError(t, os.WriteFile(dir, nil, 0o600)) // a file where the directory belongs

	require.Error(t, store.DB().Ping())
	require.NoError(t, os.Remove(dir))
	assert.NoError(t, store.DB().Ping())
}

func TestDeferOpen_ExistingDatabaseStillFailsOpen(t *testing.T) {
	DeferOpen(true)
	defer DeferOpen(false)
	dbPath := filepath.Join(t.TempDir(), "test.db")
	require.NoError(t, os.WriteFile(dbPath, []byte("this file is not a SQLite database"), 0o600))
	_, err := Open(dbPath, nil)
	assert.Error(t, err)
}

func TestDeferOpen_InMemoryDatabaseKeepsItsSchema(t *testing.T) {
	DeferOpen(true)
	defer DeferOpen(false)
	store, err := Open(":memory:", []Migration{{Version: 1, SQL: `CREATE TABLE items (id INTEGER)`}})
	require.NoError(t, err)
	defer func() { _ = store.Close() }()
	_, err = store.DB().Exec(`INSERT INTO items (id) VALUES (1)`)
	assert.NoError(t, err)
}

// A transaction that reads and then writes must wait its turn. When it takes
// the write lock only at its first write, SQLite rejects it at once if another
// connection wrote after its read, and busy_timeout does not apply.
func TestOpen_ReadThenWriteTransactionsWaitTheirTurn(t *testing.T) {
	store, err := Open(filepath.Join(t.TempDir(), "test.db"), []Migration{
		{Version: 1, SQL: `CREATE TABLE counter (n INTEGER NOT NULL); INSERT INTO counter VALUES (0)`},
	})
	require.NoError(t, err)
	defer func() { _ = store.Close() }()

	increment := func() error {
		tx, err := store.DB().Begin()
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback() }()
		var n int
		if err := tx.QueryRow(`SELECT n FROM counter`).Scan(&n); err != nil {
			return err
		}
		if _, err := tx.Exec(`UPDATE counter SET n = ?`, n+1); err != nil {
			return err
		}
		return tx.Commit()
	}

	const workers, rounds = 8, 25
	errs := make(chan error, workers*rounds)
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for range rounds {
				errs <- increment()
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		assert.NoError(t, err)
	}
	var n int
	require.NoError(t, store.DB().QueryRow(`SELECT n FROM counter`).Scan(&n))
	assert.Equal(t, workers*rounds, n)
}

// A migration that stops halfway must leave nothing behind, or the next start
// runs its ALTER TABLE a second time and fails.
func TestOpen_FailedMigrationLeavesNoTrace(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "test.db")
	v1 := Migration{Version: 1, SQL: `CREATE TABLE items (id TEXT PRIMARY KEY)`}
	const addColumn = `ALTER TABLE items ADD COLUMN name TEXT NOT NULL DEFAULT ''`

	_, err := Open(dbPath, []Migration{v1, {Version: 2, SQL: addColumn + `; INSERT INTO missing VALUES (1)`}})
	require.Error(t, err)

	store, err := Open(dbPath, []Migration{v1, {Version: 2, SQL: addColumn}})
	require.NoError(t, err)
	defer func() { _ = store.Close() }()
	_, err = store.DB().Exec(`INSERT INTO items (id, name) VALUES ('1', 'test')`)
	assert.NoError(t, err)
}
