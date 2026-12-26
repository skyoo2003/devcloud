// SPDX-License-Identifier: Apache-2.0

// internal/services/eventbridge/store.go
package eventbridge

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/skyoo2003/devcloud/internal/shared"
	"github.com/skyoo2003/devcloud/internal/storage/sqlite"

	"github.com/skyoo2003/devcloud/internal/plugin"
)

var (
	ErrBusNotFound     = errors.New("event bus not found")
	ErrRuleNotFound    = errors.New("rule not found")
	ErrArchiveNotFound = errors.New("archive not found")
	ErrReplayNotFound  = errors.New("replay not found")
)

var migrations = []sqlite.Migration{
	{Version: 1, SQL: `
		CREATE TABLE IF NOT EXISTS event_buses (
			name       TEXT NOT NULL,
			arn        TEXT NOT NULL,
			account_id TEXT NOT NULL,
			PRIMARY KEY (name, account_id)
		);
		CREATE TABLE IF NOT EXISTS rules (
			name                TEXT NOT NULL,
			bus_name            TEXT NOT NULL,
			account_id          TEXT NOT NULL,
			event_pattern       TEXT NOT NULL DEFAULT '',
			state               TEXT NOT NULL DEFAULT 'ENABLED',
			schedule_expression TEXT NOT NULL DEFAULT '',
			PRIMARY KEY (name, bus_name, account_id)
		);
		CREATE TABLE IF NOT EXISTS targets (
			rule_name  TEXT NOT NULL,
			bus_name   TEXT NOT NULL,
			target_id  TEXT NOT NULL,
			arn        TEXT NOT NULL,
			account_id TEXT NOT NULL,
			input_path TEXT NOT NULL DEFAULT '',
			PRIMARY KEY (rule_name, bus_name, target_id, account_id)
		);
	`},
	{Version: 2, SQL: `
		CREATE TABLE IF NOT EXISTS archives (
			archive_name     TEXT NOT NULL,
			event_source_arn TEXT NOT NULL,
			description      TEXT NOT NULL DEFAULT '',
			event_pattern    TEXT NOT NULL DEFAULT '',
			retention_days   INTEGER NOT NULL DEFAULT 0,
			state            TEXT NOT NULL DEFAULT 'ENABLED',
			account_id       TEXT NOT NULL,
			created_at       DATETIME NOT NULL,
			PRIMARY KEY (archive_name, account_id)
		);
		CREATE TABLE IF NOT EXISTS replays (
			replay_name      TEXT NOT NULL,
			archive_name     TEXT NOT NULL,
			event_source_arn TEXT NOT NULL,
			destination      TEXT NOT NULL,
			event_start_time DATETIME,
			event_end_time   DATETIME,
			state            TEXT NOT NULL DEFAULT 'COMPLETED',
			account_id       TEXT NOT NULL,
			created_at       DATETIME NOT NULL,
			PRIMARY KEY (replay_name, account_id)
		);
	`},
	{Version: 1001, SQL: `
		CREATE TABLE IF NOT EXISTS partner_sources (name TEXT NOT NULL, account_id TEXT NOT NULL, document_json BLOB NOT NULL, PRIMARY KEY(name, account_id));
		CREATE TABLE IF NOT EXISTS connections (name TEXT NOT NULL, account_id TEXT NOT NULL, document_json BLOB NOT NULL, PRIMARY KEY(name, account_id));
		CREATE TABLE IF NOT EXISTS bus_policies (bus_name TEXT NOT NULL, account_id TEXT NOT NULL, policy_json BLOB NOT NULL, PRIMARY KEY(bus_name, account_id));
		CREATE TABLE IF NOT EXISTS legacy_imports (resource TEXT NOT NULL, resource_id TEXT NOT NULL, document_json BLOB NOT NULL, status TEXT NOT NULL, PRIMARY KEY(resource, resource_id));
	`},
	{Version: 1002, SQL: `
		ALTER TABLE targets ADD COLUMN input TEXT NOT NULL DEFAULT '';
		ALTER TABLE targets ADD COLUMN input_transformer TEXT NOT NULL DEFAULT 'null';
		ALTER TABLE targets ADD COLUMN message_group_id TEXT NOT NULL DEFAULT '';
		-- v1.6.0 kept the ARN when EventBusName was one; rules are now looked up by bus name.
		UPDATE OR IGNORE rules SET bus_name = substr(bus_name, instr(bus_name, ':event-bus/') + 11) WHERE bus_name LIKE 'arn:%:event-bus/%';
		UPDATE OR IGNORE targets SET bus_name = substr(bus_name, instr(bus_name, ':event-bus/') + 11) WHERE bus_name LIKE 'arn:%:event-bus/%';
	`},
	{Version: 1003, SQL: `
		-- Up to v1.8.0 a bus ARN of another region was taken for a name, and PutRule accepted a bus that did not exist.
		UPDATE OR IGNORE rules SET bus_name = substr(bus_name, instr(bus_name, ':event-bus/') + 11) WHERE bus_name LIKE 'arn:%:events:%:' || account_id || ':event-bus/%';
		UPDATE OR IGNORE targets SET bus_name = substr(bus_name, instr(bus_name, ':event-bus/') + 11) WHERE bus_name LIKE 'arn:%:events:%:' || account_id || ':event-bus/%';
		INSERT OR IGNORE INTO event_buses (name, arn, account_id)
			SELECT DISTINCT bus_name, 'arn:aws:events:us-east-1:' || account_id || ':event-bus/' || bus_name, account_id FROM rules WHERE bus_name NOT LIKE 'arn:%';
	`},
}

type EventBus struct {
	Name      string
	ARN       string
	AccountID string
}

type Rule struct {
	Name               string
	BusName            string
	AccountID          string
	EventPattern       string // the JSON text, or "null" without a pattern
	State              string
	ScheduleExpression string
}

type Target struct {
	RuleName         string
	BusName          string
	TargetID         string
	ARN              string
	AccountID        string
	Input            string
	InputPath        string
	InputTransformer *inputTransformer
	MessageGroupID   string
}

type EBStore struct {
	stateMu sync.Mutex
	store   *sqlite.Store
	tags    *shared.TagStore
}

func NewEBStore(dataDir string) (*EBStore, error) {
	dbPath := filepath.Join(dataDir, "eventbridge.db")
	allMigrations := append(append([]sqlite.Migration{}, migrations...), shared.TagMigrations...)
	sort.Slice(allMigrations, func(i, j int) bool { return allMigrations[i].Version < allMigrations[j].Version })
	s, err := sqlite.Open(dbPath, allMigrations)
	if err != nil {
		return nil, err
	}
	eb := &EBStore{store: s, tags: shared.NewTagStore(s)}
	// Seed the default event bus.
	_ = eb.CreateEventBus("default", plugin.DefaultAccountID)
	return eb, nil
}

func (s *EBStore) Close() error { return s.store.Close() }

// withStateTx serializes lifecycle mutations, including read/change/write callbacks.
// Callbacks use this transaction directly rather than nesting store operations.
func (s *EBStore) withStateTx(change func(*sql.Tx) error) error {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	tx, err := s.store.DB().BeginTx(context.Background(), nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if err := change(tx); err != nil {
		return err
	}
	return tx.Commit()
}

type stateReader interface {
	QueryRow(query string, args ...any) *sql.Row
	Query(query string, args ...any) (*sql.Rows, error)
}

// table is a package-owned constant, never request input.
func readDocument[T any](db stateReader, table, name, accountID string, missing error) (*T, error) {
	var raw []byte
	err := db.QueryRow("SELECT document_json FROM "+table+" WHERE name=? AND account_id=?", name, accountID).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, missing
	}
	if err != nil {
		return nil, err
	}
	var result T
	if err := json.Unmarshal(raw, &result); err != nil {
		return nil, err
	}
	return &result, nil
}

func listDocuments[T any](db stateReader, table, accountID string) ([]T, error) {
	rows, err := db.Query("SELECT document_json FROM "+table+" WHERE account_id=? ORDER BY name", accountID)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	result := []T{}
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		var item T
		if err := json.Unmarshal(raw, &item); err != nil {
			return nil, err
		}
		result = append(result, item)
	}
	return result, rows.Err()
}

func createDocument(tx *sql.Tx, table, name, accountID string, value any) error {
	var exists int
	err := tx.QueryRow("SELECT 1 FROM "+table+" WHERE name=? AND account_id=?", name, accountID).Scan(&exists)
	if err == nil {
		return ErrAlreadyExists
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	raw, err := json.Marshal(value)
	if err != nil {
		return err
	}
	_, err = tx.Exec("INSERT INTO "+table+" (name,account_id,document_json) VALUES (?,?,?)", name, accountID, raw)
	return err
}

func updateDocument(tx *sql.Tx, table, name, accountID string, value any) error {
	raw, err := json.Marshal(value)
	if err != nil {
		return err
	}
	_, err = tx.Exec("UPDATE "+table+" SET document_json=? WHERE name=? AND account_id=?", raw, name, accountID)
	return err
}

// busARN and ruleARN are the single source of the ARNs this service hands out.
// Tags are keyed by ARN, so a delete has to rebuild the same string the create
// did or the tags outlive the resource.
func busARN(name, accountID string) string {
	return "arn:aws:events:us-east-1:" + accountID + ":event-bus/" + name
}

// A rule name is unique per bus, not per account, so the bus has to be in the
// ARN or two same-named rules on different buses share one — and with it, one
// tag set. AWS qualifies custom-bus rules the same way and leaves the default
// bus bare.
func ruleARN(name, busName, accountID string) string {
	if busName == "" || busName == "default" {
		return "arn:aws:events:us-east-1:" + accountID + ":rule/" + name
	}
	return "arn:aws:events:us-east-1:" + accountID + ":rule/" + busName + "/" + name
}

// insertNew runs an INSERT that ends in ON CONFLICT DO NOTHING.
func (s *EBStore) insertNew(query string, args ...any) error {
	res, err := s.store.DB().Exec(query, args...)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrAlreadyExists
	}
	return nil
}

func (s *EBStore) CreateEventBus(name, accountID string) error {
	arn := busARN(name, accountID)
	return s.insertNew(
		`INSERT INTO event_buses (name, arn, account_id) VALUES (?, ?, ?) ON CONFLICT DO NOTHING`,
		name, arn, accountID,
	)
}

func (s *EBStore) DeleteEventBus(name, accountID string) error {
	return s.withStateTx(func(tx *sql.Tx) error {
		var arn string
		err := tx.QueryRow("SELECT arn FROM event_buses WHERE name=? AND account_id=?", name, accountID).Scan(&arn)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrBusNotFound
		}
		if err != nil {
			return err
		}
		sources, err := listDocuments[PartnerSource](tx, "partner_sources", accountID)
		if err != nil {
			return err
		}
		for _, source := range sources {
			if source.BusName != name {
				continue
			}
			source.BusName = ""
			source.State = "PENDING"
			if err := updateDocument(tx, "partner_sources", source.Name, accountID, source); err != nil {
				return err
			}
		}
		for _, query := range []string{"DELETE FROM bus_policies WHERE bus_name=? AND account_id=?", "DELETE FROM event_buses WHERE name=? AND account_id=?"} {
			if _, err := tx.Exec(query, name, accountID); err != nil {
				return err
			}
		}
		_, err = tx.Exec("DELETE FROM resource_tags WHERE resource_arn=?", arn)
		return err
	})
}

func (s *EBStore) GetEventBus(name, accountID string) (*EventBus, error) {
	var b EventBus
	err := s.store.DB().QueryRow(
		`SELECT name, arn, account_id FROM event_buses WHERE name = ? AND account_id = ?`,
		name, accountID,
	).Scan(&b.Name, &b.ARN, &b.AccountID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, ErrBusNotFound
		}
		return nil, err
	}
	return &b, nil
}

func (s *EBStore) GetRule(name, busName, accountID string) (*Rule, error) {
	var r Rule
	err := s.store.DB().QueryRow(
		`SELECT name, bus_name, account_id, event_pattern, state, schedule_expression FROM rules WHERE name = ? AND bus_name = ? AND account_id = ?`,
		name, busName, accountID,
	).Scan(&r.Name, &r.BusName, &r.AccountID, &r.EventPattern, &r.State, &r.ScheduleExpression)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, ErrRuleNotFound
		}
		return nil, err
	}
	return &r, nil
}

func (s *EBStore) ListEventBuses(accountID string) ([]EventBus, error) {
	rows, err := s.store.DB().Query(`SELECT name, arn, account_id FROM event_buses WHERE account_id = ? ORDER BY name`, accountID)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var buses []EventBus
	for rows.Next() {
		var b EventBus
		if err := rows.Scan(&b.Name, &b.ARN, &b.AccountID); err != nil {
			return nil, err
		}
		buses = append(buses, b)
	}
	return buses, rows.Err()
}

func (s *EBStore) PutRule(name, busName, accountID, eventPattern, state, scheduleExpression string) error {
	_, err := s.store.DB().Exec(
		`INSERT INTO rules (name, bus_name, account_id, event_pattern, state, schedule_expression)
		 VALUES (?, ?, ?, ?, ?, ?)
		 ON CONFLICT(name, bus_name, account_id) DO UPDATE SET
			event_pattern = excluded.event_pattern,
			state = excluded.state,
			schedule_expression = excluded.schedule_expression`,
		name, busName, accountID, eventPattern, state, scheduleExpression,
	)
	return err
}

// DeleteRule also deletes the targets of the rule, which nothing could reach afterwards.
func (s *EBStore) DeleteRule(name, busName, accountID string) error {
	err := s.withStateTx(func(tx *sql.Tx) error {
		res, err := tx.Exec(
			`DELETE FROM rules WHERE name = ? AND bus_name = ? AND account_id = ?`,
			name, busName, accountID,
		)
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n == 0 {
			return ErrRuleNotFound
		}
		_, err = tx.Exec(
			`DELETE FROM targets WHERE rule_name = ? AND bus_name = ? AND account_id = ?`,
			name, busName, accountID,
		)
		return err
	})
	if err != nil {
		return err
	}
	return s.tags.DeleteAllTags(ruleARN(name, busName, accountID))
}

func (s *EBStore) ListRules(busName, accountID string) ([]Rule, error) {
	rows, err := s.store.DB().Query(
		`SELECT name, bus_name, account_id, event_pattern, state, schedule_expression FROM rules WHERE bus_name = ? AND account_id = ?`,
		busName, accountID,
	)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	return scanRules(rows)
}

func (s *EBStore) EnableRule(name, busName, accountID string) error {
	_, err := s.store.DB().Exec(
		`UPDATE rules SET state = 'ENABLED' WHERE name = ? AND bus_name = ? AND account_id = ?`,
		name, busName, accountID,
	)
	return err
}

func (s *EBStore) DisableRule(name, busName, accountID string) error {
	_, err := s.store.DB().Exec(
		`UPDATE rules SET state = 'DISABLED' WHERE name = ? AND bus_name = ? AND account_id = ?`,
		name, busName, accountID,
	)
	return err
}

func scanRules(rows *sql.Rows) ([]Rule, error) {
	var rules []Rule
	for rows.Next() {
		var r Rule
		if err := rows.Scan(&r.Name, &r.BusName, &r.AccountID, &r.EventPattern, &r.State, &r.ScheduleExpression); err != nil {
			return nil, err
		}
		rules = append(rules, r)
	}
	return rules, rows.Err()
}

func (s *EBStore) PutTargets(ruleName, busName, accountID string, targets []Target) error {
	for _, t := range targets {
		transformer, err := json.Marshal(t.InputTransformer)
		if err != nil {
			return err
		}
		_, err = s.store.DB().Exec(
			`INSERT INTO targets (rule_name, bus_name, target_id, arn, account_id, input_path, input, input_transformer, message_group_id) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
			 ON CONFLICT(rule_name, bus_name, target_id, account_id) DO UPDATE SET arn = excluded.arn, input_path = excluded.input_path, input = excluded.input, input_transformer = excluded.input_transformer, message_group_id = excluded.message_group_id`,
			ruleName, busName, t.TargetID, t.ARN, accountID, t.InputPath, t.Input, string(transformer), t.MessageGroupID,
		)
		if err != nil {
			return err
		}
	}
	return nil
}

func (s *EBStore) RemoveTargets(ruleName, busName, accountID string, targetIDs []string) error {
	for _, id := range targetIDs {
		_, _ = s.store.DB().Exec(
			`DELETE FROM targets WHERE rule_name = ? AND bus_name = ? AND target_id = ? AND account_id = ?`,
			ruleName, busName, id, accountID,
		)
	}
	return nil
}

func (s *EBStore) ListTargetsByRule(ruleName, busName, accountID string) ([]Target, error) {
	rows, err := s.store.DB().Query(
		`SELECT rule_name, bus_name, target_id, arn, account_id, input_path, input, input_transformer, message_group_id FROM targets WHERE rule_name = ? AND bus_name = ? AND account_id = ?`,
		ruleName, busName, accountID,
	)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var targets []Target
	for rows.Next() {
		var t Target
		var transformer []byte
		if err := rows.Scan(&t.RuleName, &t.BusName, &t.TargetID, &t.ARN, &t.AccountID, &t.InputPath, &t.Input, &transformer, &t.MessageGroupID); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(transformer, &t.InputTransformer); err != nil {
			return nil, err
		}
		targets = append(targets, t)
	}
	return targets, rows.Err()
}

// MatchingRules returns the enabled rules that an event, given as JSON, triggers.
func (s *EBStore) MatchingRules(busName, accountID, event string) ([]Rule, error) {
	rules, err := s.ListRules(busName, accountID)
	if err != nil {
		return nil, err
	}
	var matched []Rule
	for _, r := range rules {
		if r.State == "DISABLED" {
			continue
		}
		switch r.EventPattern {
		case "", "null", "{}":
			// v1.6.0 stored rules that AWS refuses, with neither a pattern nor a
			// schedule. They keep receiving every event; a schedule-only rule receives none.
			if r.ScheduleExpression == "" {
				matched = append(matched, r)
			}
			continue
		}
		ok, err := matchesEventPattern(r.EventPattern, event)
		if err != nil {
			slog.Warn("EventBridge rule skipped", "rule", r.Name, "error", err)
		}
		if ok {
			matched = append(matched, r)
		}
	}
	return matched, nil
}

// ──────────────────────────────────────────────
// Archive
// ──────────────────────────────────────────────

type Archive struct {
	ArchiveName    string
	EventSourceARN string
	Description    string
	EventPattern   string
	RetentionDays  int
	State          string
	AccountID      string
	CreatedAt      time.Time
}

func (s *EBStore) CreateArchive(a Archive) error {
	return s.insertNew(
		`INSERT INTO archives (archive_name, event_source_arn, description, event_pattern, retention_days, state, account_id, created_at)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT DO NOTHING`,
		a.ArchiveName, a.EventSourceARN, a.Description, a.EventPattern, a.RetentionDays, a.State, a.AccountID, a.CreatedAt,
	)
}

func (s *EBStore) GetArchive(archiveName, accountID string) (*Archive, error) {
	var a Archive
	err := s.store.DB().QueryRow(
		`SELECT archive_name, event_source_arn, description, event_pattern, retention_days, state, account_id, created_at
		 FROM archives WHERE archive_name = ? AND account_id = ?`,
		archiveName, accountID,
	).Scan(&a.ArchiveName, &a.EventSourceARN, &a.Description, &a.EventPattern, &a.RetentionDays, &a.State, &a.AccountID, &a.CreatedAt)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, ErrArchiveNotFound
		}
		return nil, err
	}
	return &a, nil
}

func (s *EBStore) ListArchives(namePrefix, eventSourceARN, accountID string) ([]Archive, error) {
	q := `SELECT archive_name, event_source_arn, description, event_pattern, retention_days, state, account_id, created_at
	      FROM archives WHERE account_id = ?`
	args := []any{accountID}
	if namePrefix != "" {
		q += ` AND archive_name LIKE ?`
		args = append(args, namePrefix+"%")
	}
	if eventSourceARN != "" {
		q += ` AND event_source_arn = ?`
		args = append(args, eventSourceARN)
	}
	rows, err := s.store.DB().Query(q, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var archives []Archive
	for rows.Next() {
		var a Archive
		if err := rows.Scan(&a.ArchiveName, &a.EventSourceARN, &a.Description, &a.EventPattern, &a.RetentionDays, &a.State, &a.AccountID, &a.CreatedAt); err != nil {
			return nil, err
		}
		archives = append(archives, a)
	}
	return archives, rows.Err()
}

func (s *EBStore) UpdateArchive(archiveName, accountID, description, eventPattern string, retentionDays int) error {
	res, err := s.store.DB().Exec(
		`UPDATE archives SET description = ?, event_pattern = ?, retention_days = ? WHERE archive_name = ? AND account_id = ?`,
		description, eventPattern, retentionDays, archiveName, accountID,
	)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrArchiveNotFound
	}
	return nil
}

func (s *EBStore) DeleteArchive(archiveName, accountID string) error {
	res, err := s.store.DB().Exec(`DELETE FROM archives WHERE archive_name = ? AND account_id = ?`, archiveName, accountID)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrArchiveNotFound
	}
	return nil
}

// ──────────────────────────────────────────────
// Replay
// ──────────────────────────────────────────────

type Replay struct {
	ReplayName     string
	ArchiveName    string
	EventSourceARN string
	Destination    string
	EventStartTime *time.Time
	EventEndTime   *time.Time
	State          string
	AccountID      string
	CreatedAt      time.Time
}

func (s *EBStore) CreateReplay(r Replay) error {
	return s.insertNew(
		`INSERT INTO replays (replay_name, archive_name, event_source_arn, destination, event_start_time, event_end_time, state, account_id, created_at)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT DO NOTHING`,
		r.ReplayName, r.ArchiveName, r.EventSourceARN, r.Destination, r.EventStartTime, r.EventEndTime, r.State, r.AccountID, r.CreatedAt,
	)
}

func (s *EBStore) GetReplay(replayName, accountID string) (*Replay, error) {
	var r Replay
	err := s.store.DB().QueryRow(
		`SELECT replay_name, archive_name, event_source_arn, destination, event_start_time, event_end_time, state, account_id, created_at
		 FROM replays WHERE replay_name = ? AND account_id = ?`,
		replayName, accountID,
	).Scan(&r.ReplayName, &r.ArchiveName, &r.EventSourceARN, &r.Destination, &r.EventStartTime, &r.EventEndTime, &r.State, &r.AccountID, &r.CreatedAt)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, ErrReplayNotFound
		}
		return nil, err
	}
	return &r, nil
}

func (s *EBStore) ListReplays(namePrefix, eventSourceARN, accountID string) ([]Replay, error) {
	q := `SELECT replay_name, archive_name, event_source_arn, destination, event_start_time, event_end_time, state, account_id, created_at
	      FROM replays WHERE account_id = ?`
	args := []any{accountID}
	if namePrefix != "" {
		q += ` AND replay_name LIKE ?`
		args = append(args, namePrefix+"%")
	}
	if eventSourceARN != "" {
		q += ` AND event_source_arn = ?`
		args = append(args, eventSourceARN)
	}
	rows, err := s.store.DB().Query(q, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var replays []Replay
	for rows.Next() {
		var r Replay
		if err := rows.Scan(&r.ReplayName, &r.ArchiveName, &r.EventSourceARN, &r.Destination, &r.EventStartTime, &r.EventEndTime, &r.State, &r.AccountID, &r.CreatedAt); err != nil {
			return nil, err
		}
		replays = append(replays, r)
	}
	return replays, rows.Err()
}

func (s *EBStore) CancelReplay(replayName, accountID string) error {
	res, err := s.store.DB().Exec(
		`UPDATE replays SET state = 'CANCELLED' WHERE replay_name = ? AND account_id = ?`,
		replayName, accountID,
	)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrReplayNotFound
	}
	return nil
}

func randomID(n int) string {
	b := make([]byte, n)
	rand.Read(b) //nolint:errcheck
	return hex.EncodeToString(b)
}
