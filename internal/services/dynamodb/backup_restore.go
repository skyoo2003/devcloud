// SPDX-License-Identifier: Apache-2.0

package dynamodb

import (
	"cmp"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"time"

	"github.com/skyoo2003/devcloud/internal/plugin"
)

var errBackupNotFound = errors.New("backup not found")

// backup is a copy of a table's definition. Its items are in ddb_backup_items.
type backup struct {
	arn, name string
	table     TableInfo
	createdAt time.Time
	items     int64
	size      int64
}

// createBackup copies the table and its items as they are now.
func (s *DynamoStore) createBackup(tableName, name string) (*backup, error) {
	table, err := s.GetTable(tableName)
	if err != nil {
		return nil, err
	}
	info, err := json.Marshal(table)
	if err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	arn := fmt.Sprintf("%s/backup/%014d-%.8s", table.TableArn, now.UnixMilli(), rand.Text())
	err = s.inTx(func(tx *sql.Tx) error {
		if _, err := tx.Exec(`INSERT INTO ddb_backups (backup_arn, backup_name, table_name, table_info, created_at) VALUES (?, ?, ?, ?, ?)`,
			arn, name, tableName, string(info), now); err != nil {
			return err
		}
		_, err := tx.Exec(`INSERT INTO ddb_backup_items (backup_arn, pk, sk, data) SELECT ?, pk, sk, data FROM ddb_items WHERE table_name = ?`,
			arn, tableName)
		return err
	})
	if err != nil {
		return nil, err
	}
	return s.getBackup(arn)
}

// listBackups returns every backup, oldest first.
func (s *DynamoStore) listBackups() ([]backup, error) {
	rows, err := s.query(`SELECT b.backup_arn, b.backup_name, b.table_info, b.created_at, COUNT(i.pk), COALESCE(SUM(LENGTH(i.data)), 0)
		FROM ddb_backups b LEFT JOIN ddb_backup_items i ON i.backup_arn = b.backup_arn
		GROUP BY b.backup_arn ORDER BY b.rowid`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []backup
	for rows.Next() {
		var b backup
		var info string
		if err := rows.Scan(&b.arn, &b.name, &info, &b.createdAt, &b.items, &b.size); err != nil {
			return nil, err
		}
		if err := json.Unmarshal([]byte(info), &b.table); err != nil {
			return nil, err
		}
		out = append(out, b)
	}
	return out, rows.Err()
}

func (s *DynamoStore) getBackup(arn string) (*backup, error) {
	all, err := s.listBackups()
	if err != nil {
		return nil, err
	}
	i := slices.IndexFunc(all, func(b backup) bool { return b.arn == arn })
	if i < 0 {
		return nil, errBackupNotFound
	}
	return &all[i], nil
}

func (s *DynamoStore) deleteBackup(arn string) error {
	return s.inTx(func(tx *sql.Tx) error {
		if _, err := tx.Exec(`DELETE FROM ddb_backup_items WHERE backup_arn = ?`, arn); err != nil {
			return err
		}
		_, err := tx.Exec(`DELETE FROM ddb_backups WHERE backup_arn = ?`, arn)
		return err
	})
}

func (b *backup) details(status string) map[string]any {
	return map[string]any{
		"BackupArn":              b.arn,
		"BackupName":             b.name,
		"BackupSizeBytes":        b.size,
		"BackupStatus":           status,
		"BackupType":             "USER",
		"BackupCreationDateTime": epoch(b.createdAt),
	}
}

func (b *backup) description(status string) map[string]any {
	table := buildTableDescription(b.table, tableInfoToKeySchema(&b.table))
	return map[string]any{"BackupDescription": map[string]any{
		"BackupDetails": b.details(status),
		"SourceTableDetails": map[string]any{
			"TableName":             table.TableName,
			"TableArn":              table.TableArn,
			"KeySchema":             table.KeySchema,
			"TableCreationDateTime": table.CreationDateTime,
			"ProvisionedThroughput": table.ProvisionedThroughput,
			"BillingMode":           cmp.Or(b.table.BillingMode, "PROVISIONED"),
			"ItemCount":             b.items,
			"TableSizeBytes":        b.size,
		},
		"SourceTableFeatureDetails": map[string]any{
			"GlobalSecondaryIndexes": table.GlobalSecondaryIndexes,
			"LocalSecondaryIndexes":  table.LocalSecondaryIndexes,
			"StreamDescription":      table.StreamSpecification,
		},
	}}
}

func epoch(t time.Time) float64 { return float64(t.UnixMilli()) / 1000 }

func backupNotFound(arn string) *plugin.Response {
	return jsonError("BackupNotFoundException", "Backup not found: "+arn+". Backups made by DevCloud v1.8.0 or older hold no items, so they cannot be used.", http.StatusBadRequest)
}

func (p *DynamoDBProvider) handleCreateBackup(body []byte) (*plugin.Response, error) {
	var req struct{ TableName, BackupName string }
	if err := json.Unmarshal(body, &req); err != nil {
		return jsonError("SerializationException", "failed to parse request", http.StatusBadRequest), nil
	}
	if req.BackupName == "" {
		return jsonError("ValidationException", "BackupName is required", http.StatusBadRequest), nil
	}
	b, err := p.store.createBackup(req.TableName, req.BackupName)
	if errors.Is(err, ErrTableNotFound) {
		return jsonError("TableNotFoundException", "Table not found: "+req.TableName, http.StatusBadRequest), nil
	}
	if err != nil {
		return nil, err
	}
	return jsonResponse(http.StatusOK, map[string]any{"BackupDetails": b.details("AVAILABLE")})
}

// findBackup reads the BackupArn of a request and the backup it names. A non-nil
// response is the error to return to the caller.
func (p *DynamoDBProvider) findBackup(body []byte) (*backup, *plugin.Response, error) {
	var req struct{ BackupArn string }
	if err := json.Unmarshal(body, &req); err != nil {
		return nil, jsonError("SerializationException", "failed to parse request", http.StatusBadRequest), nil
	}
	b, err := p.store.getBackup(req.BackupArn)
	if errors.Is(err, errBackupNotFound) {
		return nil, backupNotFound(req.BackupArn), nil
	}
	return b, nil, err
}

func (p *DynamoDBProvider) handleDescribeBackup(body []byte) (*plugin.Response, error) {
	b, failed, err := p.findBackup(body)
	if failed != nil || err != nil {
		return failed, err
	}
	return jsonResponse(http.StatusOK, b.description("AVAILABLE"))
}

func (p *DynamoDBProvider) handleDeleteBackup(body []byte) (*plugin.Response, error) {
	b, failed, err := p.findBackup(body)
	if failed != nil || err != nil {
		return failed, err
	}
	if err := p.store.deleteBackup(b.arn); err != nil {
		return nil, err
	}
	return jsonResponse(http.StatusOK, b.description("DELETED"))
}

func (p *DynamoDBProvider) handleListBackups(body []byte) (*plugin.Response, error) {
	var req struct {
		TableName, BackupType, ExclusiveStartBackupArn string
		Limit                                          int
		TimeRangeLowerBound, TimeRangeUpperBound       *float64
	}
	if err := json.Unmarshal(body, &req); err != nil {
		return jsonError("SerializationException", "failed to parse request", http.StatusBadRequest), nil
	}
	all, err := p.store.listBackups()
	if err != nil {
		return nil, err
	}
	if start := req.ExclusiveStartBackupArn; start != "" {
		i := slices.IndexFunc(all, func(b backup) bool { return b.arn == start })
		if i < 0 {
			return jsonError("ValidationException", "Invalid ExclusiveStartBackupArn", http.StatusBadRequest), nil
		}
		all = all[i+1:]
	}
	summaries := []map[string]any{}
	out := map[string]any{}
	for _, b := range all {
		created := epoch(b.createdAt)
		switch {
		case req.TableName != "" && req.TableName != b.table.Name && req.TableName != b.table.TableArn,
			req.BackupType == "SYSTEM" || req.BackupType == "AWS_BACKUP",
			req.TimeRangeLowerBound != nil && created < *req.TimeRangeLowerBound,
			req.TimeRangeUpperBound != nil && created >= *req.TimeRangeUpperBound:
			continue
		}
		if req.Limit > 0 && len(summaries) == req.Limit {
			out["LastEvaluatedBackupArn"] = summaries[len(summaries)-1]["BackupArn"]
			break
		}
		summary := b.details("AVAILABLE")
		summary["TableName"], summary["TableArn"] = b.table.Name, b.table.TableArn
		summaries = append(summaries, summary)
	}
	out["BackupSummaries"] = summaries
	return jsonResponse(http.StatusOK, out)
}

// restoreOverrides are the settings a restore may change. A nil list keeps every
// index, and an empty one drops them all.
type restoreOverrides struct {
	TargetTableName               string
	BillingModeOverride           string
	ProvisionedThroughputOverride *Throughput
	GlobalSecondaryIndexOverride  []gsiRequest
	LocalSecondaryIndexOverride   []gsiRequest
}

// restoreTable creates the target table from the definition of a source table and
// the rows that items selects.
func (p *DynamoDBProvider) restoreTable(source TableInfo, o restoreOverrides, summary map[string]any, items, arg string) (*plugin.Response, error) {
	if o.TargetTableName == "" {
		return jsonError("ValidationException", "TargetTableName is required", http.StatusBadRequest), nil
	}
	// The caller must set up streams, point-in-time recovery, deletion protection,
	// TTL and tags again, as in DynamoDB.
	target := TableInfo{
		Name:         o.TargetTableName,
		PartitionKey: source.PartitionKey,
		SortKey:      source.SortKey,
		BillingMode:  cmp.Or(o.BillingModeOverride, source.BillingMode),
		Throughput:   source.Throughput,
	}
	if o.ProvisionedThroughputOverride != nil {
		target.Throughput = *o.ProvisionedThroughputOverride
	}
	var err error
	if target.GlobalSecondaryIndexes, err = keepIndexes(source.GlobalSecondaryIndexes, o.GlobalSecondaryIndexOverride); err == nil {
		target.LocalSecondaryIndexes, err = keepIndexes(source.LocalSecondaryIndexes, o.LocalSecondaryIndexOverride)
	}
	if err != nil {
		return jsonError("ValidationException", err.Error(), http.StatusBadRequest), nil
	}
	err = p.store.createTable(target, items, arg)
	if errors.Is(err, ErrTableAlreadyExists) {
		return jsonError("TableAlreadyExistsException", "Table already exists: "+target.Name, http.StatusBadRequest), nil
	}
	if err != nil {
		return nil, err
	}
	created, err := p.store.GetTable(target.Name)
	if err != nil {
		return nil, err
	}
	summary["SourceTableArn"], summary["RestoreInProgress"] = source.TableArn, false
	return jsonResponse(http.StatusOK, map[string]any{"TableDescription": struct {
		tableDescriptionResponse
		RestoreSummary map[string]any
	}{buildTableDescription(*created, tableInfoToKeySchema(created)), summary}})
}

// keepIndexes returns the indexes that an override names.
func keepIndexes(indexes []IndexDef, override []gsiRequest) ([]IndexDef, error) {
	if override == nil {
		return indexes, nil
	}
	var kept []IndexDef
	for _, o := range override {
		i := slices.IndexFunc(indexes, func(idx IndexDef) bool { return idx.IndexName == o.IndexName })
		if i < 0 {
			return nil, fmt.Errorf("the source table has no index %q", o.IndexName)
		}
		idx := indexes[i]
		if o.ProvisionedThroughput != (Throughput{}) {
			idx.Throughput = o.ProvisionedThroughput
		}
		kept = append(kept, idx)
	}
	return kept, nil
}

func (p *DynamoDBProvider) handleRestoreTableFromBackup(body []byte) (*plugin.Response, error) {
	b, failed, err := p.findBackup(body)
	if failed != nil || err != nil {
		return failed, err
	}
	var o restoreOverrides
	if err := json.Unmarshal(body, &o); err != nil {
		return jsonError("SerializationException", "failed to parse request", http.StatusBadRequest), nil
	}
	summary := map[string]any{"SourceBackupArn": b.arn, "RestoreDateTime": epoch(b.createdAt)}
	return p.restoreTable(b.table, o, summary, `ddb_backup_items WHERE backup_arn = ?`, b.arn)
}

func (p *DynamoDBProvider) handleRestoreTableToPointInTime(body []byte) (*plugin.Response, error) {
	var req struct {
		restoreOverrides
		SourceTableName string
		RestoreDateTime *float64
	}
	if err := json.Unmarshal(body, &req); err != nil {
		return jsonError("SerializationException", "failed to parse request", http.StatusBadRequest), nil
	}
	if req.RestoreDateTime != nil {
		return jsonError("InvalidRestoreTimeException", "DevCloud keeps no history of a table, so it can only restore its current state. Use UseLatestRestorableTime.", http.StatusBadRequest), nil
	}
	source, err := p.store.GetTable(req.SourceTableName)
	if err != nil {
		return jsonError("TableNotFoundException", "Table not found: "+req.SourceTableName, http.StatusBadRequest), nil
	}
	summary := map[string]any{"RestoreDateTime": epoch(time.Now())}
	return p.restoreTable(*source, req.restoreOverrides, summary, `ddb_items WHERE table_name = ?`, source.Name)
}
