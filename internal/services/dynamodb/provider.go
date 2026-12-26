// SPDX-License-Identifier: Apache-2.0

package dynamodb

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/skyoo2003/devcloud/internal/plugin"
	"github.com/skyoo2003/devcloud/internal/services/dynamodbstreams"
	"github.com/skyoo2003/devcloud/internal/shared"
)

// DynamoDBProvider implements plugin.ServicePlugin for DynamoDB using the JSON 1.0 protocol.
type DynamoDBProvider struct {
	store *DynamoStore
	mu    sync.RWMutex // held for a whole request, so reading an item, checking it and writing it back is one step

	afterCommit *[]func() // set only on the provider that allOrNothing passes to its handler
}

// ServiceID returns the unique identifier for this plugin.
func (p *DynamoDBProvider) ServiceID() string { return "dynamodb" }

// ServiceName returns the human-readable name for this plugin.
func (p *DynamoDBProvider) ServiceName() string { return "Amazon DynamoDB" }

// Protocol returns the wire protocol used by this plugin.
func (p *DynamoDBProvider) Protocol() plugin.ProtocolType { return plugin.ProtocolJSON10 }

// Init creates a DynamoStore rooted at cfg.DataDir.
func (p *DynamoDBProvider) Init(cfg plugin.PluginConfig) error {
	store, err := NewDynamoStore(cfg.DataDir)
	if err != nil {
		return fmt.Errorf("init dynamodb store: %w", err)
	}
	p.store = store
	return nil
}

// Shutdown closes the underlying store.
func (p *DynamoDBProvider) Shutdown(_ context.Context) error {
	if p.store != nil {
		return p.store.Close()
	}
	return nil
}

// HandleRequest routes the request to the appropriate DynamoDB operation handler.
// op is the operation name extracted from the X-Amz-Target header by the gateway.
func (p *DynamoDBProvider) HandleRequest(_ context.Context, op string, req *http.Request) (*plugin.Response, error) {
	body, err := io.ReadAll(req.Body)
	if err != nil {
		return jsonError("SerializationException", "failed to read request body", http.StatusBadRequest), nil
	}

	switch op {
	case "GetItem", "BatchGetItem", "TransactGetItems", "Query", "Scan",
		"DescribeTable", "ListTables", "DescribeTimeToLive", "ListTagsOfResource",
		"DescribeBackup", "ListBackups":
		p.mu.RLock()
		defer p.mu.RUnlock()
	default:
		p.mu.Lock()
		defer p.mu.Unlock()
	}

	switch op {
	case "CreateTable":
		return p.handleCreateTable(body)
	case "DeleteTable":
		return p.handleDeleteTable(body)
	case "DescribeTable":
		return p.handleDescribeTable(body)
	case "ListTables":
		return p.handleListTables(body)
	case "PutItem":
		return p.handlePutItem(body)
	case "GetItem":
		return p.handleGetItem(body)
	case "DeleteItem":
		return p.handleDeleteItem(body)
	case "UpdateItem":
		return p.handleUpdateItem(body)
	case "Query":
		return p.handleQuery(body)
	case "Scan":
		return p.handleScan(body)
	case "BatchWriteItem":
		return p.handleBatchWriteItem(body)
	case "BatchGetItem":
		return p.handleBatchGetItem(body)
	case "TransactWriteItems":
		return p.allOrNothing(once(op, (*DynamoDBProvider).handleTransactWriteItems), body)
	case "TransactGetItems":
		return p.handleTransactGetItems(body)
	case "UpdateTable":
		return p.handleUpdateTable(body)
	case "DescribeTimeToLive":
		return p.handleDescribeTimeToLive(body)
	case "DescribeContinuousBackups", "UpdateContinuousBackups":
		return p.handleContinuousBackups(body)
	case "UpdateTimeToLive":
		return p.handleUpdateTimeToLive(body)
	case "TagResource":
		return p.handleTagResource(body)
	case "UntagResource":
		return p.handleUntagResource(body)
	case "ListTagsOfResource":
		return p.handleListTagsOfResource(body)
	case "ExecuteStatement":
		return p.handleExecuteStatement(body)
	case "BatchExecuteStatement":
		return p.handleBatchExecuteStatement(body)
	case "ExecuteTransaction":
		return p.allOrNothing(once(op, (*DynamoDBProvider).handleExecuteTransaction), body)
	case "EnableKinesisStreamingDestination":
		return p.handleEnableKinesisStreamingDestination(body)
	case "DisableKinesisStreamingDestination":
		return p.handleDisableKinesisStreamingDestination(body)
	case "ExportTableToPointInTime", "ImportTable":
		// The gateway passes an error that names UnsupportedOperation on to the CRUD
		// engine, which could make up a success.
		return jsonError("ValidationException", "DevCloud does not support "+op, http.StatusBadRequest), nil
	case "CreateBackup":
		return p.handleCreateBackup(body)
	case "DescribeBackup":
		return p.handleDescribeBackup(body)
	case "ListBackups":
		return p.handleListBackups(body)
	case "DeleteBackup":
		return p.handleDeleteBackup(body)
	case "RestoreTableFromBackup":
		return p.handleRestoreTableFromBackup(body)
	case "RestoreTableToPointInTime":
		return p.handleRestoreTableToPointInTime(body)
	default:
		// Fall back to the generic CRUD engine for unimplemented ops.
		return nil, plugin.ErrUnhandledOp
	}
}

// ListResources returns all DynamoDB tables as plugin resources.
func (p *DynamoDBProvider) ListResources(_ context.Context) ([]plugin.Resource, error) {
	names := p.store.ListTables()
	resources := make([]plugin.Resource, 0, len(names))
	for _, name := range names {
		resources = append(resources, plugin.Resource{
			Type: "table",
			ID:   name,
			Name: name,
		})
	}
	return resources, nil
}

// --- request/response structs ---

type keySchemaElement struct {
	AttributeName string `json:"AttributeName"`
	KeyType       string `json:"KeyType"` // HASH or RANGE
}

type attributeDefinition struct {
	AttributeName string `json:"AttributeName"`
	AttributeType string `json:"AttributeType"` // S, N, or B
}

type gsiRequest struct {
	IndexName  string             `json:"IndexName"`
	KeySchema  []keySchemaElement `json:"KeySchema"`
	Projection projection         `json:"Projection"`

	ProvisionedThroughput Throughput `json:"ProvisionedThroughput"`
}

// definition takes the type of each key attribute from attrTypes.
func (g gsiRequest) definition(attrTypes map[string]string) IndexDef {
	idx := IndexDef{
		IndexName:      g.IndexName,
		ProjectionType: g.Projection.ProjectionType,

		NonKeyAttributes: g.Projection.NonKeyAttributes,
		Throughput:       g.ProvisionedThroughput,
	}
	for _, ks := range g.KeySchema {
		idx.KeySchema = append(idx.KeySchema, KeyDef{
			Name:    ks.AttributeName,
			Type:    attrTypes[ks.AttributeName],
			KeyType: ks.KeyType, // HASH or RANGE
		})
	}
	return idx
}

type projection struct {
	ProjectionType   string   `json:"ProjectionType"`
	NonKeyAttributes []string `json:"NonKeyAttributes,omitempty"`
}

type streamSpecRequest struct {
	StreamEnabled  bool   `json:"StreamEnabled"`
	StreamViewType string `json:"StreamViewType"`
}

type createTableRequest struct {
	TableName              string                `json:"TableName"`
	KeySchema              []keySchemaElement    `json:"KeySchema"`
	AttributeDefinitions   []attributeDefinition `json:"AttributeDefinitions"`
	GlobalSecondaryIndexes []gsiRequest          `json:"GlobalSecondaryIndexes"`
	LocalSecondaryIndexes  []gsiRequest          `json:"LocalSecondaryIndexes"`
	BillingMode            string                `json:"BillingMode"`
	StreamSpecification    *streamSpecRequest    `json:"StreamSpecification,omitempty"`
	ProvisionedThroughput  Throughput            `json:"ProvisionedThroughput"`

	DeletionProtectionEnabled bool  `json:"DeletionProtectionEnabled"`
	Tags                      []tag `json:"Tags"`
}

type tag struct {
	Key   string `json:"Key"`
	Value string `json:"Value"`
}

func tagMap(tags []tag) map[string]string {
	out := make(map[string]string, len(tags))
	for _, t := range tags {
		out[t.Key] = t.Value
	}
	return out
}

type streamSpecResponse struct {
	StreamEnabled  bool   `json:"StreamEnabled"`
	StreamViewType string `json:"StreamViewType,omitempty"`
}

type tableDescriptionResponse struct {
	TableName           string              `json:"TableName"`
	TableStatus         string              `json:"TableStatus"`
	TableArn            string              `json:"TableArn,omitempty"`
	KeySchema           []keySchemaElement  `json:"KeySchema"`
	CreationDateTime    float64             `json:"CreationDateTime"`
	LatestStreamArn     string              `json:"LatestStreamArn,omitempty"`
	LatestStreamLabel   string              `json:"LatestStreamLabel,omitempty"`
	StreamSpecification *streamSpecResponse `json:"StreamSpecification,omitempty"`

	AttributeDefinitions      []attributeDefinition `json:"AttributeDefinitions"`
	BillingModeSummary        *billingModeSummary   `json:"BillingModeSummary,omitempty"`
	ProvisionedThroughput     Throughput            `json:"ProvisionedThroughput"`
	WarmThroughput            warmThroughput        `json:"WarmThroughput"`
	DeletionProtectionEnabled bool                  `json:"DeletionProtectionEnabled"`
	GlobalSecondaryIndexes    []indexDescription    `json:"GlobalSecondaryIndexes,omitempty"`
	LocalSecondaryIndexes     []indexDescription    `json:"LocalSecondaryIndexes,omitempty"`
}

type billingModeSummary struct {
	BillingMode string `json:"BillingMode"`
}

type warmThroughput struct {
	ReadUnitsPerSecond  int64  `json:"ReadUnitsPerSecond"`
	WriteUnitsPerSecond int64  `json:"WriteUnitsPerSecond"`
	Status              string `json:"Status"`
}

// indexDescription describes a global or local index. The last three fields are
// for global ones only.
type indexDescription struct {
	IndexName  string             `json:"IndexName"`
	IndexArn   string             `json:"IndexArn"`
	KeySchema  []keySchemaElement `json:"KeySchema"`
	Projection projection         `json:"Projection"`

	IndexStatus           string          `json:"IndexStatus,omitempty"`
	ProvisionedThroughput *Throughput     `json:"ProvisionedThroughput,omitempty"`
	WarmThroughput        *warmThroughput `json:"WarmThroughput,omitempty"`
}

// --- operation handlers ---

func (p *DynamoDBProvider) handleCreateTable(body []byte) (*plugin.Response, error) {
	var req createTableRequest
	if err := json.Unmarshal(body, &req); err != nil {
		return jsonError("SerializationException", "invalid JSON body", http.StatusBadRequest), nil
	}
	if req.TableName == "" {
		return jsonError("ValidationException", "TableName is required", http.StatusBadRequest), nil
	}
	if len(req.KeySchema) == 0 {
		return jsonError("ValidationException", "KeySchema is required", http.StatusBadRequest), nil
	}

	// Build attribute type lookup.
	attrTypes := make(map[string]string, len(req.AttributeDefinitions))
	for _, ad := range req.AttributeDefinitions {
		attrTypes[ad.AttributeName] = ad.AttributeType
	}

	// Validate that all key schema attributes are defined in AttributeDefinitions.
	for _, ks := range req.KeySchema {
		if _, ok := attrTypes[ks.AttributeName]; !ok {
			return jsonError(
				"ValidationException",
				fmt.Sprintf("One or more parameter values were invalid: Some index key attributes are not defined in AttributeDefinitions. Keys: [%s], AttributeDefinitions: [%s]",
					ks.AttributeName, strings.Join(attrDefNames(req.AttributeDefinitions), ", ")),
				http.StatusBadRequest,
			), nil
		}
	}

	// Build TableInfo from request.
	info := TableInfo{
		Name:        req.TableName,
		Status:      "ACTIVE",
		BillingMode: req.BillingMode,

		Throughput:         req.ProvisionedThroughput,
		DeletionProtection: req.DeletionProtectionEnabled,
	}

	for _, ks := range req.KeySchema {
		switch ks.KeyType {
		case "HASH":
			info.PartitionKey = KeyDef{
				Name: ks.AttributeName,
				Type: attrTypes[ks.AttributeName],
			}
		case "RANGE":
			sk := KeyDef{
				Name: ks.AttributeName,
				Type: attrTypes[ks.AttributeName],
			}
			info.SortKey = &sk
		}
	}

	// Parse GSI/LSI definitions.
	for _, g := range req.GlobalSecondaryIndexes {
		info.GlobalSecondaryIndexes = append(info.GlobalSecondaryIndexes, g.definition(attrTypes))
	}
	for _, l := range req.LocalSecondaryIndexes {
		info.LocalSecondaryIndexes = append(info.LocalSecondaryIndexes, l.definition(attrTypes))
	}

	// Parse StreamSpecification and register with the streams service.
	if req.StreamSpecification != nil && req.StreamSpecification.StreamEnabled {
		info.StreamSpec = StreamSpec{
			Enabled:  true,
			ViewType: normalizeStreamViewType(req.StreamSpecification.StreamViewType),
		}
		label := time.Now().UTC().Format("2006-01-02T15:04:05.000")
		arn := shared.BuildARNWithAccount("dynamodb", "table",
			req.TableName+"/stream/"+label,
			shared.DefaultRegion, shared.DefaultAccountID)
		info.LatestStreamArn = arn
		info.LatestStreamLabel = label
	}

	if err := p.store.CreateTable(info); err != nil {
		if errors.Is(err, ErrTableAlreadyExists) {
			return jsonError(
				"com.amazonaws.dynamodb.v20120810#ResourceInUseException",
				fmt.Sprintf("table %q already exists", req.TableName),
				http.StatusBadRequest,
			), nil
		}
		return nil, err
	}

	// Create the stream in the streams store (best-effort).
	if info.StreamSpec.Enabled {
		if sstore := dynamodbstreams.GetGlobalStore(); sstore != nil {
			_, _ = sstore.CreateStream(info.LatestStreamArn, info.Name, info.LatestStreamLabel, info.StreamSpec.ViewType)
		}
	}

	created, err := p.store.GetTable(info.Name)
	if err != nil {
		return nil, err
	}
	if len(req.Tags) > 0 {
		if err := p.store.PutTags(created.TableArn, tagMap(req.Tags)); err != nil {
			return nil, err
		}
	}
	desc := buildTableDescription(*created, tableInfoToKeySchema(created))
	return jsonResponse(http.StatusOK, map[string]any{"TableDescription": desc})
}

// normalizeStreamViewType returns a valid DynamoDB stream view type, defaulting
// to NEW_AND_OLD_IMAGES when empty or unrecognized.
func normalizeStreamViewType(v string) string {
	switch v {
	case "KEYS_ONLY", "NEW_IMAGE", "OLD_IMAGE", "NEW_AND_OLD_IMAGES":
		return v
	case "":
		return "NEW_AND_OLD_IMAGES"
	default:
		return "NEW_AND_OLD_IMAGES"
	}
}

func (p *DynamoDBProvider) handleDeleteTable(body []byte) (*plugin.Response, error) {
	var req struct {
		TableName string `json:"TableName"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		return jsonError("SerializationException", "invalid JSON body", http.StatusBadRequest), nil
	}

	info, err := p.store.GetTable(req.TableName)
	if err != nil {
		if errors.Is(err, ErrTableNotFound) {
			return tableNotFoundError(req.TableName), nil
		}
		return nil, err
	}

	if info.DeletionProtection {
		return jsonError("ValidationException", "Resource cannot be deleted as it is currently protected against deletion. Disable deletion protection first.", http.StatusBadRequest), nil
	}

	// Build the description before deleting.
	schema := tableInfoToKeySchema(info)
	desc := buildTableDescription(*info, schema)

	if err := p.store.DeleteTable(req.TableName); err != nil {
		if errors.Is(err, ErrTableNotFound) {
			return tableNotFoundError(req.TableName), nil
		}
		return nil, err
	}
	if sstore := dynamodbstreams.GetGlobalStore(); sstore != nil && info.StreamSpec.Enabled {
		_ = sstore.SetStreamStatus(info.LatestStreamArn, "DISABLED")
	}

	return jsonResponse(http.StatusOK, map[string]any{"TableDescription": desc})
}

func (p *DynamoDBProvider) handleListTables(_ []byte) (*plugin.Response, error) {
	names := p.store.ListTables()
	if names == nil {
		names = []string{}
	}
	return jsonResponse(http.StatusOK, map[string]any{"TableNames": names})
}

var errTransactionFailed = errors.New("transaction failed")

// allOrNothing runs a transaction handler and undoes its writes unless it
// succeeds. Streams see the writes only once they are committed. The caller must
// hold p.mu.
func (p *DynamoDBProvider) allOrNothing(handle func(*DynamoDBProvider, []byte) (*plugin.Response, error), body []byte) (*plugin.Response, error) {
	var resp *plugin.Response
	var publish []func()
	err := p.store.Atomically(func(tx *DynamoStore) error {
		var err error
		resp, err = handle(&DynamoDBProvider{store: tx, afterCommit: &publish}, body)
		if err == nil && resp.StatusCode != http.StatusOK {
			return errTransactionFailed
		}
		return err
	})
	if err != nil && !errors.Is(err, errTransactionFailed) {
		return nil, err
	}
	if err == nil {
		for _, f := range publish {
			f()
		}
	}
	return resp, nil
}

var errConditionFailed = errors.New("The conditional request failed") //nolint:staticcheck // DynamoDB's words

// write is the one path of an item write: it checks cond against the stored
// item, stores what next makes of it, or deletes it if next returns nil, and
// publishes the change. prior is the item as it was, also if cond fails.
func (p *DynamoDBProvider) write(tableName string, key Item, cond condition, next func(prior *Item) (Item, error)) (prior *Item, item Item, err error) {
	prior, err = p.store.GetItem(tableName, key)
	if err != nil && !errors.Is(err, ErrItemNotFound) {
		return nil, nil, err
	}
	if !cond.holds(attributes(prior)) {
		return prior, nil, errConditionFailed
	}
	if item, err = next(prior); err != nil {
		return prior, nil, err
	}
	switch {
	case item != nil:
		if err := p.store.PutItem(tableName, item); err != nil {
			return prior, nil, err
		}
		p.publishPut(tableName, item, prior)
	case prior != nil:
		if err := p.store.DeleteItem(tableName, key); err != nil {
			return prior, nil, err
		}
		p.publishDelete(tableName, *prior)
	}
	return prior, item, nil
}

func replaceWith(item Item) func(*Item) (Item, error) {
	return func(*Item) (Item, error) { return item, nil }
}

// writeFailed is the response to an error from write.
func writeFailed(tableName string, prior *Item, err error, returnValues string) (*plugin.Response, error) {
	switch {
	case errors.Is(err, ErrTableNotFound):
		return tableNotFoundError(tableName), nil
	case errors.Is(err, errConditionFailed):
		return conditionFailed(prior, returnValues)
	}
	return jsonError("ValidationException", err.Error(), http.StatusBadRequest), nil
}

// writeRequest is the body of a PutItem, UpdateItem or DeleteItem, or one action
// of a TransactWriteItems. Each uses only the fields it has in DynamoDB.
type writeRequest struct {
	TableName                           string                     `json:"TableName"`
	Item                                Item                       `json:"Item"`
	Key                                 Item                       `json:"Key"`
	UpdateExpression                    string                     `json:"UpdateExpression"`
	ConditionExpression                 string                     `json:"ConditionExpression"`
	ExpressionAttributeNames            map[string]string          `json:"ExpressionAttributeNames"`
	ExpressionAttributeValues           map[string]*AttributeValue `json:"ExpressionAttributeValues"`
	ReturnValues                        string                     `json:"ReturnValues"`
	ReturnValuesOnConditionCheckFailure string                     `json:"ReturnValuesOnConditionCheckFailure"`
}

func (r *writeRequest) parse() (condition, *update, error) {
	x := newExprParams(r.ExpressionAttributeNames, r.ExpressionAttributeValues)
	u := x.update(r.UpdateExpression)
	c := x.condition("ConditionExpression", r.ConditionExpression)
	return c, u, x.finish()
}

// attributes returns the attributes of an item that may be missing.
func attributes(item *Item) Item {
	if item == nil {
		return nil
	}
	return *item
}

// conditionFailed carries the current item if the request asked for it.
func conditionFailed(prior *Item, returnValues string) (*plugin.Response, error) {
	out := map[string]any{"__type": "ConditionalCheckFailedException", "message": errConditionFailed.Error()}
	if prior != nil && returnValues == "ALL_OLD" {
		out["Item"] = *prior
	}
	return jsonResponse(http.StatusBadRequest, out)
}

// checkReturnValues returns the error response for a value that is not allowed.
func checkReturnValues(value string, allowed ...string) *plugin.Response {
	if value == "" || value == "NONE" || slices.Contains(allowed, value) {
		return nil
	}
	return jsonError("ValidationException", "Return values set to invalid value", http.StatusBadRequest)
}

// writeResponse leaves Attributes out if there are none.
func writeResponse(attrs Item) (*plugin.Response, error) {
	out := map[string]any{}
	if len(attrs) > 0 {
		out["Attributes"] = attrs
	}
	return jsonResponse(http.StatusOK, out)
}

func (p *DynamoDBProvider) handlePutItem(body []byte) (*plugin.Response, error) {
	var req writeRequest
	if err := json.Unmarshal(body, &req); err != nil {
		return jsonError("SerializationException", "invalid JSON body", http.StatusBadRequest), nil
	}
	if failed := checkReturnValues(req.ReturnValues, "ALL_OLD"); failed != nil {
		return failed, nil
	}
	cond, _, err := req.parse()
	if err != nil {
		return jsonError("ValidationException", err.Error(), http.StatusBadRequest), nil
	}

	prior, _, err := p.write(req.TableName, req.Item, cond, replaceWith(req.Item))
	if err != nil {
		return writeFailed(req.TableName, prior, err, req.ReturnValuesOnConditionCheckFailure)
	}

	if req.ReturnValues == "ALL_OLD" {
		return writeResponse(attributes(prior))
	}
	return writeResponse(nil)
}

func (p *DynamoDBProvider) handleGetItem(body []byte) (*plugin.Response, error) {
	var req struct {
		TableName                string            `json:"TableName"`
		Key                      Item              `json:"Key"`
		ProjectionExpression     string            `json:"ProjectionExpression"`
		ExpressionAttributeNames map[string]string `json:"ExpressionAttributeNames"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		return jsonError("SerializationException", "invalid JSON body", http.StatusBadRequest), nil
	}

	x := newExprParams(req.ExpressionAttributeNames, nil)
	paths := x.projection(req.ProjectionExpression)
	if err := x.finish(); err != nil {
		return jsonError("ValidationException", err.Error(), http.StatusBadRequest), nil
	}

	item, err := p.store.GetItem(req.TableName, req.Key)
	if err != nil {
		if errors.Is(err, ErrTableNotFound) {
			return tableNotFoundError(req.TableName), nil
		}
		if errors.Is(err, ErrItemNotFound) {
			return jsonResponse(http.StatusOK, map[string]any{})
		}
		return jsonError("ValidationException", err.Error(), http.StatusBadRequest), nil
	}

	return jsonResponse(http.StatusOK, map[string]any{"Item": project(*item, paths)})
}

func (p *DynamoDBProvider) handleDeleteItem(body []byte) (*plugin.Response, error) {
	var req writeRequest
	if err := json.Unmarshal(body, &req); err != nil {
		return jsonError("SerializationException", "invalid JSON body", http.StatusBadRequest), nil
	}

	if failed := checkReturnValues(req.ReturnValues, "ALL_OLD"); failed != nil {
		return failed, nil
	}
	cond, _, err := req.parse()
	if err != nil {
		return jsonError("ValidationException", err.Error(), http.StatusBadRequest), nil
	}

	prior, _, err := p.write(req.TableName, req.Key, cond, replaceWith(nil))
	if err != nil {
		return writeFailed(req.TableName, prior, err, req.ReturnValuesOnConditionCheckFailure)
	}

	if req.ReturnValues == "ALL_OLD" {
		return writeResponse(attributes(prior))
	}
	return writeResponse(nil)
}

func (p *DynamoDBProvider) handleDescribeTable(body []byte) (*plugin.Response, error) {
	var req struct {
		TableName string `json:"TableName"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		return jsonError("SerializationException", "invalid JSON body", http.StatusBadRequest), nil
	}

	info, err := p.store.GetTable(req.TableName)
	if err != nil {
		if errors.Is(err, ErrTableNotFound) {
			return tableNotFoundError(req.TableName), nil
		}
		return nil, err
	}

	schema := tableInfoToKeySchema(info)
	desc := buildTableDescription(*info, schema)
	return jsonResponse(http.StatusOK, map[string]any{"Table": desc})
}

func (p *DynamoDBProvider) handleUpdateItem(body []byte) (*plugin.Response, error) {
	var req writeRequest
	if err := json.Unmarshal(body, &req); err != nil {
		return jsonError("SerializationException", "invalid JSON body", http.StatusBadRequest), nil
	}
	if failed := checkReturnValues(req.ReturnValues, "ALL_OLD", "UPDATED_OLD", "ALL_NEW", "UPDATED_NEW"); failed != nil {
		return failed, nil
	}
	cond, upd, err := req.parse()
	if err != nil {
		return jsonError("ValidationException", err.Error(), http.StatusBadRequest), nil
	}

	prior, item, err := p.write(req.TableName, req.Key, cond, p.updater(req.TableName, req.Key, upd))
	if err != nil {
		return writeFailed(req.TableName, prior, err, req.ReturnValuesOnConditionCheckFailure)
	}

	paths := upd.paths()
	switch {
	case req.ReturnValues == "ALL_OLD":
		return writeResponse(attributes(prior))
	case req.ReturnValues == "ALL_NEW":
		return writeResponse(item)
	case req.ReturnValues == "UPDATED_OLD" && len(paths) > 0:
		return writeResponse(project(attributes(prior), paths))
	case req.ReturnValues == "UPDATED_NEW" && len(paths) > 0:
		return writeResponse(project(item, paths))
	}
	return writeResponse(nil)
}

func (p *DynamoDBProvider) handleBatchWriteItem(body []byte) (*plugin.Response, error) {
	var req struct {
		RequestItems map[string][]struct {
			PutRequest *struct {
				Item Item `json:"Item"`
			} `json:"PutRequest,omitempty"`
			DeleteRequest *struct {
				Key Item `json:"Key"`
			} `json:"DeleteRequest,omitempty"`
		} `json:"RequestItems"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		return jsonError("SerializationException", "invalid JSON body", http.StatusBadRequest), nil
	}

	for tableName, requests := range req.RequestItems {
		for _, r := range requests {
			if r.PutRequest != nil {
				if prior, _, err := p.write(tableName, r.PutRequest.Item, nil, replaceWith(r.PutRequest.Item)); err != nil {
					return writeFailed(tableName, prior, err, "")
				}
			}
			if r.DeleteRequest != nil {
				if prior, _, err := p.write(tableName, r.DeleteRequest.Key, nil, replaceWith(nil)); err != nil {
					return writeFailed(tableName, prior, err, "")
				}
			}
		}
	}

	return jsonResponse(http.StatusOK, map[string]any{
		"UnprocessedItems": map[string]any{},
	})
}

func (p *DynamoDBProvider) handleBatchGetItem(body []byte) (*plugin.Response, error) {
	var req struct {
		RequestItems map[string]struct {
			Keys                     []Item            `json:"Keys"`
			ProjectionExpression     string            `json:"ProjectionExpression"`
			ExpressionAttributeNames map[string]string `json:"ExpressionAttributeNames"`
		} `json:"RequestItems"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		return jsonError("SerializationException", "invalid JSON body", http.StatusBadRequest), nil
	}

	responses := make(map[string][]Item)
	for tableName, tableReq := range req.RequestItems {
		x := newExprParams(tableReq.ExpressionAttributeNames, nil)
		paths := x.projection(tableReq.ProjectionExpression)
		if err := x.finish(); err != nil {
			return jsonError("ValidationException", err.Error(), http.StatusBadRequest), nil
		}
		var tableItems []Item
		for _, key := range tableReq.Keys {
			item, err := p.store.GetItem(tableName, key)
			if err != nil {
				if errors.Is(err, ErrTableNotFound) {
					return tableNotFoundError(tableName), nil
				}
				if errors.Is(err, ErrItemNotFound) {
					continue // silently skip missing items
				}
				return jsonError("ValidationException", err.Error(), http.StatusBadRequest), nil
			}
			tableItems = append(tableItems, project(*item, paths))
		}
		if tableItems == nil {
			tableItems = []Item{}
		}
		responses[tableName] = tableItems
	}

	return jsonResponse(http.StatusOK, map[string]any{
		"Responses":       responses,
		"UnprocessedKeys": map[string]any{},
	})
}

func (p *DynamoDBProvider) handleTransactWriteItems(body []byte) (*plugin.Response, error) {
	var req struct {
		TransactItems []struct {
			Put            *writeRequest `json:"Put,omitempty"`
			Delete         *writeRequest `json:"Delete,omitempty"`
			Update         *writeRequest `json:"Update,omitempty"`
			ConditionCheck *writeRequest `json:"ConditionCheck,omitempty"`
		} `json:"TransactItems"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		return jsonError("SerializationException", "invalid JSON body", http.StatusBadRequest), nil
	}

	// First pass: read every expression and check every condition.
	updates := make([]*update, len(req.TransactItems))
	reasons := make([]cancellationReason, len(req.TransactItems))
	cancelled := false
	for i, ti := range req.TransactItems {
		reasons[i].Code = "None"
		if w := cmp.Or(ti.Put, ti.Delete, ti.Update, ti.ConditionCheck); w != nil {
			cond, upd, err := w.parse()
			if err != nil {
				return jsonError("ValidationException", err.Error(), http.StatusBadRequest), nil
			}
			updates[i] = upd
			key := w.Key
			if ti.Put != nil {
				key = w.Item
			}
			prior, err := p.store.GetItem(w.TableName, key)
			if errors.Is(err, ErrTableNotFound) {
				return tableNotFoundError(w.TableName), nil
			}
			if err != nil && !errors.Is(err, ErrItemNotFound) {
				return jsonError("ValidationException", err.Error(), http.StatusBadRequest), nil
			}
			if !cond.holds(attributes(prior)) {
				cancelled = true
				reasons[i] = cancellationReason{Code: "ConditionalCheckFailed", Message: errConditionFailed.Error()}
				if w.ReturnValuesOnConditionCheckFailure == "ALL_OLD" {
					reasons[i].Item = attributes(prior)
				}
			}
		}
	}
	if cancelled {
		return transactionCancelled(reasons)
	}

	// Second pass: apply writes.
	for i, ti := range req.TransactItems {
		w := cmp.Or(ti.Put, ti.Delete, ti.Update)
		if w == nil {
			continue
		}
		key, next := w.Key, replaceWith(nil)
		switch {
		case ti.Put != nil:
			key, next = w.Item, replaceWith(w.Item)
		case ti.Update != nil:
			next = p.updater(w.TableName, w.Key, updates[i])
		}
		if prior, _, err := p.write(w.TableName, key, nil, next); err != nil {
			return writeFailed(w.TableName, prior, err, "")
		}
	}

	return jsonResponse(http.StatusOK, map[string]any{})
}

// cancellationReason says why one action of a transaction, or one statement of a
// batch, failed.
type cancellationReason struct {
	Code    string
	Message string `json:",omitempty"`
	Item    Item   `json:",omitempty"`
}

func transactionCancelled(reasons []cancellationReason) (*plugin.Response, error) {
	codes := make([]string, len(reasons))
	for i, r := range reasons {
		codes[i] = r.Code
	}
	message := "Transaction cancelled, please refer cancellation reasons for specific reasons [" + strings.Join(codes, ", ") + "]"
	return jsonResponse(http.StatusBadRequest, map[string]any{
		"__type":              "TransactionCanceledException",
		"Message":             message,
		"message":             message,
		"CancellationReasons": reasons,
	})
}

func (p *DynamoDBProvider) handleTransactGetItems(body []byte) (*plugin.Response, error) {
	var req struct {
		TransactItems []struct {
			Get struct {
				TableName                string            `json:"TableName"`
				Key                      Item              `json:"Key"`
				ProjectionExpression     string            `json:"ProjectionExpression"`
				ExpressionAttributeNames map[string]string `json:"ExpressionAttributeNames"`
			} `json:"Get"`
		} `json:"TransactItems"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		return jsonError("SerializationException", "invalid JSON body", http.StatusBadRequest), nil
	}

	type getResponse struct {
		Item Item `json:"Item,omitempty"`
	}
	responses := make([]getResponse, 0, len(req.TransactItems))
	for _, ti := range req.TransactItems {
		x := newExprParams(ti.Get.ExpressionAttributeNames, nil)
		paths := x.projection(ti.Get.ProjectionExpression)
		if err := x.finish(); err != nil {
			return jsonError("ValidationException", err.Error(), http.StatusBadRequest), nil
		}
		item, err := p.store.GetItem(ti.Get.TableName, ti.Get.Key)
		if err != nil {
			if errors.Is(err, ErrTableNotFound) {
				return tableNotFoundError(ti.Get.TableName), nil
			}
			if errors.Is(err, ErrItemNotFound) {
				responses = append(responses, getResponse{})
				continue
			}
			return jsonError("ValidationException", err.Error(), http.StatusBadRequest), nil
		}
		responses = append(responses, getResponse{Item: project(*item, paths)})
	}

	return jsonResponse(http.StatusOK, map[string]any{"Responses": responses})
}

func (p *DynamoDBProvider) handleUpdateTable(body []byte) (*plugin.Response, error) {
	var req struct {
		TableName           string             `json:"TableName"`
		BillingMode         string             `json:"BillingMode"`
		StreamSpecification *streamSpecRequest `json:"StreamSpecification,omitempty"`

		ProvisionedThroughput     *Throughput `json:"ProvisionedThroughput"`
		DeletionProtectionEnabled *bool       `json:"DeletionProtectionEnabled"`

		AttributeDefinitions        []attributeDefinition `json:"AttributeDefinitions"`
		GlobalSecondaryIndexUpdates []gsiUpdate           `json:"GlobalSecondaryIndexUpdates"`

		ReplicaUpdates            []any `json:"ReplicaUpdates"`
		GlobalTableWitnessUpdates []any `json:"GlobalTableWitnessUpdates"`
		VectorIndexUpdates        []any `json:"VectorIndexUpdates"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		return jsonError("SerializationException", "invalid JSON body", http.StatusBadRequest), nil
	}

	if len(req.ReplicaUpdates)+len(req.GlobalTableWitnessUpdates)+len(req.VectorIndexUpdates) > 0 {
		return jsonError("ValidationException", "DevCloud does not support replicas, witnesses and vector indexes", http.StatusBadRequest), nil
	}
	table, err := p.store.GetTable(req.TableName)
	if err != nil {
		return tableNotFoundError(req.TableName), nil
	}
	indexes, failed := updateIndexes(table, req.GlobalSecondaryIndexUpdates, req.AttributeDefinitions)
	if failed != nil {
		return failed, nil
	}

	// We need to know the resulting stream state after update to synchronize
	// with the streams store outside of the table mutex.
	var (
		enabledNow bool
		disabled   bool
		newARN     string
		newLabel   string
		viewType   string
		priorARN   string
	)

	err = p.store.UpdateTable(req.TableName, func(info *TableInfo) {
		info.GlobalSecondaryIndexes = indexes
		if req.BillingMode != "" {
			info.BillingMode = req.BillingMode
		}
		if info.BillingMode == billingOnDemand {
			info.Throughput = Throughput{}
		} else if req.ProvisionedThroughput != nil {
			info.Throughput = *req.ProvisionedThroughput
		}
		if req.DeletionProtectionEnabled != nil {
			info.DeletionProtection = *req.DeletionProtectionEnabled
		}
		if req.StreamSpecification == nil {
			return
		}
		priorARN = info.LatestStreamArn
		if req.StreamSpecification.StreamEnabled {
			viewType = normalizeStreamViewType(req.StreamSpecification.StreamViewType)
			if !info.StreamSpec.Enabled || info.LatestStreamArn == "" {
				label := time.Now().UTC().Format("2006-01-02T15:04:05.000")
				arn := shared.BuildARNWithAccount("dynamodb", "table",
					info.Name+"/stream/"+label,
					shared.DefaultRegion, shared.DefaultAccountID)
				info.LatestStreamArn = arn
				info.LatestStreamLabel = label
				newARN = arn
				newLabel = label
			}
			info.StreamSpec = StreamSpec{Enabled: true, ViewType: viewType}
			enabledNow = true
		} else {
			if info.StreamSpec.Enabled {
				disabled = true
			}
			info.StreamSpec = StreamSpec{Enabled: false}
		}
	})
	if err != nil {
		if errors.Is(err, ErrTableNotFound) {
			return tableNotFoundError(req.TableName), nil
		}
		return nil, err
	}

	if sstore := dynamodbstreams.GetGlobalStore(); sstore != nil {
		switch {
		case enabledNow && newARN != "":
			_, _ = sstore.CreateStream(newARN, req.TableName, newLabel, viewType)
		case enabledNow && newARN == "":
			// Already had a stream — leave it as-is.
		case disabled && priorARN != "":
			_ = sstore.SetStreamStatus(priorARN, "DISABLED")
		}
	}

	info, _ := p.store.GetTable(req.TableName)
	schema := tableInfoToKeySchema(info)
	desc := buildTableDescription(*info, schema)
	return jsonResponse(http.StatusOK, map[string]any{"TableDescription": desc})
}

// gsiUpdate is one change of a global index. Exactly one field is set.
type gsiUpdate struct {
	Create *gsiRequest
	Update *struct {
		IndexName             string
		ProvisionedThroughput *Throughput
	}
	Delete *struct{ IndexName string }
}

// updateIndexes returns the global indexes of a table after updates. A non-nil
// response is the error to return to the caller.
func updateIndexes(table *TableInfo, updates []gsiUpdate, defs []attributeDefinition) ([]IndexDef, *plugin.Response) {
	indexes := slices.Clone(table.GlobalSecondaryIndexes)
	position := func(name string) int {
		return slices.IndexFunc(indexes, func(idx IndexDef) bool { return idx.IndexName == name })
	}
	invalid := func(format string, args ...any) *plugin.Response {
		return jsonError("ValidationException", fmt.Sprintf(format, args...), http.StatusBadRequest)
	}
	missing := func(name string) *plugin.Response {
		return jsonError("ResourceNotFoundException", "Requested resource not found: index: "+name, http.StatusBadRequest)
	}
	attrTypes := map[string]string{}
	for _, def := range defs {
		attrTypes[def.AttributeName] = def.AttributeType
	}
	changed := 0
	for _, u := range updates {
		if u.Create != nil || u.Delete != nil {
			if changed++; changed > 1 {
				return nil, jsonError("LimitExceededException", "Subscriber limit exceeded: Only 1 online index can be created or deleted simultaneously per table", http.StatusBadRequest)
			}
		}
		switch {
		case u.Create != nil:
			idx := u.Create.definition(attrTypes)
			if idx.IndexName == "" || indexKey(idx, "HASH") == nil {
				return nil, invalid("One or more parameter values were invalid: an index needs an IndexName and a HASH key")
			}
			if len(idx.KeySchema) > 2 || len(idx.KeySchema) == 2 && indexKey(idx, "RANGE") == nil {
				return nil, invalid("DevCloud supports one HASH and one RANGE key for an index")
			}
			if findIndex(table, idx.IndexName) != nil {
				return nil, invalid("Attempting to create an index which already exists")
			}
			for _, key := range idx.KeySchema {
				if key.Type == "" {
					return nil, invalid("One or more parameter values were invalid: Some index key attributes are not defined in AttributeDefinitions. Keys: [%s], AttributeDefinitions: [%s]", key.Name, strings.Join(attrDefNames(defs), ", "))
				}
			}
			indexes = append(indexes, idx)
		case u.Update != nil:
			i := position(u.Update.IndexName)
			if i < 0 {
				return nil, missing(u.Update.IndexName)
			}
			if u.Update.ProvisionedThroughput != nil {
				indexes[i].Throughput = *u.Update.ProvisionedThroughput
			}
		case u.Delete != nil:
			i := position(u.Delete.IndexName)
			if i < 0 {
				return nil, missing(u.Delete.IndexName)
			}
			indexes = slices.Delete(indexes, i, i+1)
		default:
			return nil, invalid("One or more parameter values were invalid: a global secondary index update needs a Create, Update or Delete")
		}
	}
	return indexes, nil
}

// handleContinuousBackups serves the describe and the update operation. They
// answer alike, and only the update carries a specification.
func (p *DynamoDBProvider) handleContinuousBackups(body []byte) (*plugin.Response, error) {
	var req struct {
		TableName     string `json:"TableName"`
		Specification *struct {
			Enabled bool `json:"PointInTimeRecoveryEnabled"`
		} `json:"PointInTimeRecoverySpecification"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		return jsonError("SerializationException", "invalid JSON body", http.StatusBadRequest), nil
	}
	if req.Specification != nil {
		err := p.store.UpdateTable(req.TableName, func(info *TableInfo) {
			info.PointInTimeRecovery = req.Specification.Enabled
		})
		if err != nil && !errors.Is(err, ErrTableNotFound) {
			return nil, err
		}
	}
	info, err := p.store.GetTable(req.TableName)
	if errors.Is(err, ErrTableNotFound) {
		return jsonError("com.amazonaws.dynamodb.v20120810#TableNotFoundException", "Table not found: "+req.TableName, http.StatusBadRequest), nil
	}
	if err != nil {
		return nil, err
	}
	recovery := map[string]any{"PointInTimeRecoveryStatus": "DISABLED"}
	if info.PointInTimeRecovery {
		recovery = map[string]any{"PointInTimeRecoveryStatus": "ENABLED", "RecoveryPeriodInDays": 35}
	}
	return jsonResponse(http.StatusOK, map[string]any{"ContinuousBackupsDescription": map[string]any{
		"ContinuousBackupsStatus":        "ENABLED",
		"PointInTimeRecoveryDescription": recovery,
	}})
}

func (p *DynamoDBProvider) handleDescribeTimeToLive(body []byte) (*plugin.Response, error) {
	var req struct {
		TableName string `json:"TableName"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		return jsonError("SerializationException", "invalid JSON body", http.StatusBadRequest), nil
	}

	if _, err := p.store.GetTable(req.TableName); err != nil {
		if errors.Is(err, ErrTableNotFound) {
			return tableNotFoundError(req.TableName), nil
		}
		return nil, err
	}

	cfg, err := p.store.GetTTLConfig(req.TableName)
	if err != nil {
		return nil, err
	}

	status := "DISABLED"
	if cfg.Enabled {
		status = "ENABLED"
	}
	return jsonResponse(http.StatusOK, map[string]any{
		"TimeToLiveDescription": map[string]any{
			"TimeToLiveStatus": status,
			"AttributeName":    cfg.AttributeName,
		},
	})
}

func (p *DynamoDBProvider) handleUpdateTimeToLive(body []byte) (*plugin.Response, error) {
	var req struct {
		TableName      string `json:"TableName"`
		TimeToLiveSpec struct {
			AttributeName string `json:"AttributeName"`
			Enabled       bool   `json:"Enabled"`
		} `json:"TimeToLiveSpecification"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		return jsonError("SerializationException", "invalid JSON body", http.StatusBadRequest), nil
	}

	if _, err := p.store.GetTable(req.TableName); err != nil {
		if errors.Is(err, ErrTableNotFound) {
			return tableNotFoundError(req.TableName), nil
		}
		return nil, err
	}

	cfg := TTLConfig{
		AttributeName: req.TimeToLiveSpec.AttributeName,
		Enabled:       req.TimeToLiveSpec.Enabled,
	}
	if err := p.store.PutTTLConfig(req.TableName, cfg); err != nil {
		return nil, err
	}

	return jsonResponse(http.StatusOK, map[string]any{
		"TimeToLiveSpecification": map[string]any{
			"AttributeName": cfg.AttributeName,
			"Enabled":       cfg.Enabled,
		},
	})
}

func (p *DynamoDBProvider) handleTagResource(body []byte) (*plugin.Response, error) {
	var req struct {
		ResourceArn string `json:"ResourceArn"`
		Tags        []tag  `json:"Tags"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		return jsonError("SerializationException", "invalid JSON body", http.StatusBadRequest), nil
	}

	if err := p.store.PutTags(req.ResourceArn, tagMap(req.Tags)); err != nil {
		return nil, err
	}

	return jsonResponse(http.StatusOK, map[string]any{})
}

func (p *DynamoDBProvider) handleUntagResource(body []byte) (*plugin.Response, error) {
	var req struct {
		ResourceArn string   `json:"ResourceArn"`
		TagKeys     []string `json:"TagKeys"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		return jsonError("SerializationException", "invalid JSON body", http.StatusBadRequest), nil
	}

	if err := p.store.RemoveTags(req.ResourceArn, req.TagKeys); err != nil {
		return nil, err
	}

	return jsonResponse(http.StatusOK, map[string]any{})
}

func (p *DynamoDBProvider) handleListTagsOfResource(body []byte) (*plugin.Response, error) {
	var req struct {
		ResourceArn string `json:"ResourceArn"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		return jsonError("SerializationException", "invalid JSON body", http.StatusBadRequest), nil
	}

	tags, err := p.store.GetTags(req.ResourceArn)
	if err != nil {
		return nil, err
	}

	tagList := make([]map[string]string, 0, len(tags))
	for k, v := range tags {
		tagList = append(tagList, map[string]string{"Key": k, "Value": v})
	}

	return jsonResponse(http.StatusOK, map[string]any{"Tags": tagList})
}

// --- helpers ---

// attrDefNames returns the attribute names from a slice of attributeDefinition.
func attrDefNames(defs []attributeDefinition) []string {
	names := make([]string, len(defs))
	for i, d := range defs {
		names[i] = d.AttributeName
	}
	return names
}

// buildTableDescription constructs the TableDescription response payload.
func buildTableDescription(info TableInfo, keySchema []keySchemaElement) tableDescriptionResponse {
	desc := tableDescriptionResponse{
		TableName:        info.Name,
		TableStatus:      info.Status,
		TableArn:         info.TableArn,
		KeySchema:        keySchema,
		CreationDateTime: float64(info.CreatedAt.UnixNano()) / float64(time.Second),

		AttributeDefinitions:      attributeDefinitions(info),
		ProvisionedThroughput:     info.Throughput,
		WarmThroughput:            warm(info, info.Throughput),
		DeletionProtectionEnabled: info.DeletionProtection,
	}
	if info.BillingMode == billingOnDemand {
		desc.BillingModeSummary = &billingModeSummary{BillingMode: billingOnDemand}
	}
	for _, index := range info.GlobalSecondaryIndexes {
		d, w := describeIndex(info, index), warm(info, index.Throughput)
		d.IndexStatus, d.ProvisionedThroughput, d.WarmThroughput = "ACTIVE", &index.Throughput, &w
		desc.GlobalSecondaryIndexes = append(desc.GlobalSecondaryIndexes, d)
	}
	for _, index := range info.LocalSecondaryIndexes {
		desc.LocalSecondaryIndexes = append(desc.LocalSecondaryIndexes, describeIndex(info, index))
	}
	if info.StreamSpec.Enabled {
		desc.StreamSpecification = &streamSpecResponse{
			StreamEnabled:  true,
			StreamViewType: info.StreamSpec.ViewType,
		}
	}
	if info.LatestStreamArn != "" {
		desc.LatestStreamArn = info.LatestStreamArn
		desc.LatestStreamLabel = info.LatestStreamLabel
	}
	return desc
}

const billingOnDemand = "PAY_PER_REQUEST"

// warm returns what AWS reports for a new table: the on-demand base rate, or the
// provisioned capacity.
func warm(info TableInfo, t Throughput) warmThroughput {
	if info.BillingMode == billingOnDemand {
		t = Throughput{ReadCapacityUnits: 12000, WriteCapacityUnits: 4000}
	}
	return warmThroughput{t.ReadCapacityUnits, t.WriteCapacityUnits, "ACTIVE"}
}

func describeIndex(info TableInfo, index IndexDef) indexDescription {
	d := indexDescription{
		IndexName:  index.IndexName,
		IndexArn:   info.TableArn + "/index/" + index.IndexName,
		Projection: projection{index.ProjectionType, index.NonKeyAttributes},
	}
	for _, key := range index.KeySchema {
		d.KeySchema = append(d.KeySchema, keySchemaElement{key.Name, key.KeyType})
	}
	return d
}

// attributeDefinitions lists the key attributes of the table and its indexes,
// the only ones a definition may name.
func attributeDefinitions(info TableInfo) []attributeDefinition {
	keys := []KeyDef{info.PartitionKey}
	if info.SortKey != nil {
		keys = append(keys, *info.SortKey)
	}
	for _, index := range slices.Concat(info.GlobalSecondaryIndexes, info.LocalSecondaryIndexes) {
		keys = append(keys, index.KeySchema...)
	}
	var defs []attributeDefinition
	for _, key := range keys {
		if def := (attributeDefinition{key.Name, key.Type}); !slices.Contains(defs, def) {
			defs = append(defs, def)
		}
	}
	return defs
}

// tableInfoToKeySchema converts a TableInfo back into a KeySchema slice.
func tableInfoToKeySchema(info *TableInfo) []keySchemaElement {
	ks := []keySchemaElement{
		{AttributeName: info.PartitionKey.Name, KeyType: "HASH"},
	}
	if info.SortKey != nil {
		ks = append(ks, keySchemaElement{AttributeName: info.SortKey.Name, KeyType: "RANGE"})
	}
	return ks
}

// tableNotFoundError returns a DynamoDB ResourceNotFoundException response.
func tableNotFoundError(tableName string) *plugin.Response {
	return jsonError(
		"com.amazonaws.dynamodb.v20120810#ResourceNotFoundException",
		fmt.Sprintf("requested resource not found: table: %s not found", tableName),
		http.StatusBadRequest,
	)
}

// jsonError builds a JSON error response compatible with DynamoDB's error format.
func jsonError(errType, message string, status int) *plugin.Response {
	body, _ := json.Marshal(map[string]string{
		"__type":  errType,
		"message": message,
	})
	return &plugin.Response{
		StatusCode:  status,
		ContentType: "application/x-amz-json-1.0",
		Body:        body,
	}
}

// jsonResponse marshals v and returns a 200 JSON response.
func jsonResponse(status int, v any) (*plugin.Response, error) {
	body, err := json.Marshal(v)
	if err != nil {
		return nil, fmt.Errorf("marshal response: %w", err)
	}
	return &plugin.Response{
		StatusCode:  status,
		ContentType: "application/x-amz-json-1.0",
		Body:        body,
	}, nil
}

func init() {
	plugin.DefaultRegistry.Register("dynamodb", func() plugin.ServicePlugin {
		return &DynamoDBProvider{}
	})
}
