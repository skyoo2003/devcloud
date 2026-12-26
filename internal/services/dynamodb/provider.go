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
		"DescribeTable", "ListTables", "DescribeTimeToLive", "ListTagsOfResource":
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
		return p.allOrNothing((*DynamoDBProvider).handleTransactWriteItems, body)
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
		return p.allOrNothing((*DynamoDBProvider).handleExecuteTransaction, body)
	case "EnableKinesisStreamingDestination":
		return p.handleEnableKinesisStreamingDestination(body)
	case "DisableKinesisStreamingDestination":
		return p.handleDisableKinesisStreamingDestination(body)
	case "ExportTableToPointInTime":
		return p.handleExportTableToPointInTime(body)
	case "ImportTable":
		return p.handleImportTable(body)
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
		info.GlobalSecondaryIndexes = append(info.GlobalSecondaryIndexes, idx)
	}
	for _, l := range req.LocalSecondaryIndexes {
		idx := IndexDef{
			IndexName:      l.IndexName,
			ProjectionType: l.Projection.ProjectionType,

			NonKeyAttributes: l.Projection.NonKeyAttributes,
		}
		for _, ks := range l.KeySchema {
			idx.KeySchema = append(idx.KeySchema, KeyDef{
				Name:    ks.AttributeName,
				Type:    attrTypes[ks.AttributeName],
				KeyType: ks.KeyType,
			})
		}
		info.LocalSecondaryIndexes = append(info.LocalSecondaryIndexes, idx)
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
// succeeds. The caller must hold p.mu.
func (p *DynamoDBProvider) allOrNothing(handle func(*DynamoDBProvider, []byte) (*plugin.Response, error), body []byte) (*plugin.Response, error) {
	var resp *plugin.Response
	err := p.store.Atomically(func(tx *DynamoStore) error {
		var err error
		resp, err = handle(&DynamoDBProvider{store: tx}, body)
		if err == nil && resp.StatusCode != http.StatusOK {
			return errTransactionFailed
		}
		return err
	})
	if err != nil && !errors.Is(err, errTransactionFailed) {
		return nil, err
	}
	return resp, nil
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
	out := map[string]any{"__type": "ConditionalCheckFailedException", "message": "The conditional request failed"}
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

	// Look up the previous item so we can (a) evaluate conditions and (b)
	// decide whether the stream event is INSERT or MODIFY.
	prior, err := p.store.GetItem(req.TableName, req.Item)
	if err != nil && !errors.Is(err, ErrItemNotFound) {
		if errors.Is(err, ErrTableNotFound) {
			return tableNotFoundError(req.TableName), nil
		}
		return jsonError("ValidationException", err.Error(), http.StatusBadRequest), nil
	}

	if !cond.holds(attributes(prior)) {
		return conditionFailed(prior, req.ReturnValuesOnConditionCheckFailure)
	}

	if err := p.store.PutItem(req.TableName, req.Item); err != nil {
		if errors.Is(err, ErrTableNotFound) {
			return tableNotFoundError(req.TableName), nil
		}
		return jsonError("ValidationException", err.Error(), http.StatusBadRequest), nil
	}

	p.publishPut(req.TableName, req.Item, prior)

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

	// Fetch the existing item for conditional evaluation and stream publish.
	prior, fetchErr := p.store.GetItem(req.TableName, req.Key)
	if fetchErr != nil {
		if errors.Is(fetchErr, ErrTableNotFound) {
			return tableNotFoundError(req.TableName), nil
		}
		if !errors.Is(fetchErr, ErrItemNotFound) {
			return jsonError("ValidationException", fetchErr.Error(), http.StatusBadRequest), nil
		}
	}

	if !cond.holds(attributes(prior)) {
		return conditionFailed(prior, req.ReturnValuesOnConditionCheckFailure)
	}

	if err := p.store.DeleteItem(req.TableName, req.Key); err != nil {
		if errors.Is(err, ErrTableNotFound) {
			return tableNotFoundError(req.TableName), nil
		}
		if errors.Is(err, ErrItemNotFound) {
			return jsonResponse(http.StatusOK, map[string]any{})
		}
		return jsonError("ValidationException", err.Error(), http.StatusBadRequest), nil
	}

	if prior != nil {
		p.publishDelete(req.TableName, *prior)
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

	prior, err := p.store.GetItem(req.TableName, req.Key)
	if err != nil && !errors.Is(err, ErrItemNotFound) {
		if errors.Is(err, ErrTableNotFound) {
			return tableNotFoundError(req.TableName), nil
		}
		return jsonError("ValidationException", err.Error(), http.StatusBadRequest), nil
	}
	if !cond.holds(attributes(prior)) {
		return conditionFailed(prior, req.ReturnValuesOnConditionCheckFailure)
	}

	item, err := p.applyUpdate(req.TableName, req.Key, prior, upd)
	if err != nil {
		return jsonError("ValidationException", err.Error(), http.StatusBadRequest), nil
	}
	if err := p.store.PutItem(req.TableName, item); err != nil {
		return jsonError("ValidationException", err.Error(), http.StatusBadRequest), nil
	}

	p.publishPut(req.TableName, item, prior)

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
				// Capture prior state for stream emission.
				prior, getErr := p.store.GetItem(tableName, r.PutRequest.Item)
				if getErr != nil && !errors.Is(getErr, ErrItemNotFound) && !errors.Is(getErr, ErrTableNotFound) {
					// Proceed; stream publish is best-effort.
					prior = nil
				}
				if err := p.store.PutItem(tableName, r.PutRequest.Item); err != nil {
					if errors.Is(err, ErrTableNotFound) {
						return tableNotFoundError(tableName), nil
					}
					return jsonError("ValidationException", err.Error(), http.StatusBadRequest), nil
				}
				p.publishPut(tableName, r.PutRequest.Item, prior)
			}
			if r.DeleteRequest != nil {
				prior, getErr := p.store.GetItem(tableName, r.DeleteRequest.Key)
				if getErr != nil && !errors.Is(getErr, ErrItemNotFound) && !errors.Is(getErr, ErrTableNotFound) {
					prior = nil
				}
				if err := p.store.DeleteItem(tableName, r.DeleteRequest.Key); err != nil {
					if errors.Is(err, ErrTableNotFound) {
						return tableNotFoundError(tableName), nil
					}
					// Ignore ErrItemNotFound for batch deletes.
					if !errors.Is(err, ErrItemNotFound) {
						return jsonError("ValidationException", err.Error(), http.StatusBadRequest), nil
					}
				}
				if prior != nil {
					p.publishDelete(tableName, *prior)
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
	type cancellationReason struct {
		Code    string
		Message string `json:",omitempty"`
		Item    Item   `json:",omitempty"`
	}
	updates := make([]*update, len(req.TransactItems))
	reasons := make([]cancellationReason, len(req.TransactItems))
	codes := make([]string, len(req.TransactItems))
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
				reasons[i] = cancellationReason{Code: "ConditionalCheckFailed", Message: "The conditional request failed"}
				if w.ReturnValuesOnConditionCheckFailure == "ALL_OLD" {
					reasons[i].Item = attributes(prior)
				}
			}
		}
		codes[i] = reasons[i].Code
	}
	if cancelled {
		message := "Transaction cancelled, please refer cancellation reasons for specific reasons [" + strings.Join(codes, ", ") + "]"
		return jsonResponse(http.StatusBadRequest, map[string]any{
			"__type":              "TransactionCanceledException",
			"Message":             message,
			"message":             message,
			"CancellationReasons": reasons,
		})
	}

	// Second pass: apply writes.
	for i, ti := range req.TransactItems {
		if ti.Put != nil {
			if err := p.store.PutItem(ti.Put.TableName, ti.Put.Item); err != nil {
				return jsonError("ValidationException", err.Error(), http.StatusBadRequest), nil
			}
		}
		if ti.Delete != nil {
			if err := p.store.DeleteItem(ti.Delete.TableName, ti.Delete.Key); err != nil && !errors.Is(err, ErrItemNotFound) {
				return jsonError("ValidationException", err.Error(), http.StatusBadRequest), nil
			}
		}
		if ti.Update != nil {
			prior, err := p.store.GetItem(ti.Update.TableName, ti.Update.Key)
			if err != nil && !errors.Is(err, ErrItemNotFound) {
				return jsonError("ValidationException", err.Error(), http.StatusBadRequest), nil
			}
			item, err := p.applyUpdate(ti.Update.TableName, ti.Update.Key, prior, updates[i])
			if err != nil {
				return jsonError("ValidationException", err.Error(), http.StatusBadRequest), nil
			}
			if err := p.store.PutItem(ti.Update.TableName, item); err != nil {
				return jsonError("ValidationException", err.Error(), http.StatusBadRequest), nil
			}
		}
	}

	return jsonResponse(http.StatusOK, map[string]any{})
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
	}
	if err := json.Unmarshal(body, &req); err != nil {
		return jsonError("SerializationException", "invalid JSON body", http.StatusBadRequest), nil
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

	err := p.store.UpdateTable(req.TableName, func(info *TableInfo) {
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
