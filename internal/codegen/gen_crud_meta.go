// SPDX-License-Identifier: Apache-2.0

package codegen

import (
	"fmt"
	"go/format"
	"strings"

	"github.com/skyoo2003/devcloud/internal/codegen/ir"
)

// CRUDRegistryData drives crud_registry.go.tmpl: one file registering every
// service's CRUD-shaped operations with the fallback engine.
type CRUDRegistryData struct {
	Services []CRUDServiceData
}

// CRUDServiceData is one service's classified operations.
type CRUDServiceData struct {
	ServiceID string
	Ops       []crudOpData
}

type crudOpData struct {
	Op       string
	Verb     string
	Resource string
	ListKey  string
	ItemKey  string
	// Method and URI are the operation's REST binding, empty for a protocol
	// that has none. rest-json names its operation in the method and path
	// rather than in a header, so this pair is what lets the engine get back
	// from a request to an operation name.
	Method string
	URI    string
}

// verbPrefixes maps operation-name prefixes to canonical CRUD verbs, longest and
// most specific first. Only high-confidence CRUD shapes are classified; anything
// else is left unclassified so the engine returns an honest "unknown action".
var verbPrefixes = []struct{ prefix, verb string }{
	{"BatchDisassociate", "Relate"},
	{"BatchDeprovision", "Delete"},
	{"BatchAssociate", "Relate"},
	{"BatchProvision", "Create"},
	{"BatchDescribe", "List"},
	{"BatchDisable", "Toggle"},
	{"BatchReplace", "Update"},
	{"BatchSuspend", "Toggle"},
	{"Disassociate", "Relate"},
	{"BatchAttach", "Relate"},
	{"BatchCreate", "Create"},
	{"BatchDelete", "Delete"},
	{"BatchDetach", "Relate"},
	{"BatchEnable", "Toggle"},
	{"BatchLookup", "List"},
	{"BatchModify", "Update"},
	{"BatchReboot", "Toggle"},
	{"BatchRemove", "Relate"},
	{"BatchResume", "Toggle"},
	{"BatchUpdate", "Update"},
	{"Deprovision", "Delete"},
	{"BatchApply", "Update"},
	{"BatchReset", "Toggle"},
	{"BatchStart", "Toggle"},
	{"BatchWrite", "Update"},
	{"Deactivate", "Toggle"},
	{"Deregister", "Delete"},
	{"Disconnect", "Relate"},
	{"Initialize", "Create"},
	{"Switchover", "Toggle"},
	{"Associate", "Relate"},
	{"Authorize", "Relate"},
	{"BatchRead", "Get"},
	{"Deprecate", "Toggle"},
	{"Provision", "Create"},
	{"Terminate", "Delete"},
	{"Unarchive", "Toggle"},
	{"Activate", "Toggle"},
	{"Allocate", "Create"},
	{"BatchAdd", "Relate"},
	{"BatchGet", "List"},
	{"BatchPut", "Update"},
	{"Complete", "Toggle"},
	{"Describe", "Get"},
	{"Failover", "Toggle"},
	{"Generate", "Create"},
	{"Initiate", "Create"},
	{"Purchase", "Create"},
	{"Register", "Create"},
	{"Retrieve", "Get"},
	{"Schedule", "Create"},
	{"Transfer", "Relate"},
	{"Unassign", "Relate"},
	{"Archive", "Toggle"},
	{"Confirm", "Toggle"},
	{"Connect", "Relate"},
	{"Disable", "Toggle"},
	{"Publish", "Create"},
	{"Release", "Delete"},
	{"Replace", "Update"},
	{"Request", "Create"},
	{"Restart", "Toggle"},
	{"Restore", "Create"},
	{"Suspend", "Toggle"},
	{"Unpause", "Toggle"},
	{"Upgrade", "Update"},
	{"Accept", "Toggle"},
	{"Assign", "Relate"},
	{"Assume", "Create"},
	{"Attach", "Relate"},
	{"Cancel", "Toggle"},
	{"Create", "Create"},
	{"Delete", "Delete"},
	{"Detach", "Relate"},
	{"Enable", "Toggle"},
	{"Invite", "Create"},
	{"Lookup", "List"},
	{"Modify", "Update"},
	{"Notify", "Toggle"},
	{"Reboot", "Toggle"},
	{"Reject", "Toggle"},
	{"Remove", "Relate"},
	{"Repeat", "Toggle"},
	{"Resume", "Toggle"},
	{"Resync", "Toggle"},
	{"Revoke", "Relate"},
	{"Rotate", "Toggle"},
	{"Search", "List"},
	{"Select", "Get"},
	{"Submit", "Create"},
	{"Unlink", "Relate"},
	{"Unlock", "Toggle"},
	{"Update", "Update"},
	{"Verify", "Toggle"},
	{"Abort", "Toggle"},
	{"Apply", "Update"},
	{"Clone", "Create"},
	{"Pause", "Toggle"},
	{"Purge", "Delete"},
	{"Query", "List"},
	{"Reset", "Toggle"},
	{"Retry", "Toggle"},
	{"Start", "Toggle"},
	{"Untag", "Untag"},
	{"Copy", "Create"},
	{"Link", "Relate"},
	{"List", "List"},
	{"Lock", "Toggle"},
	{"Scan", "List"},
	{"Stop", "Toggle"},
	{"Sync", "Toggle"},
	{"Add", "Relate"},
	{"Get", "Get"},
	{"Put", "Update"},
	{"Set", "Update"},
	{"Tag", "Tag"},
}

func canonicalVerb(op string) (verb, resource string) {
	for _, vp := range verbPrefixes {
		if strings.HasPrefix(op, vp.prefix) && len(op) > len(vp.prefix) {
			return vp.verb, singularize(strings.TrimPrefix(op, vp.prefix))
		}
	}
	return "", ""
}

// singularize converts a resource noun to a stable singular key so that, e.g.,
// CreateDatabase and ListDatabases share the same store bucket.
func singularize(s string) string {
	switch {
	case strings.HasSuffix(s, "ies"):
		return s[:len(s)-3] + "y"
	case strings.HasSuffix(s, "sses"), strings.HasSuffix(s, "xes"), strings.HasSuffix(s, "zes"):
		return s[:len(s)-2]
	case strings.HasSuffix(s, "ss"):
		return s
	case strings.HasSuffix(s, "s"):
		return s[:len(s)-1]
	default:
		return s
	}
}

// outputKeys finds the output member holding a collection (list key) and the one
// wrapping a single resource structure (item key).
func outputKeys(model *ir.Model, op ir.Operation) (listKey, itemKey string) {
	out := model.Shapes[op.OutputName]
	if out == nil {
		return "", ""
	}
	for _, mem := range out.Members {
		target := model.Shapes[mem.TargetName]
		if target == nil {
			continue
		}
		switch target.Type {
		case ir.ShapeList:
			if listKey == "" {
				listKey = mem.Name
			}
		case ir.ShapeStructure:
			if itemKey == "" {
				itemKey = mem.Name
			}
		}
	}
	return listKey, itemKey
}

// unservedOps look CRUD-shaped but represent specialized workflow execution, identity
// integrations, or provider contract tests that must decline rather than fabricate
// generic store records.
var unservedOps = map[string]bool{
	"ConfigureHealthCheck":                true,
	"AssociateAccessGrantsIdentityCenter": true,
	"StartBlueprintRun":                   true,
	"StartMessageMoveTask":                true,
	// Step Functions, which has no executor.
	"StartExecution":      true,
	"StartSyncExecution":  true,
	"StopExecution":       true,
	"GetExecutionHistory": true,
	"GetActivityTask":     true,
	"DescribeMapRun":      true,
	"UpdateMapRun":        true,
}

// classifyOps returns the CRUD metadata for every classifiable operation, in the
// model's (already sorted) order for reproducible output.
func classifyOps(model *ir.Model) []crudOpData {
	var ops []crudOpData
	for _, op := range model.Operations {
		verb, resource := canonicalVerb(op.Name)
		if unservedOps[op.Name] {
			verb = ""
		}
		if verb == "" || resource == "" {
			// A REST-bound operation the verb prefixes cannot classify is
			// still recorded, with an empty Verb and no resource. It is not
			// servable, and crud.Handle declines it on the Verb check it
			// already makes — but its route has to be in the table, because
			// httproute.Match answers with the most specific route it holds
			// and an absent route cannot outrank a broader sibling. Without
			// this, chime's AssociatePhoneNumberWithUser
			// (POST /accounts/{}/users/{}?operation=associate-phone-number)
			// is answered by UpdateUser at the same path without the query
			// constraint, and workspaces-web's Associate* paths are swallowed
			// by UpdatePortal's greedy {portalArn+}. Both are fabricated
			// successes, the one thing docs/coverage.md calls absolute.
			if op.HTTPUri == "" {
				continue
			}
			ops = append(ops, crudOpData{
				Op:     op.Name,
				Method: op.HTTPMethod,
				URI:    op.HTTPUri,
			})
			continue
		}
		listKey, itemKey := outputKeys(model, op)
		ops = append(ops, crudOpData{
			Op:       op.Name,
			Verb:     verb,
			Resource: resource,
			ListKey:  listKey,
			ItemKey:  itemKey,
			Method:   op.HTTPMethod,
			URI:      op.HTTPUri,
		})
	}
	return ops
}

// engineServable reports whether the engine can serve a service's protocol.
//
// The JSON protocols carry the operation name in X-Amz-Target. rest-json and
// rest-xml do not, but every one of their operations is bound to a method and
// URI template, and internal/shared/httproute turns that pair back into an
// operation name — so the engine can classify them too. rest-xml was excluded
// on the assumption that it had no modelled path; it has one, and all 97 of
// s3-control's operations carry it.
//
// query has no modelled path at all, so it registers no route; the engine
// matches it by the Action field of the form body instead. It is admitted here
// because that is a place the operation name genuinely is, not a guess.
//
// ec2-query is form-encoded like query and admitted here so that EC2's
// unhandled operations can fall back to the CRUD engine.
//
// This is deliberately the same question crud.Servable answers at runtime. The
// two must agree: a protocol classified here but refused there registers
// operations nothing can reach, and the fidelity manifest would call them
// auto-crud.
func engineServable(protocol string) bool {
	return strings.HasPrefix(protocol, "json") ||
		protocol == "rest-json" || protocol == "rest-xml" || protocol == "query" ||
		protocol == "ec2-query" || protocol == "rpcv2-cbor"
}

// ServiceCRUDData classifies an engine-servable model's CRUD operations. It
// returns (data, false) when the service's protocol cannot be served or the
// model has no CRUD-shaped operation at all.
func ServiceCRUDData(model *ir.Model) (CRUDServiceData, bool) {
	if !engineServable(model.Protocol) {
		return CRUDServiceData{}, false
	}
	ops := classifyOps(model)
	// At least one *classified* operation, not merely one entry: classifyOps
	// also returns route-only entries with an empty Verb, and those exist to
	// stop a classified route from answering for a path it does not model. A
	// service that classifies nothing has no such route to outrank, so
	// registering its paths would claim routes the engine cannot serve —
	// which is rds-data, and is what crud.RegisterRoutes is for instead.
	classified := false
	for _, op := range ops {
		if op.Verb != "" {
			classified = true
			break
		}
	}
	if !classified {
		return CRUDServiceData{}, false
	}
	return CRUDServiceData{ServiceID: model.ServiceID, Ops: ops}, true
}

// GenerateCRUDRegistry renders the single aggregate registry file. Services are
// registered from one init() so registration does not depend on any individual
// generated package being imported.
func (g *Generator) GenerateCRUDRegistry(services []CRUDServiceData) (string, error) {
	rendered, err := g.renderTemplate("crud_registry.go.tmpl", CRUDRegistryData{Services: services})
	if err != nil {
		return "", err
	}
	formatted, err := format.Source([]byte(rendered))
	if err != nil {
		return "", fmt.Errorf("gofmt crud_registry.go: %w", err)
	}
	return string(formatted), nil
}
