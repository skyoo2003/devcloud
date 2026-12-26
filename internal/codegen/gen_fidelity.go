// SPDX-License-Identifier: Apache-2.0

// internal/codegen/gen_fidelity.go
package codegen

import (
	"fmt"
	"go/format"
	"slices"
	"sort"
)

// FidelityData drives fidelity_manifest.go.tmpl: every service DevCloud
// registers, with each of its operations labelled by tier.
type FidelityData struct {
	Services []FidelityServiceData
}

// FidelityServiceData is one service's classified operations.
type FidelityServiceData struct {
	ServiceID string
	// Protocol is the service's wire protocol. It is what decides whether the
	// CRUD engine can serve the service at all, so it is published rather than
	// inferred: "registered" and "engine-served" are different numbers, and
	// only this field lets a reader tell them apart.
	Protocol    string
	ModelBacked bool
	// EngineWired mirrors ProviderScan.EngineWired: does this provider hand
	// unimplemented operations to the CRUD engine? Published because the CRUD
	// registry is model-derived and so holds operations for providers the
	// engine is never reached from; without this, "registered in the engine"
	// reads as "served", which is the overstatement the manifest exists to
	// prevent.
	EngineWired bool
	Ops         []FidelityOpData
	// ClientVerified are the hand-verified operations a passing test called with
	// a real AWS client.
	ClientVerified []string
}

// FidelityOpData is one operation and the template constant naming its tier.
type FidelityOpData struct {
	Name string
	// TierConst is the suffix of the generated Tier constant: HandVerified,
	// FixedResponse, AutoCRUD or Unimplemented.
	TierConst string
}

// BuildFidelityData joins the three inputs that decide an operation's tier.
//
// The universe of a service is its model's operations *union* what the provider
// actually serves: a provider may implement an operation the in-tree model does
// not declare (bedrock serves InvokeModel, which AWS models under
// bedrock-runtime), and dropping it would hide a served operation.
//
// Precedence is hand-verified > auto-crud > unimplemented, mirroring the runtime:
// the CRUD engine is reached only when a provider's dispatch falls through, so a
// hand-written implementation always wins. See docs/crud-engine.md.
//
// Registry membership alone does not earn the auto-crud label. It says an
// operation is *classifiable*, while the engine is reached at runtime only for
// providers that return plugin.ErrUnhandledOp — so an unwired provider's
// CRUD-shaped operations are refused, and calling them auto-crud would publish
// coverage the binary does not serve.
func BuildFidelityData(
	modelOps map[string][]string,
	protocols map[string]string,
	providers map[string]ProviderScan,
	autoCRUD []CRUDServiceData,
	clientCalls map[string][]string,
) FidelityData {
	crudOps := make(map[string]map[string]bool, len(autoCRUD))
	for _, svc := range autoCRUD {
		ops := make(map[string]bool, len(svc.Ops))
		for _, op := range svc.Ops {
			// The registry also carries REST-bound operations the verb
			// prefixes cannot classify, so their routes can outrank a broader
			// sibling's (see classifyOps). They hold an empty Verb, the engine
			// declines them, and the manifest must not count them as served.
			if op.Verb == "" {
				continue
			}
			ops[op.Op] = true
		}
		crudOps[svc.ServiceID] = ops
	}

	data := FidelityData{}
	for _, serviceID := range sortedKeys(providers) {
		provider := providers[serviceID]

		// Every classified operation is reachable through the gateway. Providers
		// that return ErrUnhandledOp take the original path; legacy providers
		// that return an AWS-shaped NotImplemented/UnsupportedOperation response
		// are retried by the gateway only when this registry classifies the
		// operation. This preserves honest failures for non-CRUD operations while
		// making the generic CRUD contract independent of provider boilerplate.
		served := crudOps[serviceID]

		hand := make(map[string]bool, len(provider.Operations))
		universe := make(map[string]bool)
		for _, op := range provider.Operations {
			hand[op] = true
			universe[op] = true
		}
		declared := make(map[string]bool, len(modelOps[serviceID]))
		for _, op := range modelOps[serviceID] {
			declared[op] = true
			universe[op] = true
		}
		// A dispatch literal too short to be told from an HTTP verb by shape is
		// an operation when, and only when, the model declares it.
		// resourcegroups implements Tag and Untag in one switch and only Untag
		// was long enough to be scanned, so the manifest called implemented code
		// unimplemented. The model is asked here rather than in the scanner
		// because this is where the model already is — the scan reads Go source,
		// not Smithy.
		for _, op := range provider.ShortOperations {
			if declared[op] {
				hand[op] = true
			}
		}
		for op := range crudOps[serviceID] {
			universe[op] = true
		}

		names := make([]string, 0, len(universe))
		for op := range universe {
			names = append(names, op)
		}
		sort.Strings(names)

		var verified []string
		ops := make([]FidelityOpData, 0, len(names))
		for _, name := range names {
			tier := tierFor(name, hand, provider.FixedOperations, served)
			ops = append(ops, FidelityOpData{Name: name, TierConst: tier})
			if tier == "HandVerified" && slices.Contains(clientCalls[serviceID], name) {
				verified = append(verified, name)
			}
		}

		data.Services = append(data.Services, FidelityServiceData{
			ServiceID:   serviceID,
			Protocol:    protocols[serviceID],
			ModelBacked: len(modelOps[serviceID]) > 0,
			EngineWired: provider.EngineWired,
			Ops:         ops,

			ClientVerified: verified,
		})
	}
	return data
}

// tierFor labels one operation. served holds the engine-servable operations of
// an engine-wired provider, and is empty for a provider the engine never
// reaches — so an unwired service can only produce hand-verified or
// unimplemented, never auto-crud.
func tierFor(op string, hand, fixed, served map[string]bool) string {
	switch {
	case hand[op] && fixed[op]:
		return "FixedResponse"
	case hand[op]:
		return "HandVerified"
	case served[op]:
		return "AutoCRUD"
	default:
		return "Unimplemented"
	}
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// GenerateFidelityManifest renders the single aggregate manifest file.
func (g *Generator) GenerateFidelityManifest(data FidelityData) (string, error) {
	rendered, err := g.renderTemplate("fidelity_manifest.go.tmpl", data)
	if err != nil {
		return "", err
	}
	formatted, err := format.Source([]byte(rendered))
	if err != nil {
		return "", fmt.Errorf("gofmt fidelity_manifest.go: %w", err)
	}
	return string(formatted), nil
}
