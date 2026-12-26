// SPDX-License-Identifier: Apache-2.0

package codegen

import (
	"go/ast"
	"go/token"
)

// statelessOps are operations that need no stored state to do their work: they
// check or compute something from the request, or issue credentials, which
// DevCloud accepts without a lookup. The scan below cannot tell them from stubs,
// so they are listed by hand after reading the handler.
var statelessOps = map[string][]string{
	"backup":         {"GetBackupPlanFromJSON"},
	"cloudformation": {"ValidateTemplate"},
	"eksauth":        {"AssumeRoleForPodIdentity"},
	"eventbridge":    {"TestEventPattern"},
	"scheduler":      {"ValidateScheduleExpression"},
	"secretsmanager": {"GetRandomPassword"},
	"sfn":            {"ValidateStateMachineDefinition"},
	"sts": {
		"AssumeRole", "AssumeRoleWithSAML", "AssumeRoleWithWebIdentity", "AssumeRoot",
		"GetAccessKeyInfo", "GetFederationToken", "GetSessionToken",
	},
}

// stubOps returns the operations a provider type answers without using its own
// state, such as
//
//	case "CreateIndex":
//		return shared.JSONResponse(http.StatusOK, map[string]any{})
//
// or a handler that only copies its input into the answer. An operation with
// several clauses is a stub only when all of them are. Where the source leaves
// doubt the operation is not reported, so the set can be too small.
func (p packageScan) stubOps(serviceID, recvType string) map[string]bool {
	stubs := make(map[string]bool)
	real := make(map[string]bool)
	for _, fn := range p.dispatchMethods(recvType) {
		ast.Inspect(fn.Body, func(n ast.Node) bool {
			sw, ok := n.(*ast.SwitchStmt)
			if !ok || sw.Tag == nil {
				return true
			}
			for _, stmt := range sw.Body.List {
				clause := stmt.(*ast.CaseClause)
				scan := stateScan{pkg: p, recvType: recvType, visited: make(map[ast.Node]bool)}
				ops := stubs
				if !returns(clause.Body) || scan.usesState(fn, clause) {
					ops = real
				}
				for _, expr := range clause.List {
					if lit, ok := stringLiteral(expr); ok {
						ops[lit] = true
					}
				}
			}
			return true
		})
	}
	for op := range real {
		delete(stubs, op)
	}
	for _, op := range statelessOps[serviceID] {
		delete(stubs, op)
	}
	return stubs
}

// returns reports whether a clause ends the request itself instead of leaving it
// to code after the switch.
func returns(body []ast.Stmt) bool {
	if len(body) == 0 {
		return false
	}
	_, ok := body[len(body)-1].(*ast.ReturnStmt)
	return ok
}

// stateScan looks for uses of a provider's state: its receiver, or a package
// variable. It follows calls to methods and functions of the package, and local
// variables back to what they were assigned.
type stateScan struct {
	pkg      packageScan
	recvType string
	visited  map[ast.Node]bool
}

func (s stateScan) usesState(fn *ast.FuncDecl, node ast.Node) bool {
	if s.visited[node] {
		return false
	}
	s.visited[node] = true

	found := false
	ast.Inspect(node, func(n ast.Node) bool {
		if found {
			return false
		}
		switch n := n.(type) {
		case *ast.CallExpr:
			switch fun := n.Fun.(type) {
			case *ast.SelectorExpr:
				ident, ok := fun.X.(*ast.Ident)
				if !ok || ident.Name != receiverName(fn) {
					return true
				}
				method := s.pkg.methods[s.recvType][fun.Sel.Name]
				if method == nil || method.Body == nil || s.usesState(method, method.Body) {
					found = true
				}
				for _, arg := range n.Args {
					found = found || s.usesState(fn, arg)
				}
				return false
			case *ast.Ident:
				if called := s.pkg.funcs[fun.Name]; called != nil && called.Body != nil {
					found = s.usesState(called, called.Body)
				}
			}
		case *ast.SelectorExpr:
			// Only X can name a variable; Sel is a field or a package member.
			found = s.usesState(fn, n.X)
			return false
		case *ast.KeyValueExpr:
			if _, ok := n.Key.(*ast.Ident); ok {
				found = s.usesState(fn, n.Value)
				return false
			}
		case *ast.Ident:
			found = s.identUsesState(fn, node, n)
		}
		return !found
	})
	return found
}

func (s stateScan) identUsesState(fn *ast.FuncDecl, within ast.Node, ident *ast.Ident) bool {
	if ident.Name == "_" {
		return false
	}
	if ident.Name == receiverName(fn) {
		return true
	}
	if ident.Obj == nil || ident.Obj.Kind != ast.Var || !contains(fn, ident.Obj.Pos()) {
		return s.pkg.vars[ident.Name]
	}
	if contains(within, ident.Obj.Pos()) {
		return false
	}
	// A local variable from before the clause holds state if it was given any.
	uses := false
	ast.Inspect(fn.Body, func(n ast.Node) bool {
		assign, ok := n.(*ast.AssignStmt)
		if !ok || uses {
			return !uses
		}
		for _, lhs := range assign.Lhs {
			if target, ok := lhs.(*ast.Ident); ok && target.Obj == ident.Obj {
				for _, rhs := range assign.Rhs {
					uses = uses || s.usesState(fn, rhs)
				}
			}
		}
		return !uses
	})
	return uses
}

func contains(node ast.Node, pos token.Pos) bool {
	return node.Pos() <= pos && pos < node.End()
}
