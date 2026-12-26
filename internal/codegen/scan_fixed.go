// SPDX-License-Identifier: Apache-2.0

package codegen

import "go/ast"

// fixedOps returns the operations a provider type answers without looking at the
// request or at its own state, such as
//
//	case "CreateIndex":
//		return shared.JSONResponse(http.StatusOK, map[string]any{})
//
// An operation with several clauses is fixed only when all of them are. Where the
// source leaves doubt the operation is not reported, so the set can be too small.
func (p packageScan) fixedOps(recvType string) map[string]bool {
	fixed := make(map[string]bool)
	real := make(map[string]bool)
	for _, fn := range p.dispatchMethods(recvType) {
		ast.Inspect(fn.Body, func(n ast.Node) bool {
			sw, ok := n.(*ast.SwitchStmt)
			if !ok || sw.Tag == nil {
				return true
			}
			for _, stmt := range sw.Body.List {
				clause := stmt.(*ast.CaseClause)
				ops := fixed
				if !returns(clause.Body) || p.readsInput(recvType, fn, clause.Body, map[string]bool{}) {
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
		delete(fixed, op)
	}
	return fixed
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

// readsInput reports whether statements of fn use a variable from outside those
// statements: a parameter, the receiver, a local or a package variable. It follows calls to methods of
// the same receiver and judges those by their own body. The context does not
// count: it carries no input.
func (p packageScan) readsInput(recvType string, fn *ast.FuncDecl, body []ast.Stmt, visited map[string]bool) bool {
	if len(body) == 0 {
		return false
	}
	start, end := body[0].Pos(), body[len(body)-1].End()

	reads := false
	var visit func(n ast.Node) bool
	visit = func(n ast.Node) bool {
		switch node := n.(type) {
		case *ast.CallExpr:
			sel, ok := node.Fun.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			ident, ok := sel.X.(*ast.Ident)
			if !ok || ident.Name != receiverName(fn) {
				return true
			}
			method := p.methods[recvType][sel.Sel.Name]
			switch {
			case method == nil || method.Body == nil:
				reads = true
			case !visited[sel.Sel.Name]:
				visited[sel.Sel.Name] = true
				reads = reads || p.readsInput(recvType, method, method.Body.List, visited)
			}
			return false
		case *ast.Ident:
			if node.Name == "ctx" || node.Obj == nil || node.Obj.Kind != ast.Var {
				return true
			}
			if declared := node.Obj.Pos(); declared < start || end <= declared {
				reads = true
			}
		}
		return !reads
	}
	for _, stmt := range body {
		ast.Inspect(stmt, visit)
	}
	return reads
}
