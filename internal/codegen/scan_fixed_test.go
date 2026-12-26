// SPDX-License-Identifier: Apache-2.0

package codegen

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestFixedOps(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "provider.go"), []byte(`package demo

var cache = map[string]string{}

func (p *P) HandleRequest(ctx context.Context, op string, req *http.Request) (*Response, error) {
	params := parse(req)
	var out string
	switch op {
	case "InlineFixed":
		body := map[string]any{"Status": "OK"}
		return respond(body)
	case "HandlerFixed":
		return p.fixed(ctx, params)
	case "ReadsInput":
		return respond(params["Name"])
	case "ReadsStore":
		return p.list()
	case "ReadsInputInHandler":
		return p.echo(params)
	case "ReadsPackageState":
		return respond(cache)
	case "AnswersAfterSwitch":
		out = "x"
	case "TwoClauses":
		return respond(nil)
	default:
		return p.rest(op, params)
	}
	return respond(out)
}

func (p *P) rest(op string, params map[string]any) (*Response, error) {
	switch op {
	case "TwoClauses":
		return respond(params)
	case "FixedInDelegate":
		return respond(nil)
	}
	return nil, nil
}

func (p *P) fixed(_ context.Context, params map[string]any) (*Response, error) { return respond(nil) }
func (p *P) echo(params map[string]any) (*Response, error)                     { return respond(params) }
func (p *P) list() (*Response, error)                                          { return respond(p.store.All()) }
`), 0o600))

	pkg, err := scanServiceDir(dir)
	require.NoError(t, err)

	assert.Equal(t, map[string]bool{
		"InlineFixed": true, "HandlerFixed": true, "FixedInDelegate": true,
	}, pkg.fixedOps("P"))
}
