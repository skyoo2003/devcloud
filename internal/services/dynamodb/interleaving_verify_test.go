// SPDX-License-Identifier: Apache-2.0

//go:build verify

// Exhaustive interleaving check for DynamoDB item writes. It runs the real
// handlers against real SQLite, parks every request before each SQL step that
// other requests can observe, and explores every order of those steps.
//
// Run it from the repo root (under a minute):
//
//	CGO_ENABLED=0 go test -tags verify -count=1 -v -run TestVerify ./internal/services/dynamodb
//
// PASS means no order breaks the promise. NEW BREAK prints each broken order as steps.

package dynamodb

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"flag"
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
	"unsafe"

	"github.com/stretchr/testify/require"

	"github.com/skyoo2003/devcloud/internal/plugin"
)

var (
	writeKnown = flag.Bool("write-known", false, "rewrite testdata/interleaving_known.txt from this run")
	showKnown  = flag.Bool("show-known", false, "print the steps of known findings too")
	onlyStart  = flag.Int("start", 0, "explore pairs and triples from this starting table only (1 to 3), so the parts can run at the same time")
)

const knownFile = "testdata/interleaving_known.txt"

// ---- The requests and what DynamoDB promises for each ----

// table maps pk -> attribute -> value.
type table map[string]map[string]string

func (t table) clone() table {
	out := table{}
	for pk, item := range t {
		out[pk] = map[string]string{}
		for k, v := range item {
			out[pk][k] = v
		}
	}
	return out
}

func (t table) set(pk, attr, val string) {
	if t[pk] == nil {
		t[pk] = map[string]string{}
	}
	t[pk][attr] = val
}

func (t table) String() string {
	b, _ := json.Marshal(t)
	return string(b)
}

const (
	ok        = "200"
	condFail  = "ConditionalCheckFailedException"
	cancelled = "TransactionCanceledException"
	duplicate = "DuplicateItemException"
	noTable   = "ResourceNotFoundException"
)

// request pairs one wire request with its meaning when nothing else runs.
// spec changes t in place and returns the expected response.
type request struct {
	name, op, body string
	spec           func(t table) string
}

func putV(v string) func(table) { return func(t table) { t["a"] = map[string]string{"v": v} } }

func addOne(t table) {
	n, _ := strconv.Atoi(t["a"]["v"])
	t.set("a", "v", strconv.Itoa(n+1))
}

func when(cond func(table) bool, otherwise string, apply func(table)) func(table) string {
	return func(t table) string {
		if !cond(t) {
			return otherwise
		}
		apply(t)
		return ok
	}
}

func aAbsent(t table) bool { return t["a"] == nil }
func aExists(t table) bool { return t["a"] != nil }
func aIsOne(t table) bool  { return t["a"]["v"] == "1" }
func bIsOne(t table) bool  { return t["b"]["v"] == "1" }
func always(table) bool    { return true }

const ifV1 = `"ConditionExpression":"v = :one","ExpressionAttributeValues":{":one":{"N":"1"}}`

var requests = []request{
	{"PutItem(a, v=5, if a does not exist)", "PutItem",
		`{"TableName":"T","Item":{"pk":{"S":"a"},"v":{"N":"5"}},"ConditionExpression":"attribute_not_exists(pk)"}`,
		when(aAbsent, condFail, putV("5"))},
	{"PutItem(a, v=6, if v=1)", "PutItem",
		`{"TableName":"T","Item":{"pk":{"S":"a"},"v":{"N":"6"}},` + ifV1 + `}`,
		when(aIsOne, condFail, putV("6"))},
	{"UpdateItem(a, ADD v 1)", "UpdateItem",
		`{"TableName":"T","Key":{"pk":{"S":"a"}},"UpdateExpression":"ADD v :one","ExpressionAttributeValues":{":one":{"N":"1"}}}`,
		when(always, "", addOne)},
	{"UpdateItem(a, SET v=7, if v=1)", "UpdateItem",
		`{"TableName":"T","Key":{"pk":{"S":"a"}},"UpdateExpression":"SET v = :new","ConditionExpression":"v = :one","ExpressionAttributeValues":{":one":{"N":"1"},":new":{"N":"7"}}}`,
		when(aIsOne, condFail, func(t table) { t.set("a", "v", "7") })},
	{"DeleteItem(a, if v=1)", "DeleteItem",
		`{"TableName":"T","Key":{"pk":{"S":"a"}},` + ifV1 + `}`,
		when(aIsOne, condFail, func(t table) { delete(t, "a") })},
	{"BatchWriteItem(put a v=8)", "BatchWriteItem",
		`{"RequestItems":{"T":[{"PutRequest":{"Item":{"pk":{"S":"a"},"v":{"N":"8"}}}}]}}`,
		when(always, "", putV("8"))},
	{"ExecuteStatement(UPDATE a SET w=x)", "ExecuteStatement",
		`{"Statement":"UPDATE T SET w='x' WHERE pk='a'"}`,
		when(aExists, condFail, func(t table) { t.set("a", "w", "x") })},
	{"ExecuteStatement(INSERT a v=5)", "ExecuteStatement",
		`{"Statement":"INSERT INTO T VALUE {'pk':'a','v':5}"}`,
		when(aAbsent, duplicate, putV("5"))},
	{"ExecuteStatement(DELETE a WHERE v=1)", "ExecuteStatement",
		`{"Statement":"DELETE FROM T WHERE pk='a' AND v=1"}`,
		when(func(t table) bool { return aAbsent(t) || aIsOne(t) }, condFail, func(t table) { delete(t, "a") })},
	{"TransactWriteItems(put a v=9 if a does not exist, put b v=9)", "TransactWriteItems",
		`{"TransactItems":[{"Put":{"TableName":"T","Item":{"pk":{"S":"a"},"v":{"N":"9"}},"ConditionExpression":"attribute_not_exists(pk)"}},{"Put":{"TableName":"T","Item":{"pk":{"S":"b"},"v":{"N":"9"}}}}]}`,
		when(aAbsent, cancelled, func(t table) { putV("9")(t); t["b"] = map[string]string{"v": "9"} })},
	{"TransactWriteItems(check b v=1, update a ADD v 1)", "TransactWriteItems",
		`{"TransactItems":[{"ConditionCheck":{"TableName":"T","Key":{"pk":{"S":"b"}},` + ifV1 + `}},{"Update":{"TableName":"T","Key":{"pk":{"S":"a"}},"UpdateExpression":"ADD v :one","ExpressionAttributeValues":{":one":{"N":"1"}}}}]}`,
		when(bIsOne, cancelled, addOne)},
	{"TransactWriteItems(delete a if v=1, put b v=2)", "TransactWriteItems",
		`{"TransactItems":[{"Delete":{"TableName":"T","Key":{"pk":{"S":"a"}},` + ifV1 + `}},{"Put":{"TableName":"T","Item":{"pk":{"S":"b"},"v":{"N":"2"}}}}]}`,
		when(aIsOne, cancelled, func(t table) { delete(t, "a"); t["b"] = map[string]string{"v": "2"} })},
	{"TransactWriteItems(update a SET v=3 if v=1)", "TransactWriteItems",
		`{"TransactItems":[{"Update":{"TableName":"T","Key":{"pk":{"S":"a"}},"UpdateExpression":"SET v = :new","ConditionExpression":"v = :one","ExpressionAttributeValues":{":one":{"N":"1"},":new":{"N":"3"}}}}]}`,
		when(aIsOne, cancelled, func(t table) { t.set("a", "v", "3") })},
	{"TransactWriteItems(put a v=4, put into missing table)", "TransactWriteItems",
		`{"TransactItems":[{"Put":{"TableName":"T","Item":{"pk":{"S":"a"},"v":{"N":"4"}}}},{"Put":{"TableName":"Missing","Item":{"pk":{"S":"a"}}}}]}`,
		func(table) string { return noTable }},
	{"ExecuteTransaction(UPDATE a SET w=y, UPDATE missing table)", "ExecuteTransaction",
		`{"TransactStatements":[{"Statement":"UPDATE T SET w='y' WHERE pk='a'"},{"Statement":"UPDATE Missing SET w='y' WHERE pk='a'"}]}`,
		func(table) string { return cancelled }},
	{"TransactGetItems(a, b)", "TransactGetItems",
		`{"TransactItems":[{"Get":{"TableName":"T","Key":{"pk":{"S":"a"}}}},{"Get":{"TableName":"T","Key":{"pk":{"S":"b"}}}}]}`,
		func(t table) string { return "200 read " + t.String() }},
}

// starts are the table contents each scenario begins from.
var starts = []table{
	{},
	{"a": {"v": "1"}},
	{"a": {"v": "1"}, "b": {"v": "1"}},
}

// ---- Scheduler: only one request runs between two steps ----

type step struct {
	req  int
	what string    // first words of the SQL statement
	pcs  []uintptr // where in the handlers it was issued
}

type worker struct {
	goid    int64
	resume  chan struct{}
	pending *step // set while parked before a step
	done    bool
	locked  bool   // this request holds SQLite's single write lock
	history string // its steps so far and what the table held at each one that reads
}

type event struct {
	req int
	at  *step // nil when the request returned
}

type scheduler struct {
	mu      sync.Mutex
	workers []*worker
	events  chan event
	blocked bool  // some request waited on a Go lock
	order   []int // requests in the order they last ran, which is the order they queue on locks
}

var active *scheduler // nil while seeding or reading the final table

func goid() int64 {
	var buf [64]byte
	fields := strings.Fields(string(buf[:runtime.Stack(buf[:], false)]))
	id, _ := strconv.ParseInt(fields[1], 10, 64)
	return id
}

func (s *scheduler) current() (int, *worker) {
	id := goid()
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, w := range s.workers {
		if w.goid == id {
			return i, w
		}
	}
	panic("SQL issued from a goroutine the scheduler does not control: a handler started its own goroutine, so this check no longer covers every order")
}

// yield parks the calling request until the scheduler picks it. A request that
// holds the write lock is not parked: nobody else can write until it commits
// and readers see the last commit, so its remaining steps are one step.
func yield(what string) *worker {
	if active == nil {
		return &worker{}
	}
	i, w := active.current()
	if w.locked {
		return w
	}
	pcs := make([]uintptr, 32)
	pcs = pcs[:runtime.Callers(2, pcs)]
	active.events <- event{i, &step{i, what, pcs}}
	<-w.resume
	return w
}

// settle waits until every request is parked, finished, or blocked on a Go lock.
func (s *scheduler) settle(t *testing.T) {
	take := func(e event) {
		s.workers[e.req].pending, s.workers[e.req].done = e.at, e.at == nil
	}
	deadline := time.Now().Add(20 * time.Second)
	for {
		var running []*worker
		for _, w := range s.workers {
			if w.pending == nil && !w.done {
				running = append(running, w)
			}
		}
		if len(running) == 0 {
			return
		}
		select {
		case e := <-s.events:
			take(e)
			continue
		case <-time.After(20 * time.Microsecond):
		}
		waiting := waitingOnHandlerLock()
		if len(s.events) > 0 {
			continue
		}
		stuck := true
		for _, w := range running {
			stuck = stuck && waiting[w.goid]
		}
		if stuck {
			s.blocked = true
			return
		}
		require.True(t, time.Now().Before(deadline), "a request neither reached a step nor returned:\n%s", stackBuf[:runtime.Stack(stackBuf, true)])
	}
}

var stackBuf = make([]byte, 1<<20)

// waitingOnHandlerLock returns the goroutines blocked on a Go mutex that
// devcloud code asked for. Short waits inside the SQLite driver do not count. A
// channel used as a lock is not recognized and fails the settle deadline.
func waitingOnHandlerLock() map[int64]bool {
	out := map[int64]bool{}
	for _, g := range strings.Split(string(stackBuf[:runtime.Stack(stackBuf, true)]), "\n\n") {
		lines := strings.Split(g, "\n")
		var id int64
		if n, _ := fmt.Sscanf(lines[0], "goroutine %d ", &id); n != 1 {
			continue
		}
		if !strings.Contains(lines[0], "[sync.Mutex.") && !strings.Contains(lines[0], "[sync.RWMutex.") {
			continue
		}
		for _, l := range lines[1:] {
			if strings.HasPrefix(l, "\t") || strings.HasPrefix(l, "sync.") || strings.HasPrefix(l, "internal/sync.") || strings.HasPrefix(l, "runtime.") {
				continue
			}
			out[id] = strings.Contains(l, "/devcloud/")
			break
		}
	}
	return out
}

// ---- SQL driver wrapper: the only place steps come from ----

type hookedConnector struct {
	inner     driver.Driver
	dsn       string
	immediate bool // BEGIN takes the write lock
}

func (c *hookedConnector) Driver() driver.Driver { return c.inner }
func (c *hookedConnector) Connect(context.Context) (driver.Conn, error) {
	conn, err := c.inner.Open(c.dsn)
	return &hookedConn{Conn: conn, connector: c}, err
}

type hookedConn struct {
	driver.Conn
	connector *hookedConnector
	inTx      bool
}

func (c *hookedConn) Prepare(string) (driver.Stmt, error) {
	panic("prepared statement: hook driver.Stmt here, or its steps are not explored")
}

func (c *hookedConn) QueryContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Rows, error) {
	yield(q)
	return c.Conn.(driver.QueryerContext).QueryContext(ctx, q, args)
}

func (c *hookedConn) ExecContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Result, error) {
	if strings.HasPrefix(strings.ToUpper(strings.TrimSpace(q)), "BEGIN") {
		panic("raw BEGIN: track its write lock here, or its steps are not explored")
	}
	w := yield(q)
	res, err := c.Conn.(driver.ExecerContext).ExecContext(ctx, q, args)
	w.locked = w.locked || (c.inTx && err == nil)
	return res, err
}

func (c *hookedConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	w := &worker{}
	if c.connector.immediate {
		w = yield("BEGIN IMMEDIATE")
	}
	tx, err := c.Conn.(driver.ConnBeginTx).BeginTx(ctx, opts)
	c.inTx = err == nil
	w.locked = c.connector.immediate && err == nil
	return &hookedTx{tx, c}, err
}

type hookedTx struct {
	driver.Tx
	conn *hookedConn
}

func (tx *hookedTx) end(finish func() error) error {
	err := finish()
	tx.conn.inTx = false
	if active != nil {
		_, w := active.current()
		w.locked = false
	}
	return err
}
func (tx *hookedTx) Commit() error   { return tx.end(tx.Tx.Commit) }
func (tx *hookedTx) Rollback() error { return tx.end(tx.Tx.Rollback) }

// newHookedProvider opens the provider the normal way, then swaps its *sql.DB
// for one that uses the same driver and DSN behind the hooks.
func newHookedProvider(t *testing.T) *DynamoDBProvider {
	p := &DynamoDBProvider{}
	require.NoError(t, p.Init(plugin.PluginConfig{DataDir: t.TempDir()}))
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	require.NoError(t, p.store.CreateTable(TableInfo{Name: "T", PartitionKey: KeyDef{Name: "pk", Type: "S", KeyType: "HASH"}}))

	plain := p.store.db.DB()
	dsn := reflect.ValueOf(plain).Elem().FieldByName("connector").Elem().FieldByName("dsn").String()
	require.Contains(t, dsn, "dynamodb.db")
	hooked := sql.OpenDB(&hookedConnector{
		inner:     plain.Driver(),
		dsn:       dsn + "&_pragma=synchronous(0)", // speed only: skips fsync
		immediate: strings.Contains(dsn, "_txlock=immediate") || strings.Contains(dsn, "_txlock=exclusive"),
	})
	hooked.SetMaxIdleConns(8) // speed only: keeps connections open between runs
	field := reflect.ValueOf(p.store.db).Elem().FieldByName("db")
	reflect.NewAt(field.Type(), unsafe.Pointer(field.UnsafeAddr())).Elem().Set(reflect.ValueOf(hooked))
	require.Same(t, hooked, p.store.db.DB())
	require.NoError(t, plain.Close())
	return p
}

// ---- Running one scenario ----

type handler func(op, body string) *plugin.Response

func seed(t *testing.T, p *DynamoDBProvider, start table) {
	_, err := p.store.db.DB().Exec(`DELETE FROM ddb_items`)
	require.NoError(t, err)
	for pk, item := range start {
		pk, v := pk, item["v"]
		require.NoError(t, p.store.PutItem("T", Item{"pk": {S: &pk}, "v": {N: &v}}))
	}
}

func toTable(items []Item) table {
	out := table{}
	for _, item := range items {
		if item == nil {
			continue
		}
		attrs := map[string]string{}
		for k, v := range item {
			if s, err := attributeStringValue(v); err == nil && k != "pk" {
				attrs[k] = s
			}
		}
		out[*item["pk"].S] = attrs
	}
	return out
}

func response(r *plugin.Response) string {
	var body struct {
		Type      string `json:"__type"`
		Message   string `json:"message"`
		Responses []struct{ Item Item }
	}
	_ = json.Unmarshal(r.Body, &body)
	if r.StatusCode != 200 {
		typ := body.Type[strings.LastIndex(body.Type, "#")+1:]
		if typ != condFail && typ != cancelled && typ != noTable && typ != duplicate {
			typ += " " + body.Message
		}
		return typ
	}
	return ok
}

func readResponse(r *plugin.Response) string {
	var body struct{ Responses []struct{ Item Item } }
	_ = json.Unmarshal(r.Body, &body)
	var items []Item
	for _, x := range body.Responses {
		items = append(items, x.Item)
	}
	return "200 read " + toTable(items).String()
}

func outcome(reqs []request, resp []string, final table) string {
	parts := make([]string, len(reqs))
	for i, r := range reqs {
		parts[i] = r.name + " = " + resp[i]
	}
	sort.Strings(parts)
	return strings.Join(parts, "; ") + "; table = " + final.String()
}

// allowed returns every outcome of running reqs one at a time, in any order.
func allowed(start table, reqs []request) map[string]bool {
	out := map[string]bool{}
	resp := make([]string, len(reqs))
	used := make([]bool, len(reqs))
	var rec func(tbl table, left int)
	rec = func(tbl table, left int) {
		if left == 0 {
			out[outcome(reqs, resp, tbl)] = true
		}
		for i, r := range reqs {
			if used[i] {
				continue
			}
			used[i] = true
			next := tbl.clone()
			resp[i] = r.spec(next)
			rec(next, left-1)
			used[i] = false
		}
	}
	rec(start, len(reqs))
	return out
}

// state identifies everything that can influence the rest of a run: the stored
// table, what each request has seen, and who waits on a Go lock in what order.
// A handler is a function of its request and what it read, so equal states have
// equal futures.
func (s *scheduler) state(stored string) string {
	var b strings.Builder
	b.WriteString(stored)
	for _, w := range s.workers {
		fmt.Fprintf(&b, "|%s %t %t", w.history, w.done, w.pending != nil)
	}
	for _, i := range s.order {
		if w := s.workers[i]; w.pending == nil && !w.done {
			fmt.Fprintf(&b, "|waits %d", i)
		}
	}
	return b.String()
}

func stored(t *testing.T, p *DynamoDBProvider) string {
	was := active
	active = nil
	defer func() { active = was }()
	items, err := p.store.queryItems(`SELECT data FROM ddb_items ORDER BY table_name, pk, sk`, nil)
	require.NoError(t, err)
	return toTable(items).String()
}

// runOnce replays the choices, then takes the first runnable request at each
// further step. It returns how many requests could run at every step, or 1 from
// the point where the run reaches a state in seen, which is already explored.
//
// Every request first enters its handler, in the order given by arrival, and
// runs to its first step or until it waits on a Go lock (blocked). Entering
// later adds nothing: a request that waits on a lock does nothing others see.
func runOnce(t *testing.T, p *DynamoDBProvider, h handler, start table, reqs []request, choices, arrival []int, seen map[string]bool) (widths []int, trace []step, got string, blocked bool) {
	seed(t, p, start)
	s := &scheduler{events: make(chan event, len(reqs))}
	resp := make([]string, len(reqs))
	ready := make(chan int64)
	for i, r := range reqs {
		w := &worker{resume: make(chan struct{})}
		go func() {
			ready <- goid()
			<-w.resume
			raw := h(r.op, r.body)
			if resp[i] = response(raw); resp[i] == ok && r.op == "TransactGetItems" {
				resp[i] = readResponse(raw)
			}
			s.events <- event{i, nil}
		}()
		w.goid = <-ready
		w.pending = &step{} // not running yet, so settle does not wait for it
		s.workers = append(s.workers, w)
	}
	active = s
	defer func() { active = nil }()
	for _, i := range arrival {
		w := s.workers[i]
		w.pending = nil
		w.resume <- struct{}{}
		s.order = append(s.order, i)
		s.settle(t)
	}
	explored := false
	for {
		var runnable []*worker
		finished := 0
		for _, w := range s.workers {
			if w.pending != nil {
				runnable = append(runnable, w)
			} else if w.done {
				finished++
			}
		}
		if finished == len(reqs) {
			break
		}
		require.NotEmpty(t, runnable, "DEADLOCK: every unfinished request waits on a lock after\n%s", describe(reqs, trace))
		pick := 0
		if len(widths) < len(choices) {
			pick = choices[len(widths)]
		}
		width, now := len(runnable), stored(t, p)
		if len(widths) >= len(choices) && !explored {
			at := s.state(now)
			explored = seen[at]
			seen[at] = true
		}
		if explored {
			width = 1
		}
		widths = append(widths, width)
		w := runnable[pick]
		w.history += ">" + w.pending.what
		if !strings.HasPrefix(strings.TrimSpace(w.pending.what), "INSERT") {
			w.history += now // its result can depend on the table
		}
		s.order = append(slices.DeleteFunc(s.order, func(i int) bool { return i == w.pending.req }), w.pending.req)
		trace = append(trace, *w.pending)
		w.pending = nil
		w.resume <- struct{}{}
		s.settle(t)
	}
	active = nil
	items, err := p.store.Scan("T", nil, 0)
	require.NoError(t, err)
	return widths, trace, outcome(reqs, resp, toTable(items)), s.blocked
}

// explore runs every interleaving and returns each outcome that no
// one-at-a-time order allows, with the least-interleaved trace that reaches it.
func explore(t *testing.T, p *DynamoDBProvider, h handler, start table, reqs []request) (bad map[string][]step, runs int) {
	good := allowed(start, reqs)
	bad = map[string][]step{}
	seen := map[string]bool{}
	for _, arrival := range permutations(len(reqs)) {
		anyBlocked := false
		var choices []int
		for {
			widths, trace, got, blocked := runOnce(t, p, h, start, reqs, choices, arrival, seen)
			runs++
			anyBlocked = anyBlocked || blocked
			if !good[got] {
				if old, ok := bad[got]; !ok || switches(trace) < switches(old) {
					bad[got] = trace
				}
			}
			for len(choices) < len(widths) {
				choices = append(choices, 0)
			}
			for len(choices) > 0 && choices[len(choices)-1]+1 >= widths[len(choices)-1] {
				choices = choices[:len(choices)-1]
			}
			if len(choices) == 0 {
				break
			}
			choices[len(choices)-1]++
		}
		if !anyBlocked {
			break // no handler holds a Go lock across a step, so arrival order is irrelevant
		}
	}
	return bad, runs
}

func permutations(n int) [][]int {
	if n == 0 {
		return [][]int{nil}
	}
	var out [][]int
	for _, p := range permutations(n - 1) {
		for at := n - 1; at >= 0; at-- {
			out = append(out, slices.Insert(slices.Clone(p), at, n-1))
		}
	}
	return out
}

func switches(trace []step) (n int) {
	for i := 1; i < len(trace); i++ {
		if trace[i].req != trace[i-1].req {
			n++
		}
	}
	return n
}

// describe tells a trace as numbered steps with the handler line behind each.
func describe(reqs []request, trace []step) string {
	var b strings.Builder
	for n, st := range trace {
		var where []string
		frames := runtime.CallersFrames(st.pcs)
		for more := len(st.pcs) > 0; more; {
			var f runtime.Frame
			f, more = frames.Next()
			name := f.Function[strings.LastIndex(f.Function, ".")+1:]
			if strings.Contains(f.Function, "services/dynamodb.") && !strings.HasSuffix(f.File, "_test.go") && name != "HandleRequest" {
				where = append([]string{fmt.Sprintf("%s (%s:%d)", name, filepath.Base(f.File), f.Line)}, where...)
			}
		}
		sqlWords := strings.Fields(st.what)
		fmt.Fprintf(&b, "    %d. [%c] %s  %s  %s\n", n+1, 'A'+rune(st.req), reqs[st.req].op, strings.Join(sqlWords[:min(2, len(sqlWords))], " "), strings.Join(where, " > "))
	}
	return b.String()
}

// ---- The check ----

func selected(start int) bool { return *onlyStart == 0 || *onlyStart == start+1 }

type finding struct{ scenario, outcome, text string }

// checkAll explores every single request, then every pair whose two requests
// are each right alone from every start, then every triple whose pairs are all
// right. So each finding is minimal: a larger scenario never repeats a smaller
// one's break.
func checkAll(t *testing.T, p *DynamoDBProvider, h handler, triples bool) (found []finding) {
	wrongAlone := map[int]bool{}
	for _, size := range []int{1, 2} {
		for si, start := range starts {
			if size == 2 && !selected(si) {
				continue
			}
			broken := map[string]bool{}
			key := func(idx ...int) string { return fmt.Sprint(idx) }
			visit := func(idx ...int) {
				reqs := make([]request, len(idx))
				names := make([]string, len(idx))
				for i, r := range idx {
					reqs[i], names[i] = requests[r], requests[r].name
				}
				bad, runs := explore(t, p, h, start, reqs)
				totals[len(idx)][0]++
				totals[len(idx)][1] += runs
				for got, trace := range bad {
					broken[key(idx...)] = true
					if size == 1 {
						wrongAlone[idx[0]] = true
					}
					sc := fmt.Sprintf("start %s: %s", start, strings.Join(names, " || "))
					var b strings.Builder
					fmt.Fprintf(&b, "  start: %s\n", start)
					for i, r := range reqs {
						fmt.Fprintf(&b, "  [%c] %s\n", 'A'+rune(i), r.name)
					}
					fmt.Fprintf(&b, "%s  got:     %s\n", describe(reqs, trace), got)
					var want []string
					for o := range allowed(start, reqs) {
						want = append(want, o)
					}
					sort.Strings(want)
					fmt.Fprintf(&b, "  allowed: %s\n", strings.Join(want, "\n       or: "))
					found = append(found, finding{sc, got, b.String()})
				}
			}
			n := len(requests)
			if size == 1 {
				for a := 0; a < n; a++ {
					visit(a)
				}
				continue
			}
			for a := 0; a < n; a++ {
				for b := a; b < n; b++ {
					if wrongAlone[a] || wrongAlone[b] {
						skipped[2]++
						continue
					}
					visit(a, b)
				}
			}
			for a := 0; a < n && triples; a++ {
				for b := a; b < n; b++ {
					for c := b; c < n; c++ {
						if wrongAlone[a] || wrongAlone[b] || wrongAlone[c] ||
							broken[key(a, b)] || broken[key(a, c)] || broken[key(b, c)] {
							skipped[3]++
							continue
						}
						visit(a, b, c)
					}
				}
			}
		}
	}
	sort.Slice(found, func(i, j int) bool {
		return found[i].scenario+found[i].outcome < found[j].scenario+found[j].outcome
	})
	return found
}

var (
	totals  [4][2]int // by scenario size: scenarios, interleavings
	skipped [4]int    // by scenario size: scenarios not run because a part is already broken
)

func summary() string {
	var b strings.Builder
	for n := 1; n <= 3; n++ {
		fmt.Fprintf(&b, "%d request(s): %d scenarios, %d interleavings, %d scenarios skipped because a smaller part already breaks\n", n, totals[n][0], totals[n][1], skipped[n])
	}
	totals, skipped = [4][2]int{}, [4]int{}
	return b.String()
}

func callHandler(p *DynamoDBProvider) handler {
	return func(op, body string) *plugin.Response {
		resp, err := p.HandleRequest(context.Background(), op, httptest.NewRequest("POST", "/", strings.NewReader(body)))
		if err != nil {
			panic(err)
		}
		return resp
	}
}

func TestVerifyInterleavings(t *testing.T) {
	p := newHookedProvider(t)
	found := checkAll(t, p, callHandler(p), !testing.Short())
	fmt.Print(summary())

	if *writeKnown {
		require.False(t, testing.Short() || *onlyStart != 0, "-write-known needs the full run")
		var b strings.Builder
		for _, f := range found {
			fmt.Fprintf(&b, "%s => %s\n", f.scenario, f.outcome)
		}
		require.NoError(t, os.WriteFile(knownFile, []byte(b.String()), 0o644))
	}
	raw, err := os.ReadFile(knownFile)
	require.NoError(t, err)
	known := map[string]bool{}
	for _, line := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
		size := strings.Count(line, " || ") + 1
		notRun := testing.Short() && size == 3
		for si, start := range starts {
			notRun = notRun || size > 1 && !selected(si) && strings.HasPrefix(line, fmt.Sprintf("start %s: ", start))
		}
		if line != "" && !notRun {
			known[line] = true
		}
	}
	fresh := 0
	open := len(known)
	for _, f := range found {
		id := f.scenario + " => " + f.outcome
		if known[id] {
			delete(known, id)
			if *showKnown {
				fmt.Printf("KNOWN\n%s", f.text)
			}
			continue
		}
		fresh++
		fmt.Printf("NEW BREAK\n%s", f.text)
	}
	for id := range known {
		fmt.Printf("NO LONGER BREAKS: %s\n", id)
	}
	switch {
	case fresh > 0:
		t.Errorf("VERDICT: NEW BREAK (%d new, %d known no longer seen)", fresh, len(known))
	case len(known) > 0:
		t.Errorf("VERDICT: KNOWN LIST OUT OF DATE (%d of %d known findings no longer break)", len(known), open)
	case open > 0:
		t.Errorf("VERDICT: ONLY KNOWN FINDINGS (%d open)", open)
	default:
		fmt.Println("VERDICT: PASS")
	}
}

// TestVerifyCheckerCanPass runs the same check with one lock around every
// request. Breaks that need two requests must vanish, which shows that the
// checker can pass and that it follows Go locks.
func TestVerifyCheckerCanPass(t *testing.T) {
	p := newHookedProvider(t)
	var mu sync.Mutex
	call := callHandler(p)
	found := checkAll(t, p, func(op, body string) *plugin.Response {
		mu.Lock()
		defer mu.Unlock()
		return call(op, body)
	}, false)
	fmt.Print(summary())
	for _, f := range found {
		require.NotContains(t, f.scenario, " || ", "breaks even with one request at a time:\n%s", f.text)
	}
}
