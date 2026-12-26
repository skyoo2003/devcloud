// SPDX-License-Identifier: Apache-2.0

package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/xml"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/skyoo2003/devcloud/internal/admin"
	"github.com/skyoo2003/devcloud/internal/plugin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestGateway_Integration(t *testing.T) {
	resp := &plugin.Response{
		StatusCode:  http.StatusOK,
		Headers:     map[string]string{},
		Body:        []byte("<ListBucketResult/>"),
		ContentType: "application/xml",
	}
	reg := newRegistryWithStub("s3", resp)

	// Build the full middleware-chained handler the same way Gateway does,
	// but serve it through httptest.NewServer so we exercise the real stack.
	router := NewServiceRouter(reg, nil)
	handler := ChainMiddleware(router,
		CORSMiddleware,
		RequestIDMiddleware,
		RequestLoggerMiddleware,
	)

	srv := httptest.NewServer(handler)
	defer srv.Close()

	res, err := http.Get(srv.URL + "/")
	require.NoError(t, err)
	defer func() { _ = res.Body.Close() }()

	assert.Equal(t, http.StatusOK, res.StatusCode)
	// Middleware headers must be present.
	assert.NotEmpty(t, res.Header.Get("X-Amz-Request-Id"), "RequestID middleware must set X-Amz-Request-Id")
	assert.Equal(t, "*", res.Header.Get("Access-Control-Allow-Origin"), "CORS middleware must set Access-Control-Allow-Origin")
}

func TestGateway_NilLogCollector(t *testing.T) {
	resp := &plugin.Response{
		StatusCode:  http.StatusOK,
		Headers:     map[string]string{},
		Body:        []byte("<ListBucketResult/>"),
		ContentType: "application/xml",
	}
	reg := newRegistryWithStub("s3", resp)

	// admin disabled → nil collector: the request must succeed without the
	// logging middleware (no panic, no Add).
	gw := New(0, reg, http.NotFoundHandler(), nil, nil)

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	gw.server.Handler.ServeHTTP(rec, req)

	assert.Equal(t, http.StatusOK, rec.Code)
}

func TestGateway_StartShutdown(t *testing.T) {
	reg := plugin.NewRegistry()
	lc := admin.NewLogCollector(100)
	adminMux := http.NewServeMux()
	gw := New(0, reg, adminMux, lc, nil) // port 0 lets the OS pick a free port

	errCh := make(chan error, 1)
	go func() {
		// Start() blocks; an http.ErrServerClosed from Shutdown is expected.
		if err := gw.Start(); err != nil && err != http.ErrServerClosed {
			errCh <- err
		} else {
			errCh <- nil
		}
	}()

	err := gw.Shutdown(context.Background())
	require.NoError(t, err)

	startErr := <-errCh
	assert.NoError(t, startErr)
}

// waitingPlugin answers only once it is drained, like a long poll on an empty
// queue.
type waitingPlugin struct {
	stubPlugin
	waiting, drained chan struct{}
}

func (p *waitingPlugin) HandleRequest(context.Context, string, *http.Request) (*plugin.Response, error) {
	close(p.waiting)
	<-p.drained
	return p.response, nil
}
func (p *waitingPlugin) Drain() func() {
	close(p.drained)
	return func() {}
}

// serveInBackground makes the test wait for the request when it ends. Its log
// line would otherwise land in the next test.
func serveInBackground(t *testing.T, gw *Gateway, r *http.Request) {
	done := make(chan struct{})
	go func() {
		defer close(done)
		gw.server.Handler.ServeHTTP(httptest.NewRecorder(), r)
	}()
	t.Cleanup(func() { <-done })
}

func TestGateway_MaintenanceEndsWaitingRequests(t *testing.T) {
	p := &waitingPlugin{
		stubPlugin: stubPlugin{serviceID: "s3", response: &plugin.Response{StatusCode: http.StatusOK}},
		waiting:    make(chan struct{}),
		drained:    make(chan struct{}),
	}
	reg := plugin.NewRegistry()
	reg.Register("s3", func() plugin.ServicePlugin { return p })
	_, err := reg.Init("s3", plugin.PluginConfig{})
	require.NoError(t, err)
	gw := New(0, reg, http.NotFoundHandler(), nil, nil)

	serveInBackground(t, gw, httptest.NewRequest(http.MethodGet, "/", nil))
	<-p.waiting

	done := make(chan error, 1)
	go func() { done <- gw.WithMaintenance(func() error { return nil }) }()
	select {
	case err := <-done:
		assert.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("maintenance waited for a request that was itself waiting")
	}
}

// stuckPlugin never finishes its first request, like a response to a client
// that stopped reading.
type stuckPlugin struct {
	stubPlugin
	started, release chan struct{}
	resumed          bool
}

func (p *stuckPlugin) HandleRequest(_ context.Context, _ string, r *http.Request) (*plugin.Response, error) {
	if r.Method == http.MethodPut {
		close(p.started)
		<-p.release
	}
	return p.response, nil
}
func (p *stuckPlugin) Drain() func() { return func() { p.resumed = true } }

func TestGateway_MaintenanceGivesUpOnAStuckRequest(t *testing.T) {
	p := &stuckPlugin{
		stubPlugin: stubPlugin{serviceID: "s3", response: &plugin.Response{StatusCode: http.StatusOK}},
		started:    make(chan struct{}),
		release:    make(chan struct{}),
	}
	defer close(p.release)
	reg := plugin.NewRegistry()
	reg.Register("s3", func() plugin.ServicePlugin { return p })
	_, err := reg.Init("s3", plugin.PluginConfig{})
	require.NoError(t, err)
	gw := New(0, reg, http.NotFoundHandler(), nil, nil)
	gw.resetWait = 50 * time.Millisecond
	serveInBackground(t, gw, httptest.NewRequest(http.MethodPut, "/b", nil))
	<-p.started

	ran := false
	assert.Error(t, gw.WithMaintenance(func() error { ran = true; return nil }))
	assert.False(t, ran)
	assert.True(t, p.resumed)

	rec := httptest.NewRecorder()
	gw.server.Handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	assert.Equal(t, http.StatusOK, rec.Code)
}

type bodyReader struct{ stubPlugin }

func (p *bodyReader) HandleRequest(_ context.Context, _ string, r *http.Request) (*plugin.Response, error) {
	if _, err := io.ReadAll(r.Body); err != nil {
		return nil, err
	}
	return p.response, nil
}

func TestGateway_TooLargeBodyIsAClientError(t *testing.T) {
	reg := plugin.NewRegistry()
	reg.Register("s3", func() plugin.ServicePlugin {
		return &bodyReader{stubPlugin{serviceID: "s3", response: &plugin.Response{StatusCode: http.StatusOK}}}
	})
	_, err := reg.Init("s3", plugin.PluginConfig{})
	require.NoError(t, err)
	router := NewServiceRouter(reg, nil)

	for size, want := range map[int]int{10: http.StatusOK, 11: http.StatusBadRequest} {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPut, "/b/k", strings.NewReader(strings.Repeat("x", size)))
		req.Body = http.MaxBytesReader(rec, req.Body, 10)
		router.ServeHTTP(rec, req)
		assert.Equal(t, want, rec.Code)
		if want != http.StatusOK {
			assert.Contains(t, rec.Body.String(), "<Code>EntityTooLarge</Code>")
		}
	}
}

type pathRecorder struct {
	stubPlugin
	path string
}

func (p *pathRecorder) HandleRequest(_ context.Context, _ string, r *http.Request) (*plugin.Response, error) {
	p.path = r.URL.Path
	return p.response, nil
}

func TestGateway_KeepsDoubleSlashesInS3Keys(t *testing.T) {
	p := &pathRecorder{stubPlugin: stubPlugin{serviceID: "s3", response: &plugin.Response{StatusCode: http.StatusOK}}}
	reg := plugin.NewRegistry()
	reg.Register("s3", func() plugin.ServicePlugin { return p })
	_, err := reg.Init("s3", plugin.PluginConfig{})
	require.NoError(t, err)
	gw := New(0, reg, http.NotFoundHandler(), nil, nil)

	for target, want := range map[string]string{
		"/b/x//y": "/b/x//y",
		"/b/x/":   "/b/x/",
		// Redirected, so no service sees them.
		"//b/k":         "",
		"/b/..//../x":   "",
		"/b//%2e%2e/x":  "",
		"/./b//k":       "",
		"/b/a//../../c": "",
	} {
		p.path = ""
		gw.server.Handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "http://localhost"+target, nil))
		assert.Equal(t, want, p.path, target)
	}
}

type panicPlugin struct {
	stubPlugin
	value any
}

func (p *panicPlugin) Provider() string {
	return map[string]string{"blob": "azure", "gcs": "gcp"}[p.serviceID]
}

func (p *panicPlugin) HandleRequest(context.Context, string, *http.Request) (*plugin.Response, error) {
	panic(p.value)
}

func newPanicGateway(t *testing.T, value any, logs *admin.LogCollector, services ...string) http.Handler {
	t.Helper()
	reg := plugin.NewRegistry()
	for _, id := range services {
		reg.Register(id, func() plugin.ServicePlugin { return &panicPlugin{stubPlugin{serviceID: id}, value} })
		_, err := reg.Init(id, plugin.PluginConfig{})
		require.NoError(t, err)
	}
	return New(0, reg, http.NotFoundHandler(), logs, nil).server.Handler
}

func TestGateway_PanicIsLoggedAndAnswered(t *testing.T) {
	const message = `bad "x" <y>`
	var log bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&log, nil)))
	defer slog.SetDefault(previous)

	logs := admin.NewLogCollector(10)
	handler := newPanicGateway(t, message, logs, "s3", "dynamodb", "sqs", "lambda", "blob", "gcs")

	signed := func(service string) string {
		return "AWS4-HMAC-SHA256 Credential=AKIA/20130524/us-east-1/" + service + "/aws4_request, Signature=abc"
	}
	parseXML := func(body []byte) (string, error) {
		var got struct {
			Bare  string `xml:"Message"`
			Query string `xml:"Error>Message"`
		}
		err := xml.Unmarshal(body, &got)
		return got.Bare + got.Query, err
	}
	parseJSON := func(body []byte) (string, error) {
		var got struct {
			Message string `json:"message"`
			Error   struct {
				Message string `json:"message"`
			} `json:"error"`
		}
		err := json.Unmarshal(body, &got)
		return got.Message + got.Error.Message, err
	}
	for _, c := range []struct {
		name, method, path, body string
		header                   map[string]string
		parse                    func([]byte) (string, error)
	}{
		{"s3", "PUT", "/b/k", "x", nil, parseXML},
		{"json", "POST", "/", "{}", map[string]string{"X-Amz-Target": "DynamoDB_20120810.GetItem", "Content-Type": "application/x-amz-json-1.0"}, parseJSON},
		{"query", "POST", "/", "Action=ListQueues", map[string]string{"Content-Type": "application/x-www-form-urlencoded", "Authorization": signed("sqs")}, parseXML},
		{"rest-json", "GET", "/2015-03-31/functions", "", map[string]string{"Authorization": signed("lambda")}, parseJSON},
		{"azure", "GET", "/devstoreaccount1/c/b", "", nil, parseXML},
		{"gcp", "GET", "/storage/v1/b", "", nil, parseJSON},
	} {
		t.Run(c.name, func(t *testing.T) {
			log.Reset()
			req := httptest.NewRequest(c.method, c.path, strings.NewReader(c.body))
			for k, v := range c.header {
				req.Header.Set(k, v)
			}
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)

			assert.Equal(t, http.StatusInternalServerError, rec.Code)
			got, err := c.parse(rec.Body.Bytes())
			require.NoError(t, err, rec.Body.String())
			assert.Equal(t, message, got)

			entries := map[string]map[string]any{}
			for dec := json.NewDecoder(&log); dec.More(); {
				var entry map[string]any
				require.NoError(t, dec.Decode(&entry))
				entries[entry["msg"].(string)] = entry
			}
			require.Contains(t, entries, "panic")
			assert.Equal(t, message, entries["panic"]["error"])
			assert.Equal(t, c.method, entries["panic"]["method"])
			assert.Equal(t, c.path, entries["panic"]["path"])
			assert.Contains(t, entries["panic"]["stack"], "panicPlugin")
			require.Contains(t, entries, "request")
			assert.EqualValues(t, http.StatusInternalServerError, entries["request"]["status"])
			require.NotEmpty(t, logs.Recent(1))
			assert.Equal(t, c.path, logs.Recent(1)[0].Path)
			assert.Equal(t, http.StatusInternalServerError, logs.Recent(1)[0].Status)
		})
	}
}

func TestGateway_AbortHandlerPanicReachesTheServer(t *testing.T) {
	handler := newPanicGateway(t, http.ErrAbortHandler, nil, "s3")
	assert.PanicsWithValue(t, http.ErrAbortHandler, func() {
		handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/b/k", nil))
	})
}

func TestGateway_LogsTheServiceThatAnswered(t *testing.T) {
	logs := admin.NewLogCollector(10)
	reg := newRegistryWithStub("s3", &plugin.Response{StatusCode: http.StatusOK})
	gw := New(0, reg, http.NotFoundHandler(), logs, nil)

	for _, c := range []struct {
		path, target, want string
		status             int
	}{
		{"/my-bucket/key", "", "s3", http.StatusOK},
		{"/", "DynamoDB_20120810.ListTables", "dynamodb", http.StatusBadRequest}, // not registered here
	} {
		req := httptest.NewRequest(http.MethodPost, c.path, strings.NewReader("{}"))
		if c.target != "" {
			req.Header.Set("X-Amz-Target", c.target)
		}
		gw.server.Handler.ServeHTTP(httptest.NewRecorder(), req)
		got := logs.Recent(1)[0]
		assert.Equal(t, c.want, got.Service)
		assert.Equal(t, c.status, got.Status)
	}
}
