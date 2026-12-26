// SPDX-License-Identifier: Apache-2.0

package gateway

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/skyoo2003/devcloud/internal/admin"
	"github.com/skyoo2003/devcloud/internal/auth"
	"github.com/skyoo2003/devcloud/internal/plugin"
)

// Gateway wraps an HTTP server and ties together the plugin registry with
// the full middleware chain.
type Gateway struct {
	server      *http.Server
	registry    *plugin.Registry
	maintenance sync.RWMutex
	resetting   atomic.Bool

	resetMu   sync.Mutex    // held by the one reset that runs at a time
	resetWait time.Duration // how long a reset waits for requests to finish
}

// New creates a Gateway that listens on the given port.
//
// Routing:
//   - Requests starting with /devcloud/api/ → adminAPI handler
//   - Everything else → service router (AWS API)
//
// When logCollector is non-nil, a logging middleware wraps the service router
// and records each request after the response has been written. A nil
// collector (admin API disabled) skips that wrapper entirely, keeping the
// mutex lock + ring-buffer write off the request hot path.
//
// unroutedCollector gets the same nil-when-disabled treatment, but is passed
// down rather than wrapped: the count belongs on the registry-miss branch
// inside the router, which is the only place that knows a request found no
// service.
func New(port int, registry *plugin.Registry, adminAPI http.Handler, logCollector *admin.LogCollector, unroutedCollector *admin.UnroutedCollector) *Gateway {
	router := NewServiceRouter(registry, unroutedCollector)
	g := &Gateway{registry: registry, resetWait: 10 * time.Second}

	// Logging middleware: records AWS API requests to logCollector. Only
	// installed when there is a collector to read them.
	var serviceHandler http.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if g.resetting.Load() {
			http.Error(w, "DevCloud data reset in progress", http.StatusServiceUnavailable)
			return
		}
		g.maintenance.RLock()
		defer g.maintenance.RUnlock()
		if g.resetting.Load() {
			http.Error(w, "DevCloud data reset in progress", http.StatusServiceUnavailable)
			return
		}
		router.ServeHTTP(w, r)
	})
	if logCollector != nil {
		serviceHandler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			rec := newStatusRecorder(w)
			serviceHandlerBase := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if g.resetting.Load() {
					http.Error(w, "DevCloud data reset in progress", http.StatusServiceUnavailable)
					return
				}
				g.maintenance.RLock()
				defer g.maintenance.RUnlock()
				if g.resetting.Load() {
					http.Error(w, "DevCloud data reset in progress", http.StatusServiceUnavailable)
					return
				}
				router.ServeHTTP(w, r)
			})
			serviceHandlerBase.ServeHTTP(rec, r)
			// IdentityMiddleware runs before this handler, so the region here is
			// what the caller signed for — empty for an unsigned client.
			id, _ := auth.FromContext(r.Context())
			logCollector.Add(admin.RequestLog{
				Method:    r.Method,
				Path:      r.URL.Path,
				Status:    rec.statusCode,
				Duration:  time.Since(start).String(),
				Timestamp: start,
				Service:   detectService(r.URL.Path),
				Region:    id.Region,
			})
		})
	}

	// IdentityMiddleware is innermost so the identity is on the context before
	// anything that reads it — the log collector above, and every plugin.
	awsHandler := ChainMiddleware(serviceHandler,
		CORSMiddleware,
		RequestIDMiddleware,
		RequestLoggerMiddleware,
		IdentityMiddleware,
	)

	// Top-level mux: admin API takes priority; everything else is an AWS API call.
	mux := http.NewServeMux()
	mux.Handle("/devcloud/api/", adminAPI)
	mux.Handle("/", awsHandler)

	srv := &http.Server{
		Addr: fmt.Sprintf(":%d", port),
		// Outermost, since hasSlashesInKey can read the body to find the service.
		Handler: BodyLimitMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if hasSlashesInKey(r) {
				awsHandler.ServeHTTP(w, r)
				return
			}
			mux.ServeHTTP(w, r)
		})),
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       5 * time.Minute,
		IdleTimeout:       120 * time.Second,
	}

	g.server = srv
	return g
}

// hasSlashesInKey reports whether r names an object such as "a//b". ServeMux
// would redirect it to "a/b", which is another object. Paths with dot segments
// stay with ServeMux, which keeps them from every service.
func hasSlashesInKey(r *http.Request) bool {
	if !strings.Contains(r.URL.Path, "//") || strings.HasPrefix(r.URL.Path, "//") {
		return false
	}
	for _, segment := range strings.Split(r.URL.Path, "/") {
		if segment == "." || segment == ".." {
			return false
		}
	}
	_, service := DetectProtocol(r)
	return service == "s3" || service == "blob" || service == "gcs"
}

// WithMaintenance blocks new AWS API requests while fn runs. Admin routes are
// intentionally left available so DELETE /devcloud/api/data can complete.
//
// It gives up without running fn if the requests in progress do not finish in
// time. A client that stops reading its response would otherwise keep every
// other client out until it disconnects.
func (g *Gateway) WithMaintenance(fn func() error) error {
	g.resetMu.Lock()
	defer g.resetMu.Unlock()
	g.resetting.Store(true)
	defer g.resetting.Store(false)
	resume := g.drain()
	for deadline := time.Now().Add(g.resetWait); !g.maintenance.TryLock(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			resume()
			return fmt.Errorf("requests still in progress after %s", g.resetWait)
		}
	}
	defer g.maintenance.Unlock()
	return fn()
}

// drain ends requests that are waiting for an event, and makes later ones not
// wait until resume is called.
func (g *Gateway) drain() (resume func()) {
	var resumes []func()
	for _, id := range g.registry.ActiveServices() {
		if p, ok := g.registry.Get(id); ok {
			if d, ok := p.(plugin.Drainer); ok {
				resumes = append(resumes, d.Drain())
			}
		}
	}
	return func() {
		for _, r := range resumes {
			r()
		}
	}
}

// detectService attempts to identify the AWS service from a request path.
// It returns an empty string when the service cannot be determined.
func detectService(path string) string {
	// Strip leading slash and take the first path segment.
	trimmed := strings.TrimPrefix(path, "/")
	if trimmed == "" {
		return "s3"
	}
	parts := strings.SplitN(trimmed, "/", 2)
	return parts[0]
}

// Start begins accepting connections. It blocks until the server is stopped
// and returns http.ErrServerClosed on a clean shutdown.
func (g *Gateway) Start() error {
	return g.server.ListenAndServe()
}

// Shutdown gracefully stops the server, waiting for in-flight requests to
// complete or until ctx is cancelled.
func (g *Gateway) Shutdown(ctx context.Context) error {
	g.drain()
	return g.server.Shutdown(ctx)
}
