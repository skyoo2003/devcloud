// SPDX-License-Identifier: Apache-2.0

package gateway

import (
	"crypto/rand"
	"encoding/hex"
	"log/slog"
	"net/http"
	"time"

	"github.com/skyoo2003/devcloud/internal/auth"
)

// Middleware is a function that wraps an http.Handler to add behaviour.
type Middleware func(http.Handler) http.Handler

// ChainMiddleware applies middlewares to h in reverse order so that the first
// middleware in the list is the outermost (first to execute).
func ChainMiddleware(h http.Handler, middlewares ...Middleware) http.Handler {
	for i := len(middlewares) - 1; i >= 0; i-- {
		h = middlewares[i](h)
	}
	return h
}

// statusRecorder wraps http.ResponseWriter to capture the HTTP status code and,
// from the router, the service the request went to.
type statusRecorder struct {
	http.ResponseWriter
	statusCode int
	service    string
}

func newStatusRecorder(w http.ResponseWriter) *statusRecorder {
	return &statusRecorder{ResponseWriter: w, statusCode: http.StatusOK}
}

func (sr *statusRecorder) WriteHeader(code int) {
	sr.statusCode = code
	sr.ResponseWriter.WriteHeader(code)
}

// RequestLoggerMiddleware logs the HTTP method, path, status code, and
// request duration using the standard slog package.
func RequestLoggerMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := newStatusRecorder(w)
		next.ServeHTTP(rec, r)
		slog.Info("request",
			"method", r.Method,
			"path", r.URL.Path,
			"status", rec.statusCode,
			"duration", time.Since(start),
		)
	})
}

// IdentityMiddleware attaches the caller's claimed identity to the request
// context, so any plugin can read the region or access key the SDK signed with
// via auth.FromContext.
//
// It never rejects: an unrecognized or absent credential leaves the context
// untouched and the request proceeds, which is the documented behaviour of a
// server that accepts any credentials (docs/compatibility-policy.md).
func IdentityMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if id, ok := auth.Identify(r); ok {
			r = r.WithContext(auth.NewContext(r.Context(), id))
		}
		next.ServeHTTP(w, r)
	})
}

// RequestIDMiddleware attaches a unique X-Amz-Request-Id header to every response.
func RequestIDMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var b [8]byte
		rand.Read(b[:]) //nolint:errcheck
		requestID := hex.EncodeToString(b[:])
		w.Header().Set("X-Amz-Request-Id", requestID)
		next.ServeHTTP(w, r)
	})
}

// maxBodySize is generous enough for S3 uploads and Lambda code zips. It is a
// variable for the tests.
var maxBodySize int64 = 256 << 20 // 256 MiB

// BodyLimitMiddleware restricts the request body size to prevent memory exhaustion.
func BodyLimitMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Body = http.MaxBytesReader(w, r.Body, maxBodySize)
		next.ServeHTTP(w, r)
	})
}

// CORSMiddleware adds permissive CORS headers required for browser-based AWS SDK clients.
func CORSMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, PUT, POST, PATCH, DELETE, HEAD, OPTIONS")
		w.Header().Set("Access-Control-Expose-Headers", "*")
		// Echoed, since "*" does not cover Authorization.
		if requested := r.Header.Get("Access-Control-Request-Headers"); requested != "" {
			w.Header().Set("Access-Control-Allow-Headers", requested)
		}
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusOK)
			return
		}
		next.ServeHTTP(w, r)
	})
}
