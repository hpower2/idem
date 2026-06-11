// Package idem provides drop-in HTTP middleware that makes unsafe requests
// (POST/PUT/PATCH/DELETE) safely retryable using idempotency keys.
//
// A client sends a unique value in the Idempotency-Key header. The first
// request executes normally and its response is cached. Any retry carrying the
// same key short-circuits to the cached response instead of running the handler
// again — so a network hiccup never causes a double charge, double order, etc.
package idem

import (
	"bytes"
	"net/http"
	"sync"
	"time"
)

// Record is a captured HTTP response keyed by an idempotency key.
type Record struct {
	Status int
	Header http.Header
	Body   []byte
}

// Store persists idempotency records. Implementations must be safe for
// concurrent use.
type Store interface {
	// Get returns the record stored under key, or ok=false if absent/expired.
	Get(key string) (Record, bool)
	// Set stores rec under key for at most ttl (ttl<=0 means no expiry).
	Set(key string, rec Record, ttl time.Duration)
}

// Option configures a Middleware.
type Option func(*Middleware)

// WithHeader sets the header carrying the idempotency key.
// Defaults to "Idempotency-Key".
func WithHeader(name string) Option { return func(m *Middleware) { m.header = name } }

// WithTTL sets how long records are retained. Defaults to 24h.
func WithTTL(d time.Duration) Option { return func(m *Middleware) { m.ttl = d } }

// WithCachePredicate controls which responses are cached. By default any
// response with status < 500 is cached (server errors are left retryable).
func WithCachePredicate(fn func(status int) bool) Option {
	return func(m *Middleware) { m.cacheable = fn }
}

// Middleware wraps handlers with idempotency-key replay protection.
type Middleware struct {
	store     Store
	header    string
	ttl       time.Duration
	cacheable func(int) bool

	mu    sync.Mutex
	locks map[string]*sync.Mutex
}

// New builds a Middleware backed by store.
func New(store Store, opts ...Option) *Middleware {
	m := &Middleware{
		store:     store,
		header:    "Idempotency-Key",
		ttl:       24 * time.Hour,
		cacheable: func(s int) bool { return s < 500 },
		locks:     map[string]*sync.Mutex{},
	}
	for _, o := range opts {
		o(m)
	}
	return m
}

// keyLock returns a per-key mutex so concurrent requests with the same key are
// serialized: the first executes, the rest read the cached result.
func (m *Middleware) keyLock(key string) *sync.Mutex {
	m.mu.Lock()
	defer m.mu.Unlock()
	l, ok := m.locks[key]
	if !ok {
		l = &sync.Mutex{}
		m.locks[key] = l
	}
	return l
}

// Handler returns next wrapped with idempotency handling. Requests without a
// key, and safe methods (GET/HEAD/OPTIONS), pass straight through.
func (m *Middleware) Handler(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := r.Header.Get(m.header)
		if key == "" || isSafe(r.Method) {
			next.ServeHTTP(w, r)
			return
		}

		lock := m.keyLock(key)
		lock.Lock()
		defer lock.Unlock()

		if rec, ok := m.store.Get(key); ok {
			writeRecord(w, rec)
			return
		}

		rc := &recorder{header: http.Header{}}
		next.ServeHTTP(rc, r)
		rec := rc.record()

		if m.cacheable(rec.Status) {
			m.store.Set(key, rec, m.ttl)
		}
		writeRecord(w, rec)
	})
}

func isSafe(method string) bool {
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodOptions:
		return true
	}
	return false
}

func writeRecord(w http.ResponseWriter, rec Record) {
	for k, vs := range rec.Header {
		for _, v := range vs {
			w.Header().Add(k, v)
		}
	}
	if rec.Status == 0 {
		rec.Status = http.StatusOK
	}
	w.WriteHeader(rec.Status)
	_, _ = w.Write(rec.Body)
}

// recorder buffers a handler's response so it can be cached then replayed.
type recorder struct {
	header http.Header
	status int
	buf    bytes.Buffer
}

func (rc *recorder) Header() http.Header { return rc.header }

func (rc *recorder) WriteHeader(status int) {
	if rc.status == 0 {
		rc.status = status
	}
}

func (rc *recorder) Write(b []byte) (int, error) {
	if rc.status == 0 {
		rc.status = http.StatusOK
	}
	return rc.buf.Write(b)
}

func (rc *recorder) record() Record {
	h := make(http.Header, len(rc.header))
	for k, vs := range rc.header {
		h[k] = append([]string(nil), vs...)
	}
	status := rc.status
	if status == 0 {
		status = http.StatusOK
	}
	return Record{Status: status, Header: h, Body: append([]byte(nil), rc.buf.Bytes()...)}
}
