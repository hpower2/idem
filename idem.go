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
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/http"
	"sync"
	"time"
)

// Record is a captured HTTP response keyed by an idempotency key.
type Record struct {
	Status int
	Header http.Header
	Body   []byte
	// Fingerprint is a hash of the originating request (method+path+body). It
	// lets a Store detect when the same idempotency key is reused with a
	// different payload, which the middleware rejects with 422. Empty when
	// fingerprinting is not in use.
	Fingerprint string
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
	locks map[string]*lockEntry
}

// lockEntry is a reference-counted per-key mutex. refs counts the number of
// goroutines that have acquired (or are waiting on) the entry; when it returns
// to zero the entry is evicted so the locks map stays bounded by the number of
// in-flight keys rather than growing forever.
type lockEntry struct {
	mu   sync.Mutex
	refs int
}

// New builds a Middleware backed by store.
func New(store Store, opts ...Option) *Middleware {
	m := &Middleware{
		store:     store,
		header:    "Idempotency-Key",
		ttl:       24 * time.Hour,
		cacheable: func(s int) bool { return s < 500 },
		locks:     map[string]*lockEntry{},
	}
	for _, o := range opts {
		o(m)
	}
	return m
}

// lockKey acquires the per-key mutex so concurrent requests with the same key
// are serialized: the first executes, the rest read the cached result. It bumps
// the entry's reference count under m.mu, then blocks on the entry's mutex. The
// returned function MUST be called to release the lock; it decrements the
// reference count and evicts the entry when the last holder leaves, keeping the
// locks map bounded.
func (m *Middleware) lockKey(key string) (unlock func()) {
	m.mu.Lock()
	e, ok := m.locks[key]
	if !ok {
		e = &lockEntry{}
		m.locks[key] = e
	}
	e.refs++
	m.mu.Unlock()

	e.mu.Lock()

	return func() {
		e.mu.Unlock()
		m.mu.Lock()
		e.refs--
		if e.refs == 0 {
			delete(m.locks, key)
		}
		m.mu.Unlock()
	}
}

// lockCount reports the number of live per-key lock entries. Used by tests to
// assert the map stays bounded (returns to ~0 after work drains).
func (m *Middleware) lockCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.locks)
}

// fingerprint reads and buffers r.Body, replaces it with a fresh reader so the
// wrapped handler still sees the full body, and returns a sha256 hex digest of
// method + path + body. The digest lets the middleware detect an idempotency
// key reused with a different request payload.
func (m *Middleware) fingerprint(r *http.Request) (string, error) {
	var body []byte
	if r.Body != nil {
		b, err := io.ReadAll(r.Body)
		_ = r.Body.Close()
		if err != nil {
			return "", err
		}
		body = b
		r.Body = io.NopCloser(bytes.NewReader(body))
	}

	h := sha256.New()
	io.WriteString(h, r.Method)
	h.Write([]byte{0})
	io.WriteString(h, r.URL.Path)
	h.Write([]byte{0})
	h.Write(body)
	return hex.EncodeToString(h.Sum(nil)), nil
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

		// Buffer the body up front so we can both fingerprint it and hand a
		// fresh, re-readable copy to the wrapped handler.
		fp, err := m.fingerprint(r)
		if err != nil {
			http.Error(w, "idem: failed to read request body", http.StatusBadRequest)
			return
		}

		unlock := m.lockKey(key)
		defer unlock()

		if rec, ok := m.store.Get(key); ok {
			// Same key reused with a different payload: reject without running
			// the handler, per the idempotency spec.
			if rec.Fingerprint != "" && fp != "" && rec.Fingerprint != fp {
				http.Error(w, "idem: idempotency key reused with a different request payload", http.StatusUnprocessableEntity)
				return
			}
			writeRecord(w, rec)
			return
		}

		rc := &recorder{header: http.Header{}}
		next.ServeHTTP(rc, r)
		rec := rc.record()
		rec.Fingerprint = fp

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
