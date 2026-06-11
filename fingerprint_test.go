package idem

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

// TestFingerprintMismatchReturns422 asserts that reusing a key with a different
// body is rejected with 422 and does not run the handler a second time.
func TestFingerprintMismatchReturns422(t *testing.T) {
	var calls int32
	h := New(NewMemoryStore()).Handler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&calls, 1)
		w.WriteHeader(http.StatusCreated)
		_, _ = io.WriteString(w, "ok")
	}))

	do := func(body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/charge", strings.NewReader(body))
		req.Header.Set("Idempotency-Key", "same-key")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	first := do(`{"amount":100}`)
	if first.Code != http.StatusCreated {
		t.Fatalf("first status = %d, want 201", first.Code)
	}

	second := do(`{"amount":999}`) // different payload, same key
	if second.Code != http.StatusUnprocessableEntity {
		t.Fatalf("mismatch status = %d, want 422", second.Code)
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("handler ran %d times, want 1 (422 must not run handler)", got)
	}
}

// TestFingerprintSameBodyReplays asserts identical key+body replays the cache.
func TestFingerprintSameBodyReplays(t *testing.T) {
	var calls int32
	h := New(NewMemoryStore()).Handler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&calls, 1)
		w.WriteHeader(http.StatusCreated)
	}))
	do := func() *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/charge", strings.NewReader(`{"amount":100}`))
		req.Header.Set("Idempotency-Key", "k")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}
	a, b := do(), do()
	if a.Code != http.StatusCreated || b.Code != http.StatusCreated {
		t.Fatalf("statuses %d/%d, want 201/201", a.Code, b.Code)
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("handler ran %d times, want 1", got)
	}
}

// TestBodyReReadableByHandler asserts the wrapped handler sees the full body
// even though the middleware reads it first to fingerprint.
func TestBodyReReadableByHandler(t *testing.T) {
	const payload = `{"amount":4242}`
	var seen string
	h := New(NewMemoryStore()).Handler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		seen = string(b)
		w.WriteHeader(http.StatusOK)
	}))
	req := httptest.NewRequest(http.MethodPost, "/charge", strings.NewReader(payload))
	req.Header.Set("Idempotency-Key", "k")
	h.ServeHTTP(httptest.NewRecorder(), req)
	if seen != payload {
		t.Fatalf("handler saw body %q, want %q", seen, payload)
	}
}
