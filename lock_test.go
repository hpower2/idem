package idem

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
)

// TestLockMapBounded hammers many distinct keys concurrently and asserts the
// internal per-key lock map drains back to zero entries afterwards, proving the
// reference-counted eviction does not leak.
func TestLockMapBounded(t *testing.T) {
	m := New(NewMemoryStore())
	h := m.Handler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	const keys = 2000
	const dupPerKey = 4
	var wg sync.WaitGroup
	for i := 0; i < keys; i++ {
		key := fmt.Sprintf("key-%d", i)
		for j := 0; j < dupPerKey; j++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				req := httptest.NewRequest(http.MethodPost, "/x", nil)
				req.Header.Set("Idempotency-Key", key)
				h.ServeHTTP(httptest.NewRecorder(), req)
			}()
		}
	}
	wg.Wait()

	if n := m.lockCount(); n != 0 {
		t.Fatalf("lock map has %d entries after drain, want 0 (leak)", n)
	}
}

// TestLockSerializesConcurrentSameKey asserts concurrent requests with the same
// key run the handler exactly once.
func TestLockSerializesConcurrentSameKey(t *testing.T) {
	m := New(NewMemoryStore())
	var mu sync.Mutex
	calls := 0
	h := m.Handler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		calls++
		mu.Unlock()
		w.WriteHeader(http.StatusCreated)
	}))

	const n = 50
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			req := httptest.NewRequest(http.MethodPost, "/x", nil)
			req.Header.Set("Idempotency-Key", "shared")
			h.ServeHTTP(httptest.NewRecorder(), req)
		}()
	}
	wg.Wait()

	mu.Lock()
	got := calls
	mu.Unlock()
	if got != 1 {
		t.Fatalf("handler ran %d times for one key, want 1", got)
	}
	if n := m.lockCount(); n != 0 {
		t.Fatalf("lock map has %d entries after drain, want 0", n)
	}
}
