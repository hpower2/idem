package idem

import (
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestMemoryReserveCompleteLifecycle(t *testing.T) {
	s := NewMemoryStore()

	// First reserve wins.
	rec, st, err := s.Reserve("k", time.Minute)
	if err != nil {
		t.Fatalf("reserve: %v", err)
	}
	if st != StatusReserved {
		t.Fatalf("first reserve = %v, want reserved", st)
	}
	if rec.Status != 0 {
		t.Fatalf("reserved rec should be empty, got %+v", rec)
	}

	// Second reserve before completion sees in-progress.
	_, st, _ = s.Reserve("k", time.Minute)
	if st != StatusInProgress {
		t.Fatalf("second reserve = %v, want in progress", st)
	}

	// Complete stores the result.
	want := Record{Status: 201, Header: http.Header{"X-A": {"b"}}, Body: []byte("ok")}
	if err := s.Complete("k", want, time.Minute); err != nil {
		t.Fatalf("complete: %v", err)
	}

	// Subsequent reserve replays the cached result.
	got, st, _ := s.Reserve("k", time.Minute)
	if st != StatusCompleted {
		t.Fatalf("post-complete reserve = %v, want completed", st)
	}
	if got.Status != 201 || string(got.Body) != "ok" || got.Header.Get("X-A") != "b" {
		t.Fatalf("replayed record mismatch: %+v", got)
	}
}

func TestMemoryReserveLeaseExpiry(t *testing.T) {
	s := NewMemoryStore()
	cur := time.Unix(0, 0)
	s.now = func() time.Time { return cur }

	_, st, _ := s.Reserve("k", 10*time.Second)
	if st != StatusReserved {
		t.Fatalf("reserve = %v, want reserved", st)
	}
	// Still in progress before lease elapses.
	cur = cur.Add(5 * time.Second)
	_, st, _ = s.Reserve("k", 10*time.Second)
	if st != StatusInProgress {
		t.Fatalf("reserve = %v, want in progress", st)
	}
	// After the lease elapses (holder crashed), a new caller may reserve.
	cur = cur.Add(10 * time.Second)
	_, st, _ = s.Reserve("k", 10*time.Second)
	if st != StatusReserved {
		t.Fatalf("post-lease reserve = %v, want reserved", st)
	}
}

func TestMemoryReserveCompletedTTLExpiry(t *testing.T) {
	s := NewMemoryStore()
	cur := time.Unix(0, 0)
	s.now = func() time.Time { return cur }

	_, _, _ = s.Reserve("k", time.Minute)
	_ = s.Complete("k", Record{Status: 200}, 10*time.Second)

	cur = cur.Add(11 * time.Second)
	_, st, _ := s.Reserve("k", time.Minute)
	if st != StatusReserved {
		t.Fatalf("after TTL expiry reserve = %v, want reserved", st)
	}
}

// TestMemoryReserveConcurrentDuplicate asserts that under a burst of concurrent
// Reserve calls for the same key, exactly one observes StatusReserved.
func TestMemoryReserveConcurrentDuplicate(t *testing.T) {
	s := NewMemoryStore()
	const n = 64
	var reserved int32
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			_, st, err := s.Reserve("dup", time.Minute)
			if err != nil {
				t.Errorf("reserve: %v", err)
				return
			}
			if st == StatusReserved {
				atomic.AddInt32(&reserved, 1)
			}
		}()
	}
	close(start)
	wg.Wait()
	if got := atomic.LoadInt32(&reserved); got != 1 {
		t.Fatalf("%d goroutines observed StatusReserved, want exactly 1", got)
	}
}
