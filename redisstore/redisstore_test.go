package redisstore

import (
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"github.com/hpower2/idem"
)

func newTestStore(t *testing.T) (*Store, *miniredis.Miniredis) {
	t.Helper()
	mr, err := miniredis.Run()
	if err != nil {
		t.Fatalf("miniredis: %v", err)
	}
	t.Cleanup(mr.Close)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	return New(rdb), mr
}

func TestReserveCompleteLifecycle(t *testing.T) {
	s, _ := newTestStore(t)

	_, st, err := s.Reserve("k", time.Minute)
	if err != nil {
		t.Fatalf("reserve: %v", err)
	}
	if st != idem.StatusReserved {
		t.Fatalf("first reserve = %v, want reserved", st)
	}

	_, st, err = s.Reserve("k", time.Minute)
	if err != nil {
		t.Fatalf("reserve: %v", err)
	}
	if st != idem.StatusInProgress {
		t.Fatalf("second reserve = %v, want in progress", st)
	}

	want := idem.Record{
		Status:      http.StatusCreated,
		Header:      http.Header{"Content-Type": {"application/json"}},
		Body:        []byte(`{"id":7}`),
		Fingerprint: "fp123",
	}
	if err := s.Complete("k", want, time.Minute); err != nil {
		t.Fatalf("complete: %v", err)
	}

	got, st, err := s.Reserve("k", time.Minute)
	if err != nil {
		t.Fatalf("reserve: %v", err)
	}
	if st != idem.StatusCompleted {
		t.Fatalf("post-complete reserve = %v, want completed", st)
	}
	if got.Status != want.Status || string(got.Body) != string(want.Body) ||
		got.Fingerprint != want.Fingerprint || got.Header.Get("Content-Type") != "application/json" {
		t.Fatalf("replayed record mismatch: %+v", got)
	}
}

func TestReserveLeaseExpiry(t *testing.T) {
	s, mr := newTestStore(t)

	_, st, _ := s.Reserve("k", 10*time.Second)
	if st != idem.StatusReserved {
		t.Fatalf("reserve = %v, want reserved", st)
	}
	mr.FastForward(5 * time.Second)
	_, st, _ = s.Reserve("k", 10*time.Second)
	if st != idem.StatusInProgress {
		t.Fatalf("reserve = %v, want in progress", st)
	}
	// Lease expires (holder crashed) -> a new caller may reserve.
	mr.FastForward(6 * time.Second)
	_, st, _ = s.Reserve("k", 10*time.Second)
	if st != idem.StatusReserved {
		t.Fatalf("post-lease reserve = %v, want reserved", st)
	}
}

func TestCompletedTTLExpiry(t *testing.T) {
	s, mr := newTestStore(t)
	_, _, _ = s.Reserve("k", time.Minute)
	if err := s.Complete("k", idem.Record{Status: 200}, 10*time.Second); err != nil {
		t.Fatalf("complete: %v", err)
	}
	mr.FastForward(11 * time.Second)
	_, st, _ := s.Reserve("k", time.Minute)
	if st != idem.StatusReserved {
		t.Fatalf("after TTL expiry reserve = %v, want reserved", st)
	}
}

// TestConcurrentDuplicate asserts that under a burst of concurrent Reserve
// calls for the same key, exactly one observes StatusReserved and the rest see
// in-progress (none error).
func TestConcurrentDuplicate(t *testing.T) {
	s, _ := newTestStore(t)
	const n = 50
	var reserved, inProgress int32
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
			switch st {
			case idem.StatusReserved:
				atomic.AddInt32(&reserved, 1)
			case idem.StatusInProgress:
				atomic.AddInt32(&inProgress, 1)
			default:
				t.Errorf("unexpected status %v", st)
			}
		}()
	}
	close(start)
	wg.Wait()

	if r := atomic.LoadInt32(&reserved); r != 1 {
		t.Fatalf("%d goroutines reserved, want exactly 1", r)
	}
	if ip := atomic.LoadInt32(&inProgress); ip != n-1 {
		t.Fatalf("%d goroutines in progress, want %d", ip, n-1)
	}
}

func TestPrefixIsolation(t *testing.T) {
	mr, err := miniredis.Run()
	if err != nil {
		t.Fatalf("miniredis: %v", err)
	}
	t.Cleanup(mr.Close)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })

	a := New(rdb, WithPrefix("a:"))
	b := New(rdb, WithPrefix("b:"))

	_, st, _ := a.Reserve("k", time.Minute)
	if st != idem.StatusReserved {
		t.Fatalf("a reserve = %v, want reserved", st)
	}
	// Same logical key under a different prefix is independent.
	_, st, _ = b.Reserve("k", time.Minute)
	if st != idem.StatusReserved {
		t.Fatalf("b reserve = %v, want reserved", st)
	}
}
