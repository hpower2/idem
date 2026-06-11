package idem

import (
	"sync"
	"time"
)

// MemoryStore is an in-process Store with lazy TTL expiry. Suitable for single
// instances and tests; use a shared store (Redis, SQL) across a fleet.
type MemoryStore struct {
	mu      sync.Mutex
	entries map[string]entry
	// reservations backs the reserve→complete protocol (see reserve.go).
	reservations map[string]reserveState
	now          func() time.Time
}

type entry struct {
	rec     Record
	expires time.Time // zero means no expiry
}

// NewMemoryStore returns an empty MemoryStore.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		entries:      map[string]entry{},
		reservations: map[string]reserveState{},
		now:          time.Now,
	}
}

// Get implements Store.
func (s *MemoryStore) Get(key string) (Record, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.entries[key]
	if !ok {
		return Record{}, false
	}
	if !e.expires.IsZero() && s.now().After(e.expires) {
		delete(s.entries, key)
		return Record{}, false
	}
	return e.rec, true
}

// Set implements Store.
func (s *MemoryStore) Set(key string, rec Record, ttl time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e := entry{rec: rec}
	if ttl > 0 {
		e.expires = s.now().Add(ttl)
	}
	s.entries[key] = e
}
