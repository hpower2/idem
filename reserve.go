package idem

import (
	"time"
)

// ReserveStatus is the outcome of a Reserve call.
type ReserveStatus int

const (
	// StatusReserved means this caller now owns the in-flight slot for the key
	// and is responsible for running the work and calling Complete.
	StatusReserved ReserveStatus = iota
	// StatusInProgress means another caller has already reserved the key and is
	// still running the work; no completed result is available yet.
	StatusInProgress
	// StatusCompleted means the work for this key already finished and the
	// returned Record holds the cached result.
	StatusCompleted
)

func (s ReserveStatus) String() string {
	switch s {
	case StatusReserved:
		return "reserved"
	case StatusInProgress:
		return "in progress"
	case StatusCompleted:
		return "completed"
	default:
		return "unknown"
	}
}

// ReserveStore is the reserve→complete SPI that makes idempotency correct
// across a fleet. A single atomic Reserve decides whether the caller should run
// the work (StatusReserved), wait/return "in progress" (StatusInProgress), or
// replay a cached result (StatusCompleted). The owning caller later calls
// Complete with the final response.
//
// Implementations must be safe for concurrent use and must make Reserve atomic
// (e.g. SETNX+TTL or a Lua script on Redis) so that exactly one concurrent
// caller for a given key observes StatusReserved.
type ReserveStore interface {
	// Reserve atomically attempts to claim key for the caller.
	//
	//   - StatusReserved:   the caller owns the slot; rec is empty. The
	//     reservation is held for at most lease (after which another caller may
	//     reserve again, so the lease should exceed the expected work time).
	//   - StatusInProgress: another caller holds an unexpired reservation; rec is
	//     empty.
	//   - StatusCompleted:  a completed result exists; rec holds it.
	Reserve(key string, lease time.Duration) (rec Record, status ReserveStatus, err error)

	// Complete stores the final response under key for at most ttl (ttl<=0 means
	// no expiry) and clears the in-flight reservation. It is called by the caller
	// that observed StatusReserved.
	Complete(key string, rec Record, ttl time.Duration) error
}

// reserveState is the internal value held by MemoryStore for a key.
type reserveState struct {
	// done reports whether a completed result is present.
	done bool
	rec  Record
	// expires is the deadline for the entry: the lease deadline while reserved,
	// or the TTL deadline once completed. Zero means no expiry.
	expires time.Time
}

// Reserve implements ReserveStore on MemoryStore. It is the in-process
// reference implementation of the reserve→complete protocol.
func (s *MemoryStore) Reserve(key string, lease time.Duration) (Record, ReserveStatus, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()

	if st, ok := s.reservations[key]; ok {
		expired := !st.expires.IsZero() && now.After(st.expires)
		switch {
		case st.done && !expired:
			return st.rec, StatusCompleted, nil
		case !st.done && !expired:
			return Record{}, StatusInProgress, nil
		default:
			// Expired reservation or expired completed result: fall through and
			// let this caller take a fresh reservation.
			delete(s.reservations, key)
		}
	}

	st := reserveState{done: false}
	if lease > 0 {
		st.expires = now.Add(lease)
	}
	s.reservations[key] = st
	return Record{}, StatusReserved, nil
}

// Complete implements ReserveStore on MemoryStore.
func (s *MemoryStore) Complete(key string, rec Record, ttl time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := reserveState{done: true, rec: rec}
	if ttl > 0 {
		st.expires = s.now().Add(ttl)
	}
	s.reservations[key] = st
	return nil
}

// compile-time check that MemoryStore satisfies both SPIs.
var (
	_ Store        = (*MemoryStore)(nil)
	_ ReserveStore = (*MemoryStore)(nil)
)
