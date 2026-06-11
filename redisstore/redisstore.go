// Package redisstore implements idem's reserve→complete SPI on top of Redis,
// making idempotency correct across a fleet of nodes sharing one Redis.
//
// A single key holds a small JSON document describing one of two states:
//
//   - reserved:  {"state":"reserved"}            — a node is running the work.
//   - completed: {"state":"done","rec":{...}}    — the cached final response.
//
// Reserve is atomic via a Lua script: if no value exists it writes the reserved
// marker with a lease TTL and reports "reserved"; if a reserved marker exists it
// reports "in progress"; if a completed marker exists it returns the cached
// record. This guarantees exactly one concurrent caller per key wins the slot.
package redisstore

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/hpower2/idem"
)

// Store is a Redis-backed idem.ReserveStore.
type Store struct {
	rdb    redis.Cmdable
	prefix string
}

// Option configures a Store.
type Option func(*Store)

// WithPrefix namespaces all keys (default "idem:").
func WithPrefix(p string) Option { return func(s *Store) { s.prefix = p } }

// New returns a Store using the given Redis client.
func New(rdb redis.Cmdable, opts ...Option) *Store {
	s := &Store{rdb: rdb, prefix: "idem:"}
	for _, o := range opts {
		o(s)
	}
	return s
}

func (s *Store) k(key string) string { return s.prefix + key }

// wire is the JSON document stored at a key.
type wire struct {
	State string   `json:"state"` // "reserved" or "done"
	Rec   *recJSON `json:"rec,omitempty"`
}

// recJSON is the serializable form of idem.Record.
type recJSON struct {
	Status      int         `json:"status"`
	Header      http.Header `json:"header"`
	Body        []byte      `json:"body"`
	Fingerprint string      `json:"fingerprint,omitempty"`
}

func toRec(r *recJSON) idem.Record {
	if r == nil {
		return idem.Record{}
	}
	return idem.Record{
		Status:      r.Status,
		Header:      r.Header,
		Body:        r.Body,
		Fingerprint: r.Fingerprint,
	}
}

func fromRec(rec idem.Record) *recJSON {
	return &recJSON{
		Status:      rec.Status,
		Header:      rec.Header,
		Body:        rec.Body,
		Fingerprint: rec.Fingerprint,
	}
}

// reserveScript atomically claims a key.
//
// KEYS[1] = key
// ARGV[1] = reserved marker JSON
// ARGV[2] = lease milliseconds
//
// Returns: {"reserved"} | {"inprogress"} | {"done", <stored-json>}
var reserveScript = redis.NewScript(`
local cur = redis.call("GET", KEYS[1])
if cur == false then
  redis.call("SET", KEYS[1], ARGV[1], "PX", tonumber(ARGV[2]))
  return {"reserved"}
end
local ok, doc = pcall(cjson.decode, cur)
if ok and doc["state"] == "done" then
  return {"done", cur}
end
return {"inprogress"}
`)

// Reserve implements idem.ReserveStore.
func (s *Store) Reserve(key string, lease time.Duration) (idem.Record, idem.ReserveStatus, error) {
	return s.ReserveContext(context.Background(), key, lease)
}

// ReserveContext is Reserve with a caller-supplied context.
func (s *Store) ReserveContext(ctx context.Context, key string, lease time.Duration) (idem.Record, idem.ReserveStatus, error) {
	marker, err := json.Marshal(wire{State: "reserved"})
	if err != nil {
		return idem.Record{}, 0, err
	}
	leaseMS := lease.Milliseconds()
	if leaseMS <= 0 {
		leaseMS = 1 // never write a non-positive PX
	}

	res, err := reserveScript.Run(ctx, s.rdb, []string{s.k(key)}, marker, leaseMS).Result()
	if err != nil {
		return idem.Record{}, 0, err
	}
	arr, ok := res.([]interface{})
	if !ok || len(arr) == 0 {
		return idem.Record{}, 0, fmt.Errorf("redisstore: unexpected script result %T", res)
	}
	tag, _ := arr[0].(string)
	switch tag {
	case "reserved":
		return idem.Record{}, idem.StatusReserved, nil
	case "inprogress":
		return idem.Record{}, idem.StatusInProgress, nil
	case "done":
		raw, _ := arr[1].(string)
		var doc wire
		if err := json.Unmarshal([]byte(raw), &doc); err != nil {
			return idem.Record{}, 0, err
		}
		return toRec(doc.Rec), idem.StatusCompleted, nil
	default:
		return idem.Record{}, 0, fmt.Errorf("redisstore: unknown status %q", tag)
	}
}

// Complete implements idem.ReserveStore.
func (s *Store) Complete(key string, rec idem.Record, ttl time.Duration) error {
	return s.CompleteContext(context.Background(), key, rec, ttl)
}

// CompleteContext is Complete with a caller-supplied context.
func (s *Store) CompleteContext(ctx context.Context, key string, rec idem.Record, ttl time.Duration) error {
	doc, err := json.Marshal(wire{State: "done", Rec: fromRec(rec)})
	if err != nil {
		return err
	}
	if ttl > 0 {
		return s.rdb.Set(ctx, s.k(key), doc, ttl).Err()
	}
	return s.rdb.Set(ctx, s.k(key), doc, 0).Err()
}

var _ idem.ReserveStore = (*Store)(nil)
