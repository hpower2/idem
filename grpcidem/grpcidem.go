// Package grpcidem provides a gRPC UnaryServerInterceptor that applies idem's
// reserve→complete idempotency guarantee to unary RPCs.
//
// A client sends an idempotency key in request metadata. The first call for a
// key runs the handler and the (proto) response is cached; concurrent or later
// calls with the same key replay the cached response instead of re-running the
// handler — so a retried RPC never causes a duplicate side effect.
package grpcidem

import (
	"context"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/hpower2/idem"
)

// DefaultMetadataKey is the metadata key carrying the idempotency value.
const DefaultMetadataKey = "idempotency-key"

// config holds interceptor options.
type config struct {
	mdKey       string
	ttl         time.Duration
	lease       time.Duration
	waitBackoff time.Duration
	maxWait     time.Duration
}

// Option configures the interceptor.
type Option func(*config)

// WithMetadataKey sets the metadata key (default "idempotency-key").
func WithMetadataKey(k string) Option { return func(c *config) { c.mdKey = k } }

// WithTTL sets how long a completed result is cached (default 24h).
func WithTTL(d time.Duration) Option { return func(c *config) { c.ttl = d } }

// WithLease sets the reservation lease — the window in which the owning call is
// expected to finish before another caller may re-reserve (default 30s).
func WithLease(d time.Duration) Option { return func(c *config) { c.lease = d } }

// WithWait sets how an in-progress duplicate waits for the owner's result: it
// polls every backoff up to maxWait, then fails with codes.Aborted. Set maxWait
// to 0 to fail fast with "in progress" instead of waiting (default backoff 5ms,
// maxWait 5s).
func WithWait(backoff, maxWait time.Duration) Option {
	return func(c *config) { c.waitBackoff, c.maxWait = backoff, maxWait }
}

// interceptor carries config plus a registry of reply message types learned per
// RPC method, so a cached response can be decoded back into the right concrete
// type when replayed without re-running the handler.
type interceptor struct {
	cfg   config
	store idem.ReserveStore

	mu          sync.RWMutex
	replyByFull map[string]protoreflect.MessageType
}

// UnaryServerInterceptor returns a grpc.UnaryServerInterceptor backed by store.
//
// store must implement idem.ReserveStore (e.g. idem.NewMemoryStore() or the
// Redis store). Calls without an idempotency-key in metadata pass straight
// through unguarded.
func UnaryServerInterceptor(store idem.ReserveStore, opts ...Option) grpc.UnaryServerInterceptor {
	c := config{
		mdKey:       DefaultMetadataKey,
		ttl:         24 * time.Hour,
		lease:       30 * time.Second,
		waitBackoff: 5 * time.Millisecond,
		maxWait:     5 * time.Second,
	}
	for _, o := range opts {
		o(&c)
	}
	ic := &interceptor{
		cfg:         c,
		store:       store,
		replyByFull: map[string]protoreflect.MessageType{},
	}
	return ic.intercept
}

func (ic *interceptor) intercept(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
	key := metadataValue(ctx, ic.cfg.mdKey)
	if key == "" {
		return handler(ctx, req)
	}
	// Scope the key by full method so the same key on different RPCs cannot
	// collide.
	scoped := info.FullMethod + "\x00" + key

	deadline := time.Now().Add(ic.cfg.maxWait)
	for {
		rec, st, err := ic.store.Reserve(scoped, ic.cfg.lease)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "idem: reserve failed: %v", err)
		}
		switch st {
		case idem.StatusCompleted:
			return ic.decodeReply(info.FullMethod, rec)

		case idem.StatusInProgress:
			if ic.cfg.maxWait <= 0 || time.Now().After(deadline) {
				return nil, status.Error(codes.Aborted, "idem: request with this idempotency key is already in progress")
			}
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(ic.cfg.waitBackoff):
			}
			continue

		case idem.StatusReserved:
			resp, herr := handler(ctx, req)
			if herr != nil {
				// Do not cache failures: leave the lease to expire so the RPC stays
				// retryable, and surface the handler error.
				return nil, herr
			}
			msg, ok := resp.(proto.Message)
			if !ok {
				return nil, status.Errorf(codes.Internal, "idem: response %T is not a proto.Message", resp)
			}
			b, encErr := proto.Marshal(msg)
			if encErr != nil {
				return nil, status.Errorf(codes.Internal, "idem: encode reply failed: %v", encErr)
			}
			ic.rememberReplyType(info.FullMethod, msg)
			if cErr := ic.store.Complete(scoped, idem.Record{Status: int(codes.OK), Body: b}, ic.cfg.ttl); cErr != nil {
				return nil, status.Errorf(codes.Internal, "idem: complete failed: %v", cErr)
			}
			return resp, nil

		default:
			return nil, status.Errorf(codes.Internal, "idem: unknown reserve status %v", st)
		}
	}
}

func (ic *interceptor) rememberReplyType(fullMethod string, msg proto.Message) {
	mt := msg.ProtoReflect().Type()
	ic.mu.Lock()
	ic.replyByFull[fullMethod] = mt
	ic.mu.Unlock()
}

func (ic *interceptor) decodeReply(fullMethod string, rec idem.Record) (interface{}, error) {
	ic.mu.RLock()
	mt, ok := ic.replyByFull[fullMethod]
	ic.mu.RUnlock()
	if !ok {
		return nil, status.Error(codes.Internal, "idem: no known reply type for cached replay")
	}
	out := mt.New().Interface()
	if err := proto.Unmarshal(rec.Body, out); err != nil {
		return nil, status.Errorf(codes.Internal, "idem: decode reply failed: %v", err)
	}
	return out, nil
}

func metadataValue(ctx context.Context, key string) string {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return ""
	}
	vals := md.Get(key)
	if len(vals) == 0 {
		return ""
	}
	return vals[0]
}
