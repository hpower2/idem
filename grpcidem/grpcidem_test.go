package grpcidem

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/hpower2/idem"
)

// We avoid generated stubs by hand-rolling a one-method service descriptor whose
// request and reply are both wrapperspb.StringValue (a real proto.Message). The
// handler appends a monotonically increasing suffix so we can detect whether it
// ran more than once.

const fullMethod = "/idemtest.Echo/Do"

type echoServer struct {
	calls int64
}

func (s *echoServer) do(ctx context.Context, in *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
	n := atomic.AddInt64(&s.calls, 1)
	return wrapperspb.String(in.GetValue() + "#" + itoa(n)), nil
}

func itoa(n int64) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}

func echoHandler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(wrapperspb.StringValue)
	if err := dec(in); err != nil {
		return nil, err
	}
	info := &grpc.UnaryServerInfo{Server: srv, FullMethod: fullMethod}
	h := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(*echoServer).do(ctx, req.(*wrapperspb.StringValue))
	}
	if interceptor == nil {
		return h(ctx, in)
	}
	return interceptor(ctx, in, info, h)
}

var echoDesc = grpc.ServiceDesc{
	ServiceName: "idemtest.Echo",
	HandlerType: (*interface{})(nil),
	Methods: []grpc.MethodDesc{
		{MethodName: "Do", Handler: echoHandler},
	},
	Streams:  []grpc.StreamDesc{},
	Metadata: "idemtest",
}

// invokeDo calls the Do method over the given client connection.
func invokeDo(ctx context.Context, cc *grpc.ClientConn, in *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
	out := new(wrapperspb.StringValue)
	err := cc.Invoke(ctx, fullMethod, in, out)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func dialBufconn(t *testing.T, interceptor grpc.UnaryServerInterceptor, srv *echoServer) *grpc.ClientConn {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	s := grpc.NewServer(grpc.UnaryInterceptor(interceptor))
	s.RegisterService(&echoDesc, srv)
	go func() { _ = s.Serve(lis) }()
	t.Cleanup(s.Stop)

	cc, err := grpc.NewClient(
		"passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = cc.Close() })
	return cc
}

func withKey(ctx context.Context, key string) context.Context {
	return metadata.NewOutgoingContext(ctx, metadata.Pairs(DefaultMetadataKey, key))
}

// TestDuplicateCallsRunHandlerOnce: two identical calls with the same key run
// the handler exactly once and return the same reply.
func TestDuplicateCallsRunHandlerOnce(t *testing.T) {
	srv := &echoServer{}
	cc := dialBufconn(t, UnaryServerInterceptor(idem.NewMemoryStore()), srv)
	ctx := withKey(context.Background(), "k-1")

	first, err := invokeDo(ctx, cc, wrapperspb.String("hello"))
	if err != nil {
		t.Fatalf("first: %v", err)
	}
	second, err := invokeDo(ctx, cc, wrapperspb.String("hello"))
	if err != nil {
		t.Fatalf("second: %v", err)
	}

	if got := atomic.LoadInt64(&srv.calls); got != 1 {
		t.Fatalf("handler ran %d times, want 1", got)
	}
	if first.GetValue() != "hello#1" {
		t.Fatalf("first reply = %q, want hello#1", first.GetValue())
	}
	if second.GetValue() != first.GetValue() {
		t.Fatalf("replayed reply %q != original %q", second.GetValue(), first.GetValue())
	}
}

// TestDifferentKeysRunIndependently: distinct keys each run the handler.
func TestDifferentKeysRunIndependently(t *testing.T) {
	srv := &echoServer{}
	cc := dialBufconn(t, UnaryServerInterceptor(idem.NewMemoryStore()), srv)

	_, err := invokeDo(withKey(context.Background(), "a"), cc, wrapperspb.String("x"))
	if err != nil {
		t.Fatalf("a: %v", err)
	}
	_, err = invokeDo(withKey(context.Background(), "b"), cc, wrapperspb.String("x"))
	if err != nil {
		t.Fatalf("b: %v", err)
	}
	if got := atomic.LoadInt64(&srv.calls); got != 2 {
		t.Fatalf("handler ran %d times, want 2", got)
	}
}

// TestNoKeyPassesThrough: without a key every call runs the handler.
func TestNoKeyPassesThrough(t *testing.T) {
	srv := &echoServer{}
	cc := dialBufconn(t, UnaryServerInterceptor(idem.NewMemoryStore()), srv)
	for i := 0; i < 3; i++ {
		if _, err := invokeDo(context.Background(), cc, wrapperspb.String("x")); err != nil {
			t.Fatalf("call %d: %v", i, err)
		}
	}
	if got := atomic.LoadInt64(&srv.calls); got != 3 {
		t.Fatalf("handler ran %d times, want 3", got)
	}
}

// TestConcurrentDuplicateRunsOnce: many concurrent identical calls run once.
func TestConcurrentDuplicateRunsOnce(t *testing.T) {
	srv := &echoServer{}
	// Give in-progress duplicates time to wait for the owner's completion.
	cc := dialBufconn(t, UnaryServerInterceptor(idem.NewMemoryStore(),
		WithWait(2*time.Millisecond, 5*time.Second)), srv)

	const n = 20
	var wg sync.WaitGroup
	var replies sync.Map
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx := withKey(context.Background(), "race")
			out, err := invokeDo(ctx, cc, wrapperspb.String("v"))
			if err != nil {
				// In-progress timeout would surface as Aborted; treat as failure.
				if status.Code(err) == codes.Aborted {
					t.Errorf("got Aborted; waiter did not see completion")
					return
				}
				t.Errorf("call: %v", err)
				return
			}
			replies.Store(out.GetValue(), struct{}{})
		}()
	}
	wg.Wait()

	if got := atomic.LoadInt64(&srv.calls); got != 1 {
		t.Fatalf("handler ran %d times under concurrency, want 1", got)
	}
	count := 0
	replies.Range(func(_, _ interface{}) bool { count++; return true })
	if count != 1 {
		t.Fatalf("got %d distinct replies, want 1", count)
	}
}
