# idem

Drop-in HTTP middleware that makes unsafe requests **safely retryable** with idempotency keys — so a flaky network or an impatient retry never double-charges, double-orders, or double-sends.

The client attaches a unique `Idempotency-Key` header. The first request runs the handler and its response is cached; any retry with the same key replays the cached response instead of executing again.

```go
mw := idem.New(idem.NewMemoryStore())
mux := http.NewServeMux()
mux.Handle("/orders", mw.Handler(ordersHandler))
http.ListenAndServe(":8080", mux)
```

```sh
# first call runs the handler
curl -XPOST localhost:8080/orders -H 'Idempotency-Key: 7f3a' -d '{"sku":"A1"}'
# retry with the same key returns the identical cached response, handler not re-run
curl -XPOST localhost:8080/orders -H 'Idempotency-Key: 7f3a' -d '{"sku":"A1"}'
```

## Behaviour

- Safe methods (`GET`/`HEAD`/`OPTIONS`) and requests without a key pass straight through.
- Concurrent requests sharing a key are serialized; the first executes, the rest get the cached result.
- Server errors (status >= 500) are not cached by default, leaving them retryable. Override with `WithCachePredicate`.

## Options

```go
idem.New(store,
    idem.WithHeader("X-Idempotency-Key"), // default "Idempotency-Key"
    idem.WithTTL(48*time.Hour),           // default 24h
    idem.WithCachePredicate(func(status int) bool { return status < 500 }),
)
```

## Stores

`MemoryStore` ships in the box for single instances and tests. Implement the two-method `Store` interface (`Get`/`Set`) to back it with Redis, SQL, or anything shared across a fleet.

## Install

```sh
go get github.com/hpower2/idem
```

## License

MIT
