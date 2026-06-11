# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- **Reserve→complete SPI (`ReserveStore`).** A new atomic `Reserve` /
  `Complete` model that makes idempotency correct across a fleet: `Reserve`
  returns `reserved` (this caller owns the slot), `in progress` (another caller
  is mid-flight), or `completed` (cached result). `MemoryStore` ships an
  in-process reference implementation with lease + TTL expiry. (#1)
- **Redis store (`idem/redisstore`).** Nested module implementing `ReserveStore`
  on `github.com/redis/go-redis/v9` with an atomic Lua reserve script. Tested
  against `miniredis`, including a concurrent-duplicate burst. (#1)
- **Request-body fingerprinting + 422 on mismatch.** The middleware now hashes
  `method+path+body` (sha256), buffers the body so the wrapped handler can still
  read it, stores the fingerprint with the record, and responds `422
  Unprocessable Entity` when the same idempotency key arrives with a different
  payload (without running the handler). (#2)
- **Bounded, reference-counted lock map.** The unbounded per-key lock map is
  replaced with reference-counted entries that are evicted when the last waiter
  releases, so the map stays bounded by in-flight keys. Proven leak-free by a
  test that hammers thousands of distinct keys concurrently. (#3)
- **gRPC unary interceptor (`idem/grpcidem`).** Nested module providing a
  `UnaryServerInterceptor` that reads an idempotency key from request metadata
  and applies the reserve→complete guarantee, replaying the cached proto reply
  on duplicates. Tested in-process over `bufconn`. (#4)
- **Payments example.** A runnable example showing a `POST /charge` endpoint
  wrapped by the middleware where N retried requests cause exactly one charge.
  (#5)

### Notes
- v0.1 (already shipped): idempotency-key HTTP middleware with an in-memory
  store, key-scoped request serialization, TTL expiry, and a cacheable-response
  predicate. See [ROADMAP.md](ROADMAP.md) for what comes next.
