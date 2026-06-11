# idem — Roadmap

> **North Star:** become the safety layer for Go services — the standard way to guarantee that a request, a webhook, or a message causes its side effect **exactly once**, whether you run one binary or a thousand. Start as idempotency middleware; end as the de-facto "exactly-once effects" toolkit and an open spec for idempotent APIs.

Idempotency is something every serious payments, commerce, and webhook system needs and nearly everyone rebuilds badly. Stripe shipped a great *spec* but no reusable library; Go has no canonical answer. The broader category — request coalescing, distributed locks, dedup, deduped webhooks, saga-safe retries — is a coherent "don't do this twice" problem space with no owner in Go.

---

## The arc

### Phase 1 — Correct middleware (now → 3 months)
- **v0.1 (shipped):** in-memory store, key-scoped serialization, TTL, cacheable predicate.
- **v0.2 — correct on one node:** bounded/evicting lock map (kill the leak), request fingerprint (`method+path+body` hash → `422` on key reuse with a different payload), per-route + per-principal key scoping.
- **v0.3 — correct on a fleet:** redesign `Store` around atomic **reserve → complete**; concurrent duplicate on another node waits for the in-flight result or returns `409 in progress`. Ship Redis and SQL stores.

### Phase 2 — Beyond HTTP (3 → 9 months)
The same guarantee belongs everywhere a duplicate can happen.

- **Transport coverage:** gRPC interceptors, message-consumer middleware (the dedup half of [`outbox`](../outbox)'s story), background-job wrappers.
- **Request coalescing / singleflight-over-the-network:** collapse concurrent identical requests across instances into one execution + shared result.
- **Distributed locks & leases** built on the same store SPI — a clean, correct mutex you can reuse.
- **Framework adapters:** net/http, Chi, Echo, Fiber, gRPC, connect-go.

### Phase 3 — From library to platform (9 → 18 months)
- **Idempotency sidecar / gateway:** a standalone proxy (`idemd`) that adds idempotency to *any* upstream, in any language — the wedge beyond Go. Drop it in front of a service and POSTs become safely retryable with zero code change.
- **Pluggable stores at scale:** Redis Cluster, DynamoDB, Postgres, Spanner; tunable consistency vs. latency.
- **Webhook toolkit:** signed, deduplicated, retried webhook delivery + receipt — a common pairing built on the core.

### Phase 4 — Observability & trust (18 → 30 months)
- OpenTelemetry spans + metrics (hit/miss/in-progress/mismatch), per-tenant dashboards.
- Fuzz + Jepsen-style tests proving exactly-once under partitions and clock skew.
- Formalized state machine for the reserve→complete protocol with a model check.

### Phase 5 — Standard & sustainability (30 months+)
- Publish an **"Idempotent HTTP" spec** (headers, `409`/`422` semantics, fingerprinting) and push for interop; reference SDKs in other languages.
- Optional hosted idempotency control plane (managed `idemd` + store) as the sustainability model; core stays Apache-2.0.

---

## Sister projects this spawns
- **`idemd`** — language-agnostic idempotency sidecar.
- **`webhook`** — deduplicated, signed, retried webhook delivery.
- **`singleflight-net`** — cross-instance request coalescing.
- **`lock`** — distributed locks/leases on the shared store SPI.

## Moonshots
- "Make any endpoint exactly-once with one line of config" across HTTP, gRPC, and queues.
- A correctness-verified core that payments teams trust enough to put in the critical path.

## Near-term good first issues
- Redis `Store` implementing reserve→complete.
- Request-body fingerprint + `422` on mismatch.
- Reference-counted lock eviction with a test proving the map stays bounded.
- gRPC unary interceptor.
- Example: payments endpoint that survives client retries.

## Non-goals
- Not a rate limiter or cache; it guarantees at-most-once *side effects* per key.
- It won't choose your keys — meaningful key selection stays the caller's job.
