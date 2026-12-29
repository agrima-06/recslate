# 03 — Failure Walkthroughs & Data Resilience

This document walks through four critical failure and compliance scenarios for `recslate`, detailing detection signals, immediate system behavior, recovery steps, and invariants that must hold.

> **Note:** Phase 2+ will automate these walkthroughs via `make chaos` and contract tests. Latency and recovery targets referenced here are **design targets / exercise estimates**, not measured results.

---

## 1. Redis Outage (Homepage L2 Cache &/or Feature Store Unavailable)

### Failure Mode
- Cache Redis cluster times out, drops connections, or returns cluster failover errors (`MOVED`/`CLUSTERDOWN`/network partition).

### Detection
- Client error rate spikes or Redis command p95 exceeds `10 ms` over a short window.
- Circuit breaker trips from `CLOSED` → `OPEN` (e.g., ≥ 20% errors over 10 s or consecutive timeouts) to stop wasting request latency on doomed TCP retries.

### Behavior During Outage
- **Do NOT stampede Postgres or Stage-2 with 100% of traffic:** Serving transitions to degradation tier **T4 (`redis_outage`)**.
- Serve precomputed `region × maturity`-safe popular fallback rails directly from **in-process L1 RAM** (refreshed on a background timer when healthy; last-known-good retained indefinitely during outage).
- Tag every response with `metadata.cache_status = "unavailable"`, `metadata.fallback = true`, and emit `impression_event` with `is_fallback = true`, `fallback_reason = "redis_outage"`.
- **Exception for deletion fences:** If the *separate* fence store is also unreachable, fail closed against personalization—do not serve cached personalized rows; serve only non-personalized popular safe rails (`T4`/`T5`) until fence verification recovers.

### Recovery
- Circuit breaker moves `OPEN` → `HALF_OPEN` after cooldown, probing a small fraction of traffic.
- Ramp cache reads back gradually; enforce **single-flight coalescing** and jittered TTLs during warm-up so cold cache misses do not overwhelm Stage-2.
- Verify error rate and `p95 < 200 ms` stabilize before closing the breaker.

### Key Invariant
- A Redis outage degrades **personalization**, never **availability**, **maturity safety**, or **deletion compliance**.

---

## 2. Stage-2 Ranker Timeout

### Failure Mode
- Model inference latency spikes (GC pause, GPU/CPU saturation, bad rollout, or sudden cache-miss surge) and exceeds the `55 ms` hard Stage-2 deadline.

### Detection
- Per-request timeout fires at `55 ms` (leaving time for row assembly and serialization inside the `200 ms` SLO).
- Monitor `ranker_timeout_rate`, p95/p99 inference duration, and queue depth.

### Behavior During Timeout
- Cancel the in-flight Stage-2 call cleanly; **never retry synchronously on the same request**.
- Trip degradation tier **T2 (`ranker_timeout`)**: rank the already-filtered Stage-1 candidates using deterministic lightweight heuristic scores (precomputed popularity + simple affinity / freshness weights).
- Do **not** pollute the long-lived homepage cache with degraded `T2` responses (or cache only with a very short 30–60 s TTL to protect Stage-1 under extreme load).
- Emit `metadata.fallback = true`, `metadata.cache_status = "miss"`, and `impression_event.fallback_reason = "ranker_timeout"`.

### Recovery
- Shed optional expensive Stage-2 features or roll back `model_version` if correlated with a deployment.
- Keep auto-scaling / load-shedding signals decoupled so cache-hit traffic (`T0`/`T1`) stays unaffected at `~25 ms` p95.

### Key Invariant
- A slow Stage-2 ranker stays bounded at its hard timeout and never cascades into thread-pool exhaustion across the serving fleet.

---

## 3. Duplicate, Late, and Out-of-Order Viewing Events

Client devices (TVs, mobile apps offline on flights, flaky Wi-Fi) routinely emit duplicate, delayed, or reordered `viewing_event` payloads.

### Case A — Duplicate Events (At-Least-Once Delivery)
- **Cause:** Client retries after network drop, Kafka consumer rebalance, or producer ack timeout.
- **Handling:** Every event carries a globally unique `event_id` (UUIDv4/ULID).
  - Online/nearline ingest checks an idempotency store (`evt:seen:v1:{event_id}` in a `noeviction`/TTL-bounded store or unique constraint in Postgres during local dev).
  - Offline lakehouse jobs deduplicate by `event_id` using the earliest valid `ingest_time`.
  - Feature counters (play counts, watch minutes) are updated at most once per `event_id`.

### Case B — Late Events (`ingest_time - event_time` is large)
- **Cause:** Offline playback synced hours or days later.
- **Handling:**
  - Preserve **both** `event_time` (when the user actually interacted) and `ingest_time` (when our edge accepted it).
  - **Windowed nearline updates:** Events within the allowed lateness window (e.g., `24 h`) update online features normally (subject to deletion-fence checks!).
  - **Very late events (`> 24 h`):** Still persist to the lakehouse (partitioned by `event_time` date with late-arrival backfill) if the profile is **not** deleted, but skip mutating "Continue Watching" recency directly if newer events already superseded the state.
  - Reject or quarantine events with implausible future `event_time` (clock skew beyond tolerance, e.g., `> 10 min` ahead of `ingest_time`).

### Case C — Out-of-Order Events
- **Cause:** A `play` event arrives *after* its matching `pause` or `completion`, or an older `rating` arrives after a newer `rating`.
- **Handling:**
  - Apply **event-time ordering** (tie-broken by optional `client_seq`, then `event_id`), **never arrival order**.
  - State transitions use monotonic/last-write-wins rules per `(profile_id, title_id)`:
    - `rating`: keep the value with the greatest `(event_time, client_seq, event_id)`.
    - `completion`: latch/preserve completion unless explicitly reset by a newer playback session (`session_id`).
    - `position_ms`: only advance for the same `session_id` if `(event_time, client_seq)` is newer than the stored cursor.

### Schema Validation Guard
- `event_type == "rating"` **must** include an integer `rating_value` in `1..5`; malformed events are routed to a dead-letter queue (DLQ) with reason metadata instead of blocking the partition.

### Key Invariant
- Processing the same multiset of valid viewing events in any order yields the **same final profile state** (idempotent & commutative / order-invariant).

---

## 4. GDPR / CCPA Profile Deletion Cascade

Deleting a profile must be **auditable, irreversible, and resistant to resurrection** by late events, caches, or training jobs.

```text
1. Deletion Ledger  ──►  2. Tombstone  ──►  3. Online & Offline Purge
                                                   │
                                                   ▼
5. Retrain Anti-Join  ◄──  4. Ingest & Serving Fence (noeviction)
```

### Step-by-Step Cascade

1. **Deletion Ledger (Source of Truth — Postgres):**
   - Record an immutable deletion request: `(deletion_id, profile_id, requested_at, jurisdiction, status, deadline_at)`.
   - Never hard-delete the ledger row itself (store a salted/hashed identifier after retention if required by policy) so regulators and internal audits can prove compliance.
2. **Tombstone Creation:**
   - Write a tombstone marker (`profile_id`, `deleted_at`, `deletion_id`) propagated via transactional outbox / CDC stream to all downstream consumers.
   - Immediately mark the profile deleted in the serving control plane so new requests cannot treat it as a normal active user.
3. **Purge (Online Stores, Caches & Lakehouse):**
   - Delete homepage cache keys (`hp:v1:*:*:*:*:{profile_id}` or bump profile epoch) and online feature vectors (`ft:v1:*:{profile_id}`).
   - Purge raw profile rows, play history, and embeddings from Postgres / feature tables.
   - Schedule lakehouse compaction/rewrite (Iceberg/Delta `DELETE` by `profile_id` across raw & derived partitions) within the statutory SLA (e.g., 30 days GDPR / 45 days CCPA).
4. **Ingest & Serving Fence (`noeviction`):**
   - Place `del:fence:v1:{profile_id} = <deleted_at>` in a **dedicated `noeviction` Redis store** backed by the Postgres ledger (never sharing an `allkeys-lru` cache instance).
   - **Ingest fence:** Any late/offline `viewing_event` with `profile_id` present in the fence is **dropped immediately** (never written to features or lakehouse) and counted in a privacy-drop metric.
   - **Serving fence:** Any homepage request carrying a fenced `profile_id` returns a non-personalized safe floor (`fallback: true`, `fallback_reason: "deleted_profile"`) and never populates personalized cache keys.
5. **Retrain Anti-Join:**
   - Every offline training dataset build, feature backfill, and evaluation job performs an explicit **anti-join** against the authoritative deletion ledger/tombstone table *before* training, ensuring deleted profiles cannot leak into newly trained model weights—even during lakehouse compaction lag.
   - Record the ledger watermark/snapshot ID alongside every published `model_version` for reproducibility and compliance audits.

### Key Failure Modes to Guard Against
- **Fence eviction:** Mitigated by separating `noeviction` fence storage from `allkeys-lru` cache clusters (see [`02-capacity-and-caching.md`](02-capacity-and-caching.md)).
- **Fail-open on fence error:** If the fence lookup errors, fail closed (no personalization, no event admission to features) rather than assuming the profile is active.
- **Historical model weights:** Track `ledger_snapshot_id` per `model_version` so post-deletion retrains cleanly supersede pre-deletion models within SLA.
