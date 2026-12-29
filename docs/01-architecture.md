# 01 — Architecture & Latency Budget

This document defines the serving and training topology for `recslate`, how local components map to production systems, the `p95 < 200 ms` latency budget, quality-versus-latency trade-offs, and the degradation ladder.

> **Important:** All latency, throughput, and sizing numbers below are **exercise estimates**, not measured benchmarks. Measured values will be populated in the reserved benchmark table in Phase 2+.

## Serving & Training Topology

```mermaid
flowchart LR
    Client["Client App (TV / Mobile / Web)"] --> Edge["Edge / API Gateway"]
    Edge --> Serving["Serving API (services/serving)"]

    subgraph OnlinePath["Online Serving Path (target p95 < 200 ms)"]
        Serving --> Fence["Deletion Fence & Idempotency Store (dedicated noeviction Redis / DB)"]
        Serving --> L2Cache["Homepage Cache (Redis L2, versioned keys, SWR)"]
        Serving --> Features["Online Feature Store (Redis / Postgres)"]
        Serving --> Stage1["Stage-1 Candidate Gen (multi-source fan-out)"]
        Stage1 --> Filter["Eligibility, Region & Maturity Filter"]
        Filter --> Stage2["Stage-2 Ranker (deadline-aware scoring)"]
        Stage2 --> Assemble["Row Assembler & Diversity Rules"]
        Serving --> Fallback["Precomputed Popular Rails (L1 RAM + Redis)"]
    end

    Serving -. "async emit" .-> Bus["Event Bus (Kafka / local queue)"]
    Client -- "viewing_event" --> Ingest["Ingest Service (services/ingest)"]
    Ingest --> Bus

    subgraph NearlineOffline["Nearline & Offline Training Path"]
        Bus --> FeaturePipe["Nearline Feature Updater (services/features)"]
        FeaturePipe --> Features
        Bus --> Lake["Event Lake (Parquet / object store)"]
        Lake --> AntiJoin["Deletion Anti-Join & Dedupe"]
        AntiJoin --> Train["Offline Training & Eval (services/recommender, services/eval)"]
        Train --> Registry["Model & Artifact Registry (versioned)"]
        Registry --> Stage1
        Registry --> Stage2
        Registry --> Fallback
    end

    Ingest --> Ledger["Deletion Ledger & Tombstones (Postgres)"]
    Ledger --> Fence
    Ledger --> AntiJoin
```

### Key Architectural Boundaries

- **Single source of truth for deletions:** The Postgres deletion ledger drives tombstones, purges, the ingest/serving fence, and the offline retraining anti-join.
- **Asynchronous logging:** Impression writes (`impression_event`) and cache writes happen off the critical response path so they never stall client TTFB.
- **Versioned artifacts:** Cache keys embed both `model_version` and `feature_schema_version` / `row_policy_version`, allowing clean rollouts and instant rollback.

## Local-to-Production Mapping

| Concern | Local Dev (macOS) | Unit Tests (no Docker) | Production Target |
| --- | --- | --- | --- |
| Homepage Serving API | FastAPI / Python process (`services/serving`) | Direct ASGI test client | Stateless horizontally scaled pods behind LB/CDN |
| Homepage Response Cache | Redis `7.2-alpine` (Docker Compose) | In-memory fake cache | Dedicated Redis Cluster (`allkeys-lru`, replicas) |
| Deletion Fences / State | Redis `7.2-alpine` (`noeviction`) + Postgres | In-memory dict + SQLite | Dedicated `noeviction` Redis + Postgres primary/replica |
| Relational Store / Ledger | Postgres `16-alpine` (Docker Compose) | `sqlite:///:memory:` | Managed Postgres / Aurora (multi-AZ, PITR) |
| Event Bus | In-process queue / local file sink | In-memory list sink | Kafka / Redpanda (partitioned by `profile_id`) |
| Feature Store | Redis + Postgres tables | In-memory feature map | Redis Cluster + columnar offline store |
| Model Registry & Lake | Local filesystem (`./artifacts` in Phase 2+) | Fixture weights | S3/GCS + Iceberg/Delta Lake + MLflow/registry |

## Latency Budget (`p95 < 200 ms`) — Exercise Estimates

The homepage API targets **`p95 < 200 ms`** end-to-end (edge/gateway to response emission). Budgets are split into the **cache-hit path** (expected 80–85% of traffic) and the **cache-miss path** (expected 15–20% of traffic).

### Cache-Hit Path vs Cache-Miss Path Breakdown

| Stage | Cache-Hit p95 Estimate (ms) | Cache-Miss p95 Estimate (ms) | Timeout / Notes |
| --- | ---: | ---: | --- |
| Edge / Gateway, auth, region & maturity context | 10 | 12 | TLS termination + token validation |
| Deletion-fence check (L1 / dedicated Redis) | 3 | 15* | `*` Parallelized with online profile feature fetch on miss |
| Homepage L2 cache lookup (Redis) | 5 | — | Miss detected fast; single round-trip |
| Freshness / SWR check + serialization + async enqueue | 7 | — | Background refresh triggered if stale-within-window |
| Stage-1 candidate generation (multi-source fan-out) | — | 40 | Hard 45 ms timeout; partial sources allowed |
| Eligibility filter (watched, rights, maturity) | — | 20 | In-process / batched metadata lookup |
| Stage-2 ranker inference (batched) | — | 50 | Hard 55 ms timeout; falls back to Stage-1 score |
| Row assembly, diversity & dedupe rules | — | 13 | Enforces per-row & cross-row caps |
| Response serialization + async cache write & impression emit | — | 15 | Fire-and-forget enqueue |
| **Total Estimated p95** | **25 ms** | **165 ms** | **SLO target: `< 200 ms`** |
| **Headroom to 200 ms SLO** | **175 ms** | **35 ms** | Absorbs GC, tail network jitter, and retries |

> **Why parallelization matters:** On a cache miss, deletion-fence verification and online feature hydration run concurrently, and Stage-1 generators fan out in parallel with per-source timeouts so one slow source cannot exhaust the 200 ms budget.

## Recommendation Quality vs Service Latency Trade-offs

| Lever | Quality Impact | Latency / Cost Impact | Chosen Default |
| --- | --- | --- | --- |
| **Homepage caching + SWR** | Slight staleness (minutes) between refreshes | Cuts ~80–85% of Stage-1/Stage-2 compute; p95 ~25 ms vs ~165 ms | Cache w/ 15 min fresh TTL + 45 min SWR window |
| **Candidate pool size** (e.g., 1,500 vs 400 titles) | Higher recall on niche/long-tail tastes | Linear growth in Stage-2 scoring CPU & memory | Cap ~500 candidates into Stage-2 per request |
| **Stage-2 model complexity** | Better NDCG/CTR via richer cross-features | Higher inference p95/p99 and tail contention | Lightweight GBDT/small two-tower+MLP within 50 ms budget |
| **Nearline feature lag** | Fresher post-play rails ("Continue Watching") | Higher write QPS & cache invalidation churn | Separate fast row / event-driven invalidation for `play`/`completion` |
| **Row-level impression logging** | Preserves position & slate context | 15× less write amplification than per-title events | 1 `impression_event` per row containing `title_ids[]` |

## Degradation Ladder

When dependencies slow down or fail, `services/serving` sheds personalization incrementally rather than failing the homepage request. Every degraded response sets `metadata.fallback = true` and emits `fallback_reason` on `impression_event`.

| Tier | Trigger | Serving Behavior | `cache_status` / `fallback` | Expected p95 (Est.) |
| --- | --- | --- | --- | --- |
| **T0 — Healthy** | All dependencies within budget | Full personalized homepage (cache hit or Stage-1 + Stage-2) | `hit` or `miss` / `false` | 25 ms (hit) / 165 ms (miss) |
| **T1 — SWR Stale** | Background refresh slow or high ranker load | Serve stale cached homepage within SWR window; async retry | `stale_hit` / `false` (or `true` if past hard TTL) | ~30 ms |
| **T2 — Ranker Bypass** | Stage-2 timeout (`> 55 ms`) or circuit open | Serve Stage-1 heuristic/lightweight score ordering | `miss` / `true` (`ranker_timeout`) | ~110 ms |
| **T3 — Feature Bypass** | Online feature store slow/unavailable | Cold-start + region/maturity-filtered candidate mix | `miss` / `true` (`feature_timeout`) | ~85 ms |
| **T4 — Redis Outage** | Homepage L2 cache unreachable / errors spike | Serve precomputed region × maturity popular rails from L1 RAM | `unavailable` / `true` (`redis_outage`) | ~15–25 ms |
| **T5 — Static Safe Floor** | Severe cascading failure / deleted profile | Embedded safe editorial/popular slate (maturity-safe) | `bypass` / `true` (`degraded_mode` or `deleted_profile`) | `< 15 ms` |

## Benchmark Table (Local Measured vs Production TBD)

> **Important distinction:** The rows marked **Local In-Process Measured** below come from `make loadtest` and `make chaos` running in Python 3.14.6 on macOS against `sqlite:///:memory:` and `InMemoryFakeCache` (1,000 synthetic titles, 200 requests/scenario, **no network/Redis/Postgres overhead**). They do **not** represent production throughput for the 20M / 200M / 1B exercise estimates above.

| Environment / Scenario | Hardware / Config | RPS | Hit Rate | p50 (ms) | p95 (ms) | p99 (ms) | Error Rate | Measured Date |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| Local In-Process — Cache Hit | macOS / Py 3.14.6 / `InMemoryFakeCache` | 28,886.9 | 100.0% | 0.033 | 0.039 | 0.047 | 0.0% | 2026-12-30 |
| Local In-Process — Cache Miss | macOS / Py 3.14.6 / SQLite `:memory:` (1k titles) | 165.3 | 0.0% | 5.716 | 7.307 | 8.946 | 0.0% | 2026-12-30 |
| Local In-Process — Mixed (60/20/20) | macOS / Py 3.14.6 / hit + SWR stale + miss | 843.7 | 80.0% | 0.037 | 5.875 | 6.063 | 0.0% | 2026-12-30 |
| Chaos — Redis Outage (T4) | macOS / Py 3.14.6 / `OutageCache` (kids-safe L1) | _single probe_ | 0.0% | — | 0.234 | — | 0.0% | 2026-12-30 |
| Local Docker (Redis + Postgres) | _TBD (networked HTTP + Redis + Postgres)_ | _TBD_ | _TBD_ | _TBD_ | _TBD_ | _TBD_ | _TBD_ | _TBD_ |
| Production / Staged Cluster | _TBD (20M/200M/1B target fleet)_ | _TBD_ | _TBD_ | _TBD_ | _TBD_ | _TBD_ | _TBD_ | _TBD_ |

> Offline recommendation quality metrics (`NDCG@10`, `Recall@10`, CTR proxy, coverage, drift) are intentionally reported **separately** via `make eval` so quality-vs-latency trade-offs stay explicit.
