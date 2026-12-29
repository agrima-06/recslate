# recslate

**A Netflix-inspired homepage recommendation engine built for production discipline — runnable locally with pure Python stdlib.**

`recslate` implements the full lifecycle of a multi-row homepage recommender: schema-validated event ingestion, watermarked deduplication, fence-first GDPR/CCPA deletion cascades, versioned `v1` point-in-time features, two-stage candidate generation and ranking, SWR cache-aside serving with a circuit breaker, offline evaluation & drift checks, load testing, chaos drills, and a calm minimalist web demo UI.

Designed mathematically for **20M daily active profiles**, **200M homepage requests/day**, and **1B viewing events/day**, while running on macOS in seconds with **zero mandatory third-party dependencies** (plus optional adapters for **FastAPI**, **Redis**, and **Postgres**).

---

## Architecture

```mermaid
flowchart LR
    Client["Client App (TV / Mobile / Web Demo)"] --> Edge["Edge / API Gateway"]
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

Deep-dive docs:
- [`docs/01-architecture.md`](docs/01-architecture.md) — serving/training topology, `p95 < 200 ms` latency budget, degradation ladder (`T0`–`T5`), benchmark table.
- [`docs/02-capacity-and-caching.md`](docs/02-capacity-and-caching.md) — 20M/200M/1B throughput math, impression write amplification, Redis sizing, versioned keys, and why `allkeys-lru` must not share an instance with deletion fences.
- [`docs/03-failure-walkthrough.md`](docs/03-failure-walkthrough.md) — Redis outage, Stage-2 timeout, duplicate/late/out-of-order events, and GDPR/CCPA deletion cascade.

---

## Requirements Coverage (F1–F6 & N1–N5)

| ID | Category | Requirement | Status | Primary Modules |
| --- | --- | --- | --- | --- |
| **F1** | Functional | Multi-row personalized homepage serving (5 rows, cross-row dedupe) | ✅ Complete | `services/recommender/`, `services/serving/`, `web-demo/` |
| **F2** | Functional | Viewing event ingestion (`play`, `pause`, `completion`, `rating` 1–5) | ✅ Complete | `services/ingest/validation.py`, `pipeline.py`, `POST /v1/events` |
| **F3** | Functional | Row-level impression logging for attribution & offline eval | ✅ Complete | `services/serving/impressions.py`, `schemas/events/impression_event.*` |
| **F4** | Functional | Versioned `v1` batch/session features & freshness tracking | ✅ Complete | `services/features/store.py` |
| **F5** | Functional | Cold-start user fallback & newly added title exposure | ✅ Complete | `services/recommender/candidates.py`, `services/serving/service.py` |
| **F6** | Functional | GDPR/CCPA deletion cascade (fence → purge → tombstone → audit → anti-join) | ✅ Complete | `services/ingest/deletion.py`, `POST /v1/profiles/{profile_id}/delete` |
| **N1** | Non-Functional | `p95 < 200 ms` budget, SWR caching & latency headers | ✅ Complete | `services/serving/service.py`, `scripts/load_test.py` |
| **N2** | Non-Functional | Mathematical sizing for 20M profiles / 200M req / 1B events/day | ✅ Complete | `docs/02-capacity-and-caching.md`, `scripts/seed_catalog.py` |
| **N3** | Non-Functional | Availability & `T0`–`T5` degradation ladder + circuit breaker | ✅ Complete | `services/serving/circuit_breaker.py`, `scripts/chaos_drill.py` |
| **N4** | Non-Functional | Deduplication, late/out-of-order watermarks & quarantine | ✅ Complete | `services/ingest/pipeline.py`, `tests/test_idempotency.py` |
| **N5** | Non-Functional | Privacy, hard maturity/region gates, versioned keys & drift checks | ✅ Complete | `services/recommender/policy.py`, `services/eval/`, `schemas/` |

---

## Quickstart

Prerequisites: **Python 3.11+** (tested on Python 3.14.6). Docker Desktop/Colima is optional for Redis/Postgres.

```bash
# 1. Run full unit & integration test suite (no Docker or external deps)
make test

# 2. Launch the minimalist web demo + serving API (http://127.0.0.1:8000)
make demo

# 3. Run offline quality evaluation & freshness-lag drift report
make eval

# 4. Run local service latency load test (cache_hit, cache_miss, mixed)
make loadtest

# 5. Run repeatable chaos drills (T4, T2, dup/late events, deletion fence)
make chaos

# 6. Seed 1,000 titles & 20,000 profiles + simulate viewing events
make sim
```

Optional Docker Compose infrastructure (Redis `7.2-alpine` + Postgres `16-alpine`):

```bash
make up
make down
```

### Interactive Demo UI (`web-demo/`)

Served directly from the stdlib API server at `http://127.0.0.1:8000/` (zero build step, zero CORS issues):
- **Light-first editorial design** with a persisted dark mode toggle.
- **Profile & Region Switcher:** jump between *Power User*, *Kids Profile* (hard `≤ PG` cap), *Cold-Start*, and regional overrides (`US`, `IN`, `GB`, `CA`, `DE`, `JP`, `BR`, `AU`).
- **Live Event Actions:** trigger *Play*, *Complete*, and *Rate 5★* (`POST /v1/events`) or *Delete History* (`POST /v1/profiles/{profile_id}/delete`) and watch homepage rows update immediately.
- **System Inspector Drawer:** inspect `X-Cache-Status`, `X-Latency-Ms`, `X-Fallback-Used`, `X-Model-Version`, `X-Feature-Version`, `degradation_tier`, `fallback_reason`, and `suppressed_duplicates`.

---

## Measured Local Results vs. Production Exercise Estimates

> These two tables serve distinct purposes and must not be conflated.

### A. Local In-Process Measurements (Actual, 2026-12-30)

Measured via `make loadtest` / `make eval` / `make chaos` on macOS (Python 3.14.6, `sqlite:///:memory:` + `InMemoryFakeCache`, 1,000 synthetic titles, 200 req/scenario — **no network/Redis/Postgres latency included**):

| Scenario | RPS | Hit Rate | p50 (ms) | p95 (ms) | p99 (ms) | Error Rate |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Cache Hit (`hp:v1:...`) | 28,886.9 | 100.0% | 0.033 | 0.039 | 0.047 | 0.0% |
| Cache Miss (Stage-1 + Stage-2) | 165.3 | 0.0% | 5.716 | 7.307 | 8.946 | 0.0% |
| Mixed (60% hit / 20% SWR stale / 20% miss) | 843.7 | 80.0% | 0.037 | 5.875 | 6.063 | 0.0% |

- **Offline quality (`make eval`, 300 titles / 60 profiles / `k=10`):** `logreg-v1` achieved `NDCG@10 = 0.0701` and `Recall@10 = 0.1417` vs. popular baseline `NDCG@10 = 0.0600` and `Recall@10 = 0.1250` (`catalog_coverage = 65.0%`, `cold_start_title_share = 25.5%`, drift flagged on `7200s` freshness lag).
- **Chaos drills (`make chaos`):** **4/4 passed** (`redis_outage_t4`, `ranker_timeout_t2`, `duplicate_and_late_events`, `deletion_cascade_and_fence`), with `kids_safe = true` verified under fallback.

### B. Production Sizing Assumptions (Exercise Estimates — Not Benchmarks)

Full derivations in [`docs/02-capacity-and-caching.md`](docs/02-capacity-and-caching.md):

| Metric | Daily Volume | Average Rate | Peak (3× diurnal) | Notes |
| --- | ---: | ---: | ---: | --- |
| Active profiles (DAU) | 20M | — | — | Assumed unique profiles/day |
| Homepage requests | 200M | ~2,315 req/s | ~6,944 req/s | ~10 req/profile/day |
| Viewing events | 1B | ~11,574 events/s | ~34,722 events/s | ~350 GB/day raw JSON |
| Row-level impressions (10 rows/req) | 2B | ~23,148 events/s | ~69,444 events/s | 15× reduction vs. per-title logging (~900 GB/day raw) |
| Homepage cache working set (compressed) | 4M hot / 20M DAU | — | — | ~12–16 GB hot / ~60–80 GB full DAU w/ overhead |
| Online feature working set | 20M DAU | — | — | ~60–80 GB w/ Redis overhead |

---

## Repository Layout

```text
recslate/
├── docs/                  # Architecture, capacity math, failure walkthroughs
├── schemas/               # Avro (.avsc) & JSON Schema event/API contracts
├── services/
│   ├── ingest/            # Validation, idempotent SQLite/Postgres store, watermarks, deletion cascade
│   ├── features/          # Versioned v1 batch/session features, PIT joins, freshness tracker
│   ├── recommender/       # Policy filters, 4-source candidates, trainable logreg ranker, 5-row assembler
│   ├── serving/           # SWR cache-aside, circuit breaker, impressions, stdlib HTTP + FastAPI adapter
│   └── eval/              # NDCG@K, Recall@K, CTR proxy, coverage, PSI/mean-shift drift report
├── scripts/               # Seed catalog (1k/20k), simulator, load test, chaos drills
├── tests/                 # 35+ stdlib unittest/pytest suites (no Docker required)
├── web-demo/              # Minimalist light-first editorial demo UI (HTML/CSS/JS)
├── docker-compose.yml     # Optional local Redis 7.2 + Postgres 16
└── Makefile               # test, demo, eval, loadtest, chaos, sim, up, down
```

---

## Pro Reliability & Replay Kit (Planned Paid Extension)

A planned commercial companion extension—the **Pro Reliability & Replay Kit**—builds on `recslate`'s contracts and architecture for teams operating recommenders in production:
- **Deterministic Event-Log Replay:** time-travel replay of Kafka/JSONL streams against candidate model versions with diff reports.
- **Shadow-Traffic & Canary Verification:** automated parity checks across row diversity, policy leaks, latency tails, and score drift.
- **Compliance & Deletion Certification Suite:** multi-store purge verification, SLA countdown tracking, and regulator-ready audit exports.
- **CI Chaos Pack & Telemetry Exporters:** OpenTelemetry/Prometheus dashboards and automated fault-injection gates for `T0`–`T5` degradation tiers.

## License

Released under the **MIT License**.
