# recslate

**A Netflix-inspired homepage recommendation engine built for production discipline — runnable locally with pure Python stdlib.**

`recslate` implements the full lifecycle of a multi-row homepage recommender: schema-validated event ingestion, watermarked deduplication, fence-first GDPR/CCPA deletion cascades, versioned `v1` point-in-time features, two-stage candidate generation and ranking, SWR cache-aside serving with a circuit breaker, offline evaluation & drift checks, load testing, chaos drills, and a calm minimalist web demo UI.

> **Disclaimer:** This repository is an **original practice scenario** built for system-design study and portfolio demonstration. It is **not** an official company assignment, endorsement, or proprietary architecture. All **20M daily profiles / 200M homepage requests/day / 1B viewing events/day** numbers are **exercise assumptions**, kept strictly separate from the local in-process benchmarks recorded below.

---

## Submission Quick-Map

Direct links to every core deliverable for fast review:

| Deliverable | Primary File(s) | Key Highlights |
| --- | --- | --- |
| **Serving & Training Architecture** | [`docs/01-architecture.md`](docs/01-architecture.md) | Mermaid topology, local-to-prod map, `p95 < 200 ms` budget, `T0`–`T5` ladder, benchmark table |
| **Event & API Schemas** | [`viewing_event.avsc`](schemas/events/viewing_event.avsc), [`viewing_event.json`](schemas/events/viewing_event.json), [`impression_event.avsc`](schemas/events/impression_event.avsc), [`impression_event.json`](schemas/events/impression_event.json), [`homepage_response.json`](schemas/contracts/homepage_response.json) | `play`/`pause`/`completion`/`rating` (`1..5` enforced when `event_type == "rating"`), row-level impressions, homepage API contract |
| **Ingestion & Privacy Cascade** | [`validation.py`](services/ingest/validation.py), [`pipeline.py`](services/ingest/pipeline.py), [`storage.py`](services/ingest/storage.py), [`deletion.py`](services/ingest/deletion.py) | `event_id` idempotency, per-profile/partition watermarks, fence-first GDPR/CCPA cascade & audit log |
| **Feature Store Design (`v1`)** | [`services/features/store.py`](services/features/store.py) | Offline batch + online session features, strict `event_time < as_of_time` PIT join, retrain anti-join, freshness tracker |
| **Candidate & Ranking Pipeline** | [`candidates.py`](services/recommender/candidates.py), [`ranker.py`](services/recommender/ranker.py), [`policy.py`](services/recommender/policy.py), [`pipeline.py`](services/recommender/pipeline.py) | Co-watch + genre + regional popular + newly added pools, trainable pure-Python logreg ranker, hard region/kids caps, 5-row cross-row dedupe |
| **Cache Strategy & Eviction Safety** | [`docs/02-capacity-and-caching.md`](docs/02-capacity-and-caching.md), [`services/serving/service.py`](services/serving/service.py), [`services/ingest/cache.py`](services/ingest/cache.py) | 20M/200M/1B math, 15× impression write reduction, versioned keys, SWR soft/hard TTL, why `allkeys-lru` must not share an instance with deletion fences |
| **Failure Walkthrough & Chaos** | [`docs/03-failure-walkthrough.md`](docs/03-failure-walkthrough.md), [`scripts/chaos_drill.py`](scripts/chaos_drill.py) | Redis outage (`T4`), ranker timeout/breaker (`T2`), duplicate/late events, deletion cascade & post-delete fence (`T5`) |
| **Recommendation Quality vs. Latency** | [`evaluate_recommendations.py`](services/eval/evaluate_recommendations.py) vs. [`scripts/load_test.py`](scripts/load_test.py) | Separate offline quality (`NDCG@10`, `Recall@10`, CTR proxy, coverage, PSI drift) and service latency (`p50`/`p95`/`p99`, hit/stale/miss) reports |
| **Interactive Web Demo** | [`web-demo/index.html`](web-demo/index.html), [`styles.css`](web-demo/styles.css), [`app.js`](web-demo/app.js), [`services/serving/api.py`](services/serving/api.py) | Light-first editorial UI (+ dark toggle), profile/region switcher, live event/delete buttons, System Inspector drawer |
| **Requirements (F1–F6 & N1–N5)** | [Requirements Coverage Table](#requirements-coverage-f1f6--n1n5) | Full status mapping across docs, code, and tests |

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

---

## Requirements Coverage (F1–F6 & N1–N5)

| ID | Category | Requirement | Status | Primary Modules |
| --- | --- | --- | --- | --- |
| **F1** | Functional | Multi-row personalized homepage serving (5 rows, cross-row dedupe) | ✅ Complete | [`services/recommender/`](services/recommender/pipeline.py), [`services/serving/`](services/serving/service.py), [`web-demo/`](web-demo/index.html) |
| **F2** | Functional | Viewing event ingestion (`play`, `pause`, `completion`, `rating` 1–5) | ✅ Complete | [`validation.py`](services/ingest/validation.py), [`pipeline.py`](services/ingest/pipeline.py), `POST /v1/events` |
| **F3** | Functional | Row-level impression logging for attribution & offline eval | ✅ Complete | [`impressions.py`](services/serving/impressions.py), [`impression_event.json`](schemas/events/impression_event.json) |
| **F4** | Functional | Versioned `v1` batch/session features & freshness tracking | ✅ Complete | [`services/features/store.py`](services/features/store.py) |
| **F5** | Functional | Cold-start user fallback & newly added title exposure | ✅ Complete | [`candidates.py`](services/recommender/candidates.py), [`service.py`](services/serving/service.py) |
| **F6** | Functional | GDPR/CCPA deletion cascade (fence → purge → tombstone → audit → anti-join) | ✅ Complete | [`deletion.py`](services/ingest/deletion.py), `POST /v1/profiles/{profile_id}/delete` |
| **N1** | Non-Functional | `p95 < 200 ms` budget, SWR caching & latency headers | ✅ Complete | [`docs/01-architecture.md`](docs/01-architecture.md), [`scripts/load_test.py`](scripts/load_test.py) |
| **N2** | Non-Functional | Mathematical sizing for 20M profiles / 200M req / 1B events/day | ✅ Complete | [`docs/02-capacity-and-caching.md`](docs/02-capacity-and-caching.md), [`scripts/seed_catalog.py`](scripts/seed_catalog.py) |
| **N3** | Non-Functional | Availability & `T0`–`T5` degradation ladder + circuit breaker | ✅ Complete | [`circuit_breaker.py`](services/serving/circuit_breaker.py), [`scripts/chaos_drill.py`](scripts/chaos_drill.py) |
| **N4** | Non-Functional | Deduplication, late/out-of-order watermarks & quarantine | ✅ Complete | [`pipeline.py`](services/ingest/pipeline.py), [`tests/test_idempotency.py`](tests/test_idempotency.py) |
| **N5** | Non-Functional | Privacy, hard maturity/region gates, versioned keys & drift checks | ✅ Complete | [`policy.py`](services/recommender/policy.py), [`services/eval/`](services/eval/evaluate_recommendations.py) |

---

## Quickstart

Prerequisites: **Python 3.11+** (verified on Python 3.14.6). No external ML, web, or load-test dependencies are required; Docker Desktop/Colima is optional for Redis `7.2-alpine` and Postgres `16-alpine`.

```bash
make test      # Run full unit & integration suite (no Docker required)
make sim       # Seed 1,000 titles & 20,000 profiles + simulate viewing events
make eval      # Offline recommendation quality & freshness-lag drift report
make loadtest  # Local service latency & throughput harness (hit / miss / mixed)
make chaos     # Repeatable chaos drills (T4, T2, dup/late events, deletion fence)
make demo      # Launch web-demo UI + serving API at http://127.0.0.1:8000
```

Optional Docker Compose services:

```bash
make up        # Start local Redis 7.2 and Postgres 16 with healthchecks
make down      # Stop and remove containers
```

---

## Recommendation Quality vs. Service Latency

`recslate` intentionally separates **offline recommendation quality** from **online service latency** so ranking quality, staleness, and tail-latency trade-offs stay explicit.

### 1. Offline Recommendation Quality (`make eval`)

Measured via [`services/eval/evaluate_recommendations.py`](services/eval/evaluate_recommendations.py) on synthetic holdout data (300 titles, 60 profiles, `k=10`, strict `event_time < as_of_time`):
- **Personalized (`logreg-v1`):** `NDCG@10 = 0.0701`, `Recall@10 = 0.1417`
- **Popular baseline:** `NDCG@10 = 0.0600`, `Recall@10 = 0.1250`
- **CTR proxy:** row-level `0.1581` / title-level `0.0169`
- **Coverage & cold-start exposure:** `catalog_coverage = 65.0%` (195/300), `cold_start_title_share = 25.5%`, `fallback_share = 16.8%`
- **Freshness-lag drift (`7200s` lag):** `mean_shift = 0.1002`, `PSI = 0.5124` (`is_drifted = true`)

### 2. Local In-Process Service Latency (`make loadtest` — Actual, 2026-12-30)

Measured on macOS (Python 3.14.6, `sqlite:///:memory:` + `InMemoryFakeCache`, 1,000 titles, 200 req/scenario — **excludes network, Redis, and Postgres overhead**):

| Scenario | RPS | Hit Rate | p50 (ms) | p95 (ms) | p99 (ms) | Error Rate |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Cache Hit (`hp:v1:...`) | 28,886.9 | 100.0% | 0.033 | 0.039 | 0.047 | 0.0% |
| Cache Miss (Stage-1 + Stage-2) | 165.3 | 0.0% | 5.716 | 7.307 | 8.946 | 0.0% |
| Mixed (60% hit / 20% SWR stale / 20% miss) | 843.7 | 80.0% | 0.037 | 5.875 | 6.063 | 0.0% |

- **Chaos drills (`make chaos`):** **4/4 passed** (`redis_outage_t4`, `ranker_timeout_t2`, `duplicate_and_late_events`, `deletion_cascade_and_fence`), with `kids_safe = true` verified under both `T4` and `T2`.

### 3. Production Capacity Assumptions (Exercise Estimates — Not Measured Benchmarks)

Full derivations live in [`docs/02-capacity-and-caching.md`](docs/02-capacity-and-caching.md):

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
├── tests/                 # 36 stdlib unittest/pytest tests (no Docker required)
├── web-demo/              # Minimalist light-first editorial demo UI (HTML/CSS/JS)
├── docker-compose.yml     # Optional local Redis 7.2 + Postgres 16
└── Makefile               # test, sim, eval, loadtest, chaos, demo, up, down
```

---

## Pro Reliability & Replay Kit (Planned Paid Extension)

A planned commercial companion extension builds on `recslate`'s contracts for teams running recommenders in production:
- **Deterministic Event-Log Replay:** time-travel replay of Kafka/JSONL streams against candidate models with slate diff reports.
- **Shadow-Traffic & Canary Verification:** automated parity checks across diversity, policy leaks, latency tails, and score drift.
- **Compliance & Deletion Certification Suite:** multi-store purge verification, SLA countdown tracking, and regulator-ready audit exports.
- **CI Chaos Pack & Telemetry Exporters:** OpenTelemetry/Prometheus dashboards and automated fault-injection gates for `T0`–`T5`.

## License

Released under the **MIT License**.
