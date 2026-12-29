# recslate

**recslate** is a Netflix-inspired homepage recommendation system designed to run locally on macOS via Docker and Python, while being sized mathematically for **20M daily active profiles**, **200M homepage requests/day**, and **1B viewing events/day**.

This repository is built incrementally in phases using pure Python stdlib for core logic and tests (no mandatory third-party ML libraries), with optional Redis and Postgres adapters for local Docker runs.

## Status & Scope

- **Phase 1 (complete):** Repository scaffold, Docker Compose infra (Redis + Postgres), Avro & JSON Schemas, architecture/capacity/failure docs.
- **Phase 2 (complete):** Viewing-event validator, idempotent SQLite/Postgres storage, fake/Redis cache adapters, watermark & fencing ingest pipeline, fence-first GDPR/CCPA deletion cascade & audit log, synthetic catalog/profile seeder (1,000 titles / 20,000 profiles), and event simulator.
- **Phase 3 (complete):** Versioned `v1` offline/online feature store with point-in-time joins (`event_time < as_of_time`) and freshness tracker (`services/features/`), multi-source candidate generation (co-watch, genre affinity, regional popular, newly added), pure-Python trainable logistic-regression Stage-2 ranker with timeout/error hooks, hard regional & kids/maturity policy filters, 5-row homepage assembly with cross-row duplicate suppression (`services/recommender/`), and unit tests (`tests/`).
- **Phase 4+ (planned):** HTTP homepage serving API with SWR caching, circuit breaker, impression logging, offline evaluation, load testing, and chaos drills.

> **Note on estimates vs benchmarks:** All capacity, bandwidth, memory, and latency figures in this repository are **back-of-the-envelope exercise estimates**, not measured benchmarks. Actual local and staged numbers will be recorded in the reserved benchmark tables once Phase 4+ serving and load tests exist.

## Requirements Coverage (F1–F6 & N1–N5)

| ID | Category | Requirement | Status | Artifacts / Modules |
| --- | --- | --- | --- | --- |
| **F1** | Functional | Multi-row personalized homepage serving (candidates, Stage-2 ranking, row assembly) | **Phase 3 pipeline complete** (HTTP API Phase 4+) | `services/recommender/`, `schemas/contracts/homepage_response.json` |
| **F2** | Functional | Viewing event ingestion (`play`, `pause`, `completion`, `rating` with `rating_value` 1–5 rule) | **Phase 2 complete** | `schemas/events/viewing_event.*`, `services/ingest/validation.py`, `pipeline.py` |
| **F3** | Functional | Impression logging per rendered row for attribution, eval, and training | Phase 1 schema (emission Phase 4+) | `schemas/events/impression_event.*` |
| **F4** | Functional | Nearline/online profile feature updates from validated viewing events | **Phase 3 `v1` store complete** | `services/features/store.py`, `tests/test_features.py` |
| **F5** | Functional | Cold-start & regional/maturity-safe popular fallback rails | **Phase 3 complete** (HTTP cache Phase 4+) | `services/recommender/candidates.py`, `policy.py`, `pipeline.py` |
| **F6** | Functional | GDPR/CCPA profile deletion cascade (ledger → tombstone → purge → ingest fence → retrain anti-join) | **Phase 2–3 complete** (online/offline cascade + PIT anti-join) | `services/ingest/deletion.py`, `services/features/store.py`, `tests/test_deletion_cascade.py` |
| **N1** | Non-Functional | p95 homepage latency budget `< 200 ms` (separate cache-hit & cache-miss budgets) | Budget + ranker timeout hook ready (load test Phase 4+) | `docs/01-architecture.md`, `services/recommender/ranker.py` |
| **N2** | Non-Functional | Throughput & storage sized for 20M profiles / 200M req / 1B events per day | Sizing complete; 1k/20k local seed built | `docs/02-capacity-and-caching.md`, `scripts/seed_catalog.py` |
| **N3** | Non-Functional | Availability & explicit degradation ladder under Redis/ranker faults | **T2/T5 fallback & timeout hooks ready** (breaker Phase 4+) | `services/recommender/ranker.py`, `pipeline.py`, `docs/03-failure-walkthrough.md` |
| **N4** | Non-Functional | Deduplication, late, and out-of-order viewing event resilience | **Phase 2 complete** | `services/ingest/pipeline.py`, `tests/test_idempotency.py`, `scripts/simulate_events.py` |
| **N5** | Non-Functional | Privacy, versioned cache/model/feature keys, and reproducible contracts | **Phase 2–3 complete** | `services/ingest/cache.py`, `services/features/store.py`, `schemas/` |

## Feature Store & Recommender Overview (Phase 3)

- **Versioned `v1` features ([`services/features/store.py`](services/features/store.py)):**
  - *Offline batch:* profile top genres, weighted genre scores, watch/completion counts, completion rate, average rating, cold-start flag; title blended popularity, completion rate, avg rating, release age, and exponential recency score.
  - *Online session:* last-`N` recent `title_ids`, deduplicated `recent_genres`, and in-progress `continue_watching_title_ids`.
  - *Point-in-time joins:* `point_in_time_events(..., as_of_time=...)` strictly enforces `event_time < as_of_time` and excludes tombstoned/deleted profiles (including `build_point_in_time_training_rows` retrain anti-join).
  - *Freshness tracker:* exposes `feature_version` (`"v1"`), `last_updated_at`, `age_seconds`, and `is_stale`.
- **Two-stage recommender ([`services/recommender/`](services/recommender/)):**
  - *Policy filters ([`policy.py`](services/recommender/policy.py)):* fail-closed regional availability and parental/maturity ceiling checks (kids profiles are capped at `PG` even if misconfigured).
  - *Candidate generation ([`candidates.py`](services/recommender/candidates.py)):* retrieves up to ~500 eligible titles across item-item co-watch similarity (`CoWatchIndex`), genre affinity, regional popularity (cold-start user fallback), and newly added releases (cold-start title exposure).
  - *Stage-2 ranker ([`ranker.py`](services/recommender/ranker.py)):* pure-Python trainable logistic regression (`LinearRanker` with SGD + L2) scoring `(profile_features, recent_activity, title_features)`, exposing `timeout_ms`, `simulate_error`, and `scorer_hook` so Phase 4's serving layer can trip the circuit breaker to the `T2` heuristic fallback.
  - *5-row homepage assembly ([`pipeline.py`](services/recommender/pipeline.py)):* builds **Continue Watching**, **Top Picks for You**, **Because You Watched X**, **Trending in Your Region**, and **Newly Added**, enforcing cross-row duplicate suppression and reporting `suppressed_duplicates` and `feature_version` in `metadata`.

## Capacity Assumptions (Exercise Estimates — Not Measured Benchmarks)

Full derivations live in [`docs/02-capacity-and-caching.md`](docs/02-capacity-and-caching.md).

| Metric | Daily Volume | Average Rate | Peak Rate (3× diurnal) | Notes |
| --- | ---: | ---: | ---: | --- |
| Active profiles (DAU) | 20M | — | — | Assumed unique profiles/day |
| Homepage requests | 200M | ~2,315 req/s | ~6,944 req/s | ~10 req/profile/day |
| Viewing events | 1B | ~11,574 events/s | ~34,722 events/s | ~50 events/profile/day (~350 B/event → ~350 GB/day raw) |
| Impression events (1 per row, 10 rows/req) | 2B | ~23,148 events/s | ~69,444 events/s | 10× request write amplification (~450 B/event → ~900 GB/day raw) |
| Exploded title impressions (15 titles/row) | 30B | ~347,222 rows/s | ~1,041,667 rows/s | Lakehouse fan-out only; avoided on online bus |
| Combined raw event ingress | ~1.25 TB/day | ~14.5 MB/s | ~43.4 MB/s | Uncompressed JSON; ~312 GB/day w/ ~4:1 compression |
| Cache-miss serving QPS (15–20% miss) | 30M–40M | ~347–463 req/s | ~1,042–1,389 req/s | Hits Stage-1 + Stage-2 pipeline |
| Homepage cache working set (compressed ~2 KB) | 4M hot / 20M DAU | — | — | ~8 GB raw hot (~12–16 GB w/ overhead); ~40 GB full DAU |
| Feature working set (~2 KB/profile) | 20M DAU | — | — | ~40 GB raw (~60–80 GB w/ Redis overhead) |

## Repository Layout

```text
recslate/
├── README.md
├── Makefile
├── docker-compose.yml
├── .gitignore
├── docs/
│   ├── 01-architecture.md
│   ├── 02-capacity-and-caching.md
│   └── 03-failure-walkthrough.md
├── schemas/
│   ├── events/
│   │   ├── viewing_event.avsc
│   │   ├── viewing_event.json
│   │   ├── impression_event.avsc
│   │   └── impression_event.json
│   └── contracts/
│       └── homepage_response.json
├── services/
│   ├── ingest/
│   │   ├── __init__.py
│   │   ├── cache.py
│   │   ├── deletion.py
│   │   ├── pipeline.py
│   │   ├── storage.py
│   │   └── validation.py
│   ├── features/
│   │   ├── __init__.py
│   │   └── store.py
│   ├── recommender/
│   │   ├── __init__.py
│   │   ├── candidates.py
│   │   ├── pipeline.py
│   │   ├── policy.py
│   │   └── ranker.py
│   ├── serving/__init__.py
│   └── eval/__init__.py
├── scripts/
│   ├── seed_catalog.py
│   └── simulate_events.py
├── tests/
│   ├── test_idempotency.py
│   ├── test_deletion_cascade.py
│   ├── test_features.py
│   └── test_recommender.py
└── web-demo/
    └── .gitkeep
```

## Quickstart (Phase 1–3)

Prerequisites on macOS: Python 3.11+ (Docker Desktop or Colima optional for Redis/Postgres).

### Run tests (no Docker or ML libs required)

```bash
# Via Make (runs pytest if installed, otherwise python3 -m unittest)
make test

# Directly with pytest (when installed)
pytest -q

# Or directly with stdlib unittest
python3 -m unittest discover -s tests -v
```

### Seed synthetic catalog/profiles and run event simulation

```bash
make sim
```

### Optional local Docker infra (Redis 7.2 + Postgres 16)

```bash
make up     # Start Redis 7.2 and Postgres 16 with healthchecks
make down   # Stop and remove containers
```

Phase 4+ placeholder targets:

```bash
make loadtest  # Phase 4+: homepage p95 latency & throughput load test harness
make chaos     # Phase 4+: Redis/ranker fault-injection walkthrough drills
```

## Planned Extension: Pro Reliability & Replay Kit

A planned companion extension—the **Pro Reliability & Replay Kit**—will build on these schemas, ingest fences, versioned features, and failure walkthroughs with deterministic event-log replay, shadow-traffic diffing, deletion-cascade verification tests, and automated chaos scenarios targeting the degradation ladder in [`docs/01-architecture.md`](docs/01-architecture.md).

## License

This project is released under the **MIT License**.
