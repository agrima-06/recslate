# recslate

**recslate** is a Netflix-inspired homepage recommendation system designed to run locally on macOS via Docker and Python, while being sized mathematically for **20M daily active profiles**, **200M homepage requests/day**, and **1B viewing events/day**.

Core logic, HTTP serving (`http.server` fallback), offline evaluation, load testing, chaos drills, and unit tests run with **pure Python stdlib** (no mandatory third-party ML, load-test, or web framework installs required), alongside optional adapters for **FastAPI**, **Redis**, and **Postgres**.

## Status & Scope

- **Phase 1 (complete):** Repository scaffold, Docker Compose infra (Redis + Postgres), Avro & JSON Schemas, architecture/capacity/failure docs.
- **Phase 2 (complete):** Viewing-event validator, idempotent SQLite/Postgres storage, fake/Redis cache adapters, watermark & fencing ingest pipeline, fence-first GDPR/CCPA deletion cascade & audit log, synthetic catalog/profile seeder (1,000 titles / 20,000 profiles), and event simulator.
- **Phase 3 (complete):** Versioned `v1` offline/online feature store with point-in-time joins (`event_time < as_of_time`) and freshness tracker, multi-source candidate generation, pure-Python trainable logistic-regression Stage-2 ranker with timeout/error hooks, hard regional & kids/maturity policy filters, and 5-row homepage assembly with cross-row duplicate suppression.
- **Phase 4 (complete):** `HomepageService` orchestration, versioned cache-aside + soft/hard TTL (SWR), Stage-2 circuit breaker, graceful `T0`–`T5` degradation, row-level `impression_event` logging, stdlib HTTP server + optional FastAPI adapter, and observability headers.
- **Phase 5 (complete):** Offline recommendation quality evaluation & drift detection (`services/eval/`), stdlib load-test harness (`scripts/load_test.py`), repeatable chaos drills (`scripts/chaos_drill.py`), unit tests (`tests/test_eval_and_chaos.py`), and local measured in-process benchmark table in [`docs/01-architecture.md`](docs/01-architecture.md).

> **Estimates vs measured numbers:** The 20M / 200M / 1B capacity figures are **exercise estimates**. Local in-process measurements from `make loadtest` / `make chaos` are recorded separately in [`docs/01-architecture.md`](docs/01-architecture.md) and do not include networked Redis/Postgres overhead. Offline quality reports (`make eval`) are kept strictly separate from service latency reports.

## Requirements Coverage (F1–F6 & N1–N5)

| ID | Category | Requirement | Status | Artifacts / Modules |
| --- | --- | --- | --- | --- |
| **F1** | Functional | Multi-row personalized homepage serving (candidates, Stage-2 ranking, row assembly) | **Complete** | `services/recommender/`, `services/serving/`, `schemas/contracts/homepage_response.json` |
| **F2** | Functional | Viewing event ingestion (`play`, `pause`, `completion`, `rating` with `rating_value` 1–5 rule) | **Complete** | `services/ingest/`, `POST /v1/events` |
| **F3** | Functional | Impression logging per rendered row for attribution, eval, and training | **Complete** | `services/serving/impressions.py`, `services/eval/`, `schemas/events/impression_event.*` |
| **F4** | Functional | Nearline/online profile feature updates from validated viewing events | **Complete** | `services/features/store.py`, `tests/test_features.py` |
| **F5** | Functional | Cold-start & regional/maturity-safe popular fallback rails | **Complete** | `services/recommender/candidates.py`, `services/serving/service.py` |
| **F6** | Functional | GDPR/CCPA profile deletion cascade (ledger → tombstone → purge → ingest fence → retrain anti-join) | **Complete** | `services/ingest/deletion.py`, `POST /v1/profiles/{profile_id}/delete`, `scripts/chaos_drill.py` |
| **N1** | Non-Functional | p95 homepage latency budget `< 200 ms` (separate cache-hit & cache-miss budgets) | **Complete (local in-process measured)** | `docs/01-architecture.md`, `scripts/load_test.py` |
| **N2** | Non-Functional | Throughput & storage sized for 20M profiles / 200M req / 1B events per day | **Complete (exercise math + 1k/20k seed)** | `docs/02-capacity-and-caching.md`, `scripts/seed_catalog.py` |
| **N3** | Non-Functional | Availability & explicit degradation ladder under Redis/ranker faults | **Complete (breaker + T0–T5 + chaos drills)** | `services/serving/circuit_breaker.py`, `scripts/chaos_drill.py` |
| **N4** | Non-Functional | Deduplication, late, and out-of-order viewing event resilience | **Complete** | `services/ingest/pipeline.py`, `tests/test_idempotency.py`, `scripts/chaos_drill.py` |
| **N5** | Non-Functional | Privacy, versioned cache/model/feature keys, and reproducible contracts | **Complete** | `hp:v1:{model}:{feature}:{region}:{maturity}:{profile}`, `services/eval/`, `schemas/` |

## Serving API Overview (Phase 4)

| Method | Path | Purpose | Status Codes |
| --- | --- | --- | --- |
| `GET` | `/v1/homepage?profile_id=...&region=...` | Serves 5-row homepage (`homepage_response.json`), runs SWR cache-aside, circuit breaker, deletion bypass, and emits row-level impressions | `200`, `400` |
| `POST` | `/v1/events` | Validates and ingests a `viewing_event` idempotently (watermarks + deletion fence) | `202`, `400` |
| `POST` | `/v1/profiles/{profile_id}/delete` | Executes fence-first GDPR/CCPA deletion cascade and returns audit record | `200`, `400` |
| `GET` | `/health` | Service health, cache probe, ingest metrics, impression count, SWR refresh count, and circuit-breaker snapshot | `200` |

**Response headers (`/v1/homepage`):** `X-Latency-Ms`, `X-Cache-Status` (`hit`/`stale`/`miss`/`bypass`), `X-Fallback-Used`, `X-Model-Version`, `X-Feature-Version`.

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
│   ├── serving/
│   │   ├── __init__.py
│   │   ├── api.py
│   │   ├── circuit_breaker.py
│   │   ├── impressions.py
│   │   └── service.py
│   └── eval/
│       ├── __init__.py
│       └── evaluate_recommendations.py
├── scripts/
│   ├── seed_catalog.py
│   ├── simulate_events.py
│   ├── load_test.py
│   └── chaos_drill.py
├── tests/
│   ├── test_idempotency.py
│   ├── test_deletion_cascade.py
│   ├── test_features.py
│   ├── test_recommender.py
│   ├── test_serving.py
│   └── test_eval_and_chaos.py
└── web-demo/
    └── .gitkeep
```

## Quickstart (All Core Phases 1–5)

### Run tests (zero external deps, no Docker required)

```bash
make test
# Or directly:
pytest -q                                # if pytest is installed
python3 -m unittest discover -s tests -v # stdlib fallback
```

### Offline evaluation, load test, chaos drills, and simulation

```bash
# Offline quality report (NDCG@K, Recall@K, CTR proxy, coverage, drift)
make eval
python3 services/eval/evaluate_recommendations.py --num-titles 300 --num-profiles 60 --k 10

# Service latency & throughput load test (cache_hit, cache_miss, mixed)
make loadtest
python3 scripts/load_test.py --scenario all --requests-per-scenario 200
# Optional live HTTP target:
python3 scripts/load_test.py --url http://127.0.0.1:8000 --requests-per-scenario 100

# Repeatable chaos drills (T4 Redis outage, T2 ranker timeout, dup/late events, deletion fence)
make chaos

# Synthetic catalog/profile seed + event stream simulation
make sim
```

### Run local serving API (stdlib `http.server`)

```bash
python3 -m services.serving.api --host 127.0.0.1 --port 8000
curl -i "http://127.0.0.1:8000/v1/homepage?profile_id=prof-000001&region=US"
curl "http://127.0.0.1:8000/health"
```

### Optional local Docker infra (Redis 7.2 + Postgres 16)

```bash
make up
make down
```

## Planned Extension: Pro Reliability & Replay Kit

A planned companion extension—the **Pro Reliability & Replay Kit**—will build on these schemas, ingest fences, versioned features, SWR serving layer, impression logs, and chaos drills with deterministic event-log replay, shadow-traffic diffing, deletion-cascade verification suites, and production-grade telemetry exporters.

## License

This project is released under the **MIT License**.
