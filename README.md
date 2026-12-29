# recslate

**recslate** is a Netflix-inspired homepage recommendation system designed to run locally on macOS via Docker and Python, while being sized mathematically for **20M daily active profiles**, **200M homepage requests/day**, and **1B viewing events/day**.

Core logic, HTTP serving (`http.server` fallback), and unit tests run with **pure Python stdlib** (no mandatory third-party ML or web framework installs required), alongside optional adapters for **FastAPI**, **Redis**, and **Postgres**.

## Status & Scope

- **Phase 1 (complete):** Repository scaffold, Docker Compose infra (Redis + Postgres), Avro & JSON Schemas, architecture/capacity/failure docs.
- **Phase 2 (complete):** Viewing-event validator, idempotent SQLite/Postgres storage, fake/Redis cache adapters, watermark & fencing ingest pipeline, fence-first GDPR/CCPA deletion cascade & audit log, synthetic catalog/profile seeder (1,000 titles / 20,000 profiles), and event simulator.
- **Phase 3 (complete):** Versioned `v1` offline/online feature store with point-in-time joins (`event_time < as_of_time`) and freshness tracker, multi-source candidate generation, pure-Python trainable logistic-regression Stage-2 ranker with timeout/error hooks, hard regional & kids/maturity policy filters, and 5-row homepage assembly with cross-row duplicate suppression.
- **Phase 4 (complete):** `HomepageService` orchestration, versioned cache-aside + soft/hard TTL (SWR), Stage-2 circuit breaker, graceful `T0`–`T5` degradation, row-level `impression_event` logging, stdlib HTTP server + optional FastAPI adapter, and observability headers (`services/serving/`, `tests/test_serving.py`).
- **Phase 5+ (planned):** Offline evaluation metrics (NDCG/MRR/coverage/slice checks), load testing, chaos drills, and interactive web demo.

> **Note on estimates vs benchmarks:** All capacity, bandwidth, memory, and latency figures in docs are **back-of-the-envelope exercise estimates**, not measured benchmarks. Actual measured numbers will be recorded in the reserved benchmark table once Phase 5+ load tests run.

## Requirements Coverage (F1–F6 & N1–N5)

| ID | Category | Requirement | Status | Artifacts / Modules |
| --- | --- | --- | --- | --- |
| **F1** | Functional | Multi-row personalized homepage serving (candidates, Stage-2 ranking, row assembly) | **Phase 4 complete** | `services/recommender/`, `services/serving/`, `schemas/contracts/homepage_response.json` |
| **F2** | Functional | Viewing event ingestion (`play`, `pause`, `completion`, `rating` with `rating_value` 1–5 rule) | **Phase 2 + HTTP API complete** | `services/ingest/`, `POST /v1/events` |
| **F3** | Functional | Impression logging per rendered row for attribution, eval, and training | **Phase 4 emission complete** (offline eval Phase 5+) | `services/serving/impressions.py`, `schemas/events/impression_event.*` |
| **F4** | Functional | Nearline/online profile feature updates from validated viewing events | **Phase 3 `v1` store complete** | `services/features/store.py`, `tests/test_features.py` |
| **F5** | Functional | Cold-start & regional/maturity-safe popular fallback rails | **Phase 4 complete (w/ L1 RAM fallback)** | `services/recommender/candidates.py`, `services/serving/service.py` |
| **F6** | Functional | GDPR/CCPA profile deletion cascade (ledger → tombstone → purge → ingest fence → retrain anti-join) | **Phase 4 complete** (online/offline cascade + HTTP route + cache bypass + PIT anti-join) | `services/ingest/deletion.py`, `POST /v1/profiles/{profile_id}/delete` |
| **N1** | Non-Functional | p95 homepage latency budget `< 200 ms` (separate cache-hit & cache-miss budgets) | **Headers & SWR complete** (load test Phase 5+) | `docs/01-architecture.md`, `services/serving/` |
| **N2** | Non-Functional | Throughput & storage sized for 20M profiles / 200M req / 1B events per day | Sizing complete; 1k/20k local seed built | `docs/02-capacity-and-caching.md`, `scripts/seed_catalog.py` |
| **N3** | Non-Functional | Availability & explicit degradation ladder under Redis/ranker faults | **Phase 4 circuit breaker + T0–T5 complete** (chaos drills Phase 5+) | `services/serving/circuit_breaker.py`, `service.py` |
| **N4** | Non-Functional | Deduplication, late, and out-of-order viewing event resilience | **Phase 2 complete** | `services/ingest/pipeline.py`, `tests/test_idempotency.py` |
| **N5** | Non-Functional | Privacy, versioned cache/model/feature keys, and reproducible contracts | **Phase 4 complete** | `hp:v1:{model}:{feature}:{region}:{maturity}:{profile}`, `schemas/` |

## Serving API Overview (Phase 4)

### Endpoints

| Method | Path | Purpose | Status Codes |
| --- | --- | --- | --- |
| `GET` | `/v1/homepage?profile_id=...&region=...` | Serves personalized 5-row homepage (`homepage_response.json`), runs SWR cache-aside, circuit breaker, deletion bypass, and emits row-level impressions | `200`, `400` |
| `POST` | `/v1/events` | Validates and ingests a `viewing_event` idempotently (watermarks + deletion fence) | `202`, `400` |
| `POST` | `/v1/profiles/{profile_id}/delete` | Executes fence-first GDPR/CCPA deletion cascade and returns audit record | `200`, `400` |
| `GET` | `/health` | Returns service health, cache probe, ingest metrics, impression count, SWR refresh count, and circuit-breaker snapshot | `200` |

### Response Headers (`/v1/homepage`)

| Header | Values / Meaning |
| --- | --- |
| `X-Latency-Ms` | Server-side latency in milliseconds |
| `X-Cache-Status` | `hit`, `stale`, `miss`, or `bypass` (schema `stale_hit` → header `stale`; `unavailable` → header `bypass`) |
| `X-Fallback-Used` | `true` or `false` |
| `X-Model-Version` | Active Stage-2 ranker version (e.g., `logreg-v1`) |
| `X-Feature-Version` | Active feature schema version (e.g., `v1`) |

### Versioned Cache Key & Degradation

- Cache key: `hp:v1:{model_version}:{feature_version}:{region}:{maturity}:{profile_id}` (matches Phase 2 deletion invalidation pattern `hp:v1:*:*:*:*:{profile_id}`).
- Soft/hard TTL (SWR): default `900s` soft TTL / `3600s` hard TTL; stale hits return immediately (`degradation_tier="T1"`) and trigger the refresh hook.
- Stage-2 `CircuitBreaker`: trips after consecutive ranker timeouts/errors, cools down to `half_open`, and serves stale cache or `T2` popular fallback.
- Redis/cache outage: degrades cleanly to in-process L1 RAM region/maturity-safe popular rails (`T4`, `fallback_reason="redis_outage"`).
- Deleted profile: always bypasses cache (`T5`, `cache_status="bypass"`, `fallback_reason="deleted_profile"`) and never repopulates personalized entries.
- Optional FastAPI adapter: `services.serving.create_fastapi_app(service)` wraps the same `HomepageService` when `fastapi` + `uvicorn` are installed.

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
│   └── eval/__init__.py
├── scripts/
│   ├── seed_catalog.py
│   └── simulate_events.py
├── tests/
│   ├── test_idempotency.py
│   ├── test_deletion_cascade.py
│   ├── test_features.py
│   ├── test_recommender.py
│   └── test_serving.py
└── web-demo/
    └── .gitkeep
```

## Quickstart (Phase 1–4)

### Run tests (zero external deps, no Docker required)

```bash
make test
# Or directly:
pytest -q                                # if pytest is installed
python3 -m unittest discover -s tests -v # stdlib fallback
```

### Run local serving API (stdlib `http.server`)

```bash
python3 -m services.serving.api --host 127.0.0.1 --port 8000
# Example calls:
curl -i "http://127.0.0.1:8000/v1/homepage?profile_id=prof-000001&region=US"
curl "http://127.0.0.1:8000/health"
```

### Seed synthetic catalog/profiles and run event simulation

```bash
make sim
```

### Optional local Docker infra (Redis 7.2 + Postgres 16)

```bash
make up
make down
```

Phase 5+ placeholder targets:

```bash
make loadtest  # Phase 5+: homepage p95 latency & throughput load test harness
make chaos     # Phase 5+: Redis/ranker fault-injection walkthrough drills
```

## Planned Extension: Pro Reliability & Replay Kit

A planned companion extension—the **Pro Reliability & Replay Kit**—will build on these schemas, ingest fences, versioned features, SWR serving layer, and impression logs with deterministic event-log replay, shadow-traffic diffing, deletion-cascade verification tests, and automated chaos scenarios targeting the degradation ladder in [`docs/01-architecture.md`](docs/01-architecture.md).

## License

This project is released under the **MIT License**.
