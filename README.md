# recslate

**recslate** is a Netflix-inspired homepage recommendation system designed to run locally on macOS via Docker and Python, while being sized mathematically for **20M daily active profiles**, **200M homepage requests/day**, and **1B viewing events/day**.

This repository is built incrementally in phases. **Phase 1 & Phase 2 (complete)** cover the monorepo scaffold, local infra, event/API schemas, architecture docs, validated idempotent viewing-event ingestion, late-event watermarks, fence-first GDPR/CCPA profile deletion cascade, synthetic seed/simulation scripts, and unit tests.

## Status & Scope

- **Phase 1 (complete):** Repository scaffold, Docker Compose infra (Redis + Postgres), Avro & JSON Schemas, architecture/capacity/failure docs.
- **Phase 2 (complete):** Viewing-event validator (`services/ingest/validation.py`), idempotent SQLite/Postgres storage (`storage.py`), fake/Redis cache adapters (`cache.py`), watermark & fencing ingest pipeline (`pipeline.py`), fence-first deletion cascade & audit log (`deletion.py`), synthetic catalog/profile seeder (`scripts/seed_catalog.py`), event simulator (`scripts/simulate_events.py`), and unit tests (`tests/`).
- **Phase 3+ (planned):** Nearline feature store, candidate generation & Stage-2 ranker, homepage serving API, offline evaluation, load testing, and chaos drills.

> **Note on estimates vs benchmarks:** All capacity, bandwidth, memory, and latency figures in this repository are **back-of-the-envelope exercise estimates**, not measured benchmarks. Actual local and staged numbers will be recorded in the reserved benchmark tables once Phase 3+ serving and load tests exist.

## Requirements Coverage (F1–F6 & N1–N5)

| ID | Category | Requirement | Status | Artifacts / Modules |
| --- | --- | --- | --- | --- |
| **F1** | Functional | Multi-row personalized homepage serving (candidates, Stage-2 ranking, row assembly) | Phase 1 design (impl Phase 3+) | `schemas/contracts/homepage_response.json`, `docs/01-architecture.md` |
| **F2** | Functional | Viewing event ingestion (`play`, `pause`, `completion`, `rating` with `rating_value` 1–5 rule) | **Phase 2 complete** | `schemas/events/viewing_event.*`, `services/ingest/validation.py`, `pipeline.py` |
| **F3** | Functional | Impression logging per rendered row for attribution, eval, and training | Phase 1 schema (impl Phase 3+) | `schemas/events/impression_event.*` |
| **F4** | Functional | Nearline/online profile feature updates from validated viewing events | Partial (`online_profile_history` updated in Phase 2) | `services/ingest/storage.py`, `services/features/` (Phase 3+) |
| **F5** | Functional | Cold-start & regional/maturity-safe popular fallback rails | Seed data ready (serving Phase 3+) | `scripts/seed_catalog.py`, `docs/02-capacity-and-caching.md` |
| **F6** | Functional | GDPR/CCPA profile deletion cascade (ledger → tombstone → purge → ingest fence → retrain anti-join) | **Phase 2 online/offline cascade complete** (retrain anti-join Phase 3+) | `services/ingest/deletion.py`, `tests/test_deletion_cascade.py`, `docs/03-failure-walkthrough.md` |
| **N1** | Non-Functional | p95 homepage latency budget `< 200 ms` (separate cache-hit & cache-miss budgets) | Phase 1 budget (load test Phase 3+) | `docs/01-architecture.md` |
| **N2** | Non-Functional | Throughput & storage sized for 20M profiles / 200M req / 1B events per day | Sizing complete; 1k/20k local seed built | `docs/02-capacity-and-caching.md`, `scripts/seed_catalog.py` |
| **N3** | Non-Functional | Availability & explicit degradation ladder under Redis/ranker faults | Partial (fence-safe partial-failure handling in Phase 2) | `services/ingest/deletion.py`, `docs/03-failure-walkthrough.md` |
| **N4** | Non-Functional | Deduplication, late, and out-of-order viewing event resilience | **Phase 2 complete** | `services/ingest/pipeline.py`, `tests/test_idempotency.py`, `scripts/simulate_events.py` |
| **N5** | Non-Functional | Privacy, versioned cache/model keys, and reproducible contracts | **Phase 2 fences & audit log complete** | `services/ingest/cache.py`, `deletion.py`, `schemas/` |

## Capacity Assumptions (Exercise Estimates — Not Measured Benchmarks)

Full derivations live in [`docs/02-capacity-and-caching.md`](docs/02-capacity-and-caching.md).

| Metric | Daily Volume | Average Rate | Peak Rate (3× diurnal) | Notes |
| --- | --- | --- | --- | --- |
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
│   ├── features/__init__.py
│   ├── recommender/__init__.py
│   ├── serving/__init__.py
│   └── eval/__init__.py
├── scripts/
│   ├── seed_catalog.py
│   └── simulate_events.py
├── tests/
│   ├── test_idempotency.py
│   └── test_deletion_cascade.py
└── web-demo/
    └── .gitkeep
```

## Quickstart (Phase 1–2)

Prerequisites on macOS: Python 3.11+ (Docker Desktop or Colima optional for Redis/Postgres).

### Run tests (no Docker required)

Unit tests use `sqlite:///:memory:` and `InMemoryFakeCache`, and require zero third-party packages:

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
# Seed 1,000 titles & 20,000 profiles into data/seed/ (gitignored) + run simulation
make sim

# Or invoke scripts directly with custom parameters
python3 scripts/seed_catalog.py --num-titles 1000 --num-profiles 20000 --output-dir data/seed
python3 scripts/simulate_events.py \
  --num-events 500 \
  --num-duplicates 40 \
  --num-late-in-grace 25 \
  --num-late-outside 25 \
  --num-deletions 10
```

### Optional local Docker infra (Redis 7.2 + Postgres 16)

```bash
make up     # Start Redis 7.2 and Postgres 16 with healthchecks
make down   # Stop and remove containers
```

To point the simulator at Postgres (requires `psycopg` or `psycopg2` installed locally):

```bash
python3 scripts/simulate_events.py --dsn postgresql://recslate:recslate@localhost:5432/recslate
```

Phase 3+ placeholder targets:

```bash
make loadtest  # Phase 3+: homepage p95 latency & throughput load test harness
make chaos     # Phase 3+: Redis/ranker fault-injection walkthrough drills
```

## Planned Extension: Pro Reliability & Replay Kit

A planned companion extension—the **Pro Reliability & Replay Kit**—will build on these schemas, ingest fences, and failure walkthroughs with deterministic event-log replay, shadow-traffic diffing, deletion-cascade verification tests, and automated chaos scenarios targeting the degradation ladder in [`docs/01-architecture.md`](docs/01-architecture.md).

## License

This project is released under the **MIT License**.
