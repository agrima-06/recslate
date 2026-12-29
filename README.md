# recslate

**recslate** is a Netflix-inspired homepage recommendation system designed to run locally on macOS via Docker and Python, while being sized mathematically for **20M daily active profiles**, **200M homepage requests/day**, and **1B viewing events/day**.

This repository is built incrementally in phases. **Phase 1 (complete)** establishes the monorepo scaffold, local infrastructure definition, event and API contract schemas, and architecture/operations documentation.

## Status & Scope

- **Phase 1 (this repo state):** Repository scaffold, Docker Compose infra (Redis + Postgres), Avro & JSON Schemas, architecture/capacity/failure docs, and empty service packages.
- **Phase 2+ (planned):** Ingestion pipeline, feature store, candidate generation & Stage-2 ranker, serving API, offline evaluation, synthetic simulation, load testing, and chaos drills.

> **Note on estimates vs benchmarks:** All capacity, bandwidth, memory, and latency figures in this repository are **back-of-the-envelope exercise estimates**, not measured benchmarks. Actual local and staged numbers will be recorded in the reserved benchmark tables once Phase 2+ services and load tests exist.

## Requirements Coverage (F1–F6 & N1–N5)

| ID | Category | Requirement | Phase 1 Artifacts | Planned Service / Phase |
| --- | --- | --- | --- | --- |
| **F1** | Functional | Multi-row personalized homepage serving (candidates, Stage-2 ranking, row assembly) | `schemas/contracts/homepage_response.json`, `docs/01-architecture.md` | `services/recommender/`, `services/serving/` (Phase 2+) |
| **F2** | Functional | Viewing event ingestion (`play`, `pause`, `completion`, `rating` with `rating_value` 1–5 rule) | `schemas/events/viewing_event.avsc`, `schemas/events/viewing_event.json` | `services/ingest/` (Phase 2+) |
| **F3** | Functional | Impression logging per rendered row for attribution, eval, and training | `schemas/events/impression_event.avsc`, `schemas/events/impression_event.json` | `services/serving/`, `services/eval/` (Phase 2+) |
| **F4** | Functional | Nearline/online profile feature updates from validated viewing events | `docs/01-architecture.md`, `docs/02-capacity-and-caching.md` | `services/features/` (Phase 2+) |
| **F5** | Functional | Cold-start & regional/maturity-safe popular fallback rails | `docs/02-capacity-and-caching.md`, `schemas/events/impression_event.json` | `services/recommender/`, `services/serving/` (Phase 2+) |
| **F6** | Functional | GDPR/CCPA profile deletion cascade (ledger → tombstone → purge → ingest fence → retrain anti-join) | `docs/03-failure-walkthrough.md` | `services/ingest/`, `services/features/`, `services/serving/` (Phase 2+) |
| **N1** | Non-Functional | p95 homepage latency budget `< 200 ms` (separate cache-hit & cache-miss budgets) | `docs/01-architecture.md` | `services/serving/`, `scripts/` load tests (Phase 2+) |
| **N2** | Non-Functional | Throughput & storage sized for 20M profiles / 200M req / 1B events per day | `docs/02-capacity-and-caching.md` | Sizing baseline for Phase 2+ |
| **N3** | Non-Functional | Availability & explicit degradation ladder under Redis/ranker faults | `docs/01-architecture.md`, `docs/03-failure-walkthrough.md` | `services/serving/`, `make chaos` (Phase 2+) |
| **N4** | Non-Functional | Deduplication, late, and out-of-order viewing event resilience | `docs/03-failure-walkthrough.md`, `schemas/events/viewing_event.*` | `services/ingest/`, `services/features/` (Phase 2+) |
| **N5** | Non-Functional | Privacy, versioned cache/model keys, and reproducible contracts | `docs/02-capacity-and-caching.md`, `schemas/` | `services/eval/`, CI checks (Phase 2+) |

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
│   │   └── __init__.py
│   ├── features/
│   │   └── __init__.py
│   ├── recommender/
│   │   └── __init__.py
│   ├── serving/
│   │   └── __init__.py
│   └── eval/
│       └── __init__.py
├── tests/
│   └── .gitkeep
├── scripts/
│   └── .gitkeep
└── web-demo/
    └── .gitkeep
```

## Quickstart (Phase 1 & Placeholders)

Prerequisites on macOS: Docker Desktop (or Colima) and Python 3.11+.

```bash
# Start local Redis 7.2 and Postgres 16
make up

# Stop and clean up containers
make down
```

Phase 2+ targets are already declared in the `Makefile` as clean placeholders:

```bash
make test      # Phase 2+: unit & contract tests (uses SQLite in-memory + fake cache)
make sim       # Phase 2+: synthetic viewing/impression event simulator
make loadtest  # Phase 2+: latency & throughput load test harness
make chaos     # Phase 2+: Redis/ranker fault-injection walkthrough drills
```

Unit tests are designed to run without Docker using `sqlite:///:memory:` and an in-memory fake cache (see comments in [`docker-compose.yml`](docker-compose.yml)).

## Planned Extension: Pro Reliability & Replay Kit

A planned companion extension—the **Pro Reliability & Replay Kit**—will build on these schemas and failure walkthroughs with deterministic event-log replay, shadow-traffic diffing, deletion-cascade verification tests, and automated chaos scenarios targeting the degradation ladder in [`docs/01-architecture.md`](docs/01-architecture.md).

## License

This project is released under the **MIT License**.
