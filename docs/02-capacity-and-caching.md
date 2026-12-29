# 02 — Capacity Math, Caching & Key Design

This document derives the throughput, write-amplification, bandwidth, and Redis working-set estimates for `recslate`, along with cache key versioning, TTL/SWR policy, cold-start fallbacks, and Redis eviction safety.

> **Important:** Every number in this document is a **mathematical exercise estimate** derived from the stated assumptions (`86,400 s/day`), **not a measured benchmark**.

## Baseline Assumptions

| Parameter | Assumed Value | Derivation / Basis |
| --- | --- | --- |
| Seconds per day | `86,400 s` | Exact constant |
| Daily active profiles (DAU) | `20,000,000` | Stated target (20M) |
| Homepage requests / day | `200,000,000` | Stated target (200M → avg `10 req/profile/day`) |
| Viewing events / day | `1,000,000,000` | Stated target (1B → avg `50 events/profile/day`) |
| Rows per homepage (`R`) | `10` | Assumed average rendered rails |
| Titles per row (`T`) | `15` | Assumed average visible/scrollable titles per rail |
| Diurnal peak factor | `3×` avg | Typical evening streaming peak |
| Burst / spike headroom factor | `5×` avg | Short traffic spikes / client retries |

## Throughput Math (20M / 200M / 1B)

| Stream | Daily Volume | Average Rate | Peak (3×) | Burst (5×) |
| --- | ---: | ---: | ---: | ---: |
| Homepage requests | 200M | `2,315 req/s` | `6,944 req/s` | `11,574 req/s` |
| Viewing events | 1B | `11,574 events/s` | `34,722 events/s` | `57,870 events/s` |
| Impression events (1 per row, `R = 10`) | 2B | `23,148 events/s` | `69,444 events/s` | `115,741 events/s` |
| Title impressions (exploded `R × T = 150`) | 30B | `347,222 rows/s` | `1,041,667 rows/s` | `1,736,111 rows/s` |
| Cache-miss pipeline (15–20% miss rate) | 30M–40M | `347–463 req/s` | `1,042–1,389 req/s` | `1,736–2,315 req/s` |

### Impression Write Amplification

Each homepage request generates **`R = 10`** rows containing **`T = 15`** titles (`150` total title slots).

- **Naive design (1 event per title):** `200M × 150 = 30B events/day` (`~347k events/s` avg, `~1.04M/s` peak). This creates **150× write amplification** relative to homepage requests.
- **Chosen design (`impression_event` per row):** Log one record per rendered row containing `title_ids[]`: `200M × 10 = 2B events/day` (`~23.1k events/s` avg, `~69.4k/s` peak). This cuts online bus writes by **15×** while preserving row position, slate composition, `model_version`, `cache_status`, and `fallback_reason`.
- **Offline explosion:** Only batch training/attribution jobs in the lakehouse explode `title_ids[]` into 30B `(request_id, row_index, position, title_id)` rows when computing position-debiased labels.

### Daily Storage & Bandwidth Estimates

| Payload | Est. Uncompressed JSON Size | Daily Raw Volume | Avg Ingress | Peak Ingress (3×) | Compressed (~4:1) / Day |
| --- | ---: | ---: | ---: | ---: | ---: |
| `viewing_event` (1B/day) | ~350 B | ~350 GB | ~4.05 MB/s | ~12.2 MB/s | ~87.5 GB |
| `impression_event` (2B/day) | ~450 B | ~900 GB | ~10.42 MB/s | ~31.3 MB/s | ~225 GB |
| **Combined Events** | — | **~1.25 TB** | **~14.5 MB/s** | **~43.4 MB/s** | **~312.5 GB** |

Over 30 days (before cold tiering), compressed event storage is roughly `~9.4 TB/month` (`~114 TB/year`, excluding replication factor).

## Redis Working Set Estimates

Calculations assume ~1.5×–2.0× Redis memory overhead for key strings, metadata, and allocator fragmentation.

| Key Class | Cardinality | Raw Value Size | Raw Working Set | Est. Redis RAM (w/ overhead) | Instance Type |
| --- | ---: | ---: | ---: | ---: | --- |
| Homepage response cache (uncompressed) | 4M hot (20% DAU) | ~6 KB | ~24 GB | ~36–48 GB | Cache cluster (`allkeys-lru`) |
| Homepage response cache (compressed) | 4M hot (20% DAU) | ~2 KB | ~8 GB | ~12–16 GB | Cache cluster (`allkeys-lru`) |
| Homepage response cache (full DAU, compressed) | 20M DAU | ~2 KB | ~40 GB | ~60–80 GB | Cache cluster (`allkeys-lru`) |
| Online user features (recent plays + summary) | 20M DAU | ~2 KB | ~40 GB | ~60–80 GB | Feature cluster (`volatile-ttl` / sized) |
| Popular fallback rails (`200 regions × 6 maturity`) | 1,200 | ~6 KB | ~7.2 MB | ~15 MB | Replicated + L1 RAM |
| Deletion fences / tombstones (30d @ 100k/day) | 3M | ~128 B | ~384 MB | ~0.6–1.0 GB | **Dedicated `noeviction` Redis** |

**Illustrative cluster footprint (exercise estimate, primary + 1 replica, ~30% headroom):**
- **Homepage Cache Cluster (compressed hot set):** ~20–32 GB usable (e.g., 2–3 shards + replicas); ~80–100 GB usable if caching full 20M DAU.
- **Online Feature Cluster:** ~80–100 GB usable (e.g., 4–6 shards × 24 GB + replicas).
- **State / Deletion Fence Cluster:** ~2–4 GB usable (`noeviction` + AOF `everysec` / Postgres-backed).

## Versioned Cache Key Design

Cache keys include explicit version namespaces so model rollouts, schema changes, and policy updates never deserialize stale formats or mix rankings:

```text
# Personalized homepage response (evictable cache cluster)
hp:v1:{model_ver}:{policy_ver}:{region}:{maturity}:{profile_id}

# Precomputed popular fallback slate (cache cluster + L1 in-process mirror)
fb:v1:{model_ver}:{region}:{maturity}

# Online profile feature vector (feature cluster)
ft:v1:{feat_ver}:{profile_id}

# Deletion fence / tombstone (dedicated noeviction store, NOT shared with LRU cache)
del:fence:v1:{profile_id}

# Viewing event idempotency key (dedicated noeviction store / TTL-bounded dedupe window)
evt:seen:v1:{event_id}
```

### Design Rules
- **Instant model rollback / canary:** Flipping `{model_ver}` immediately isolates cache entries with zero manual `FLUSHDB` risk.
- **Region & maturity safety:** Including `{region}` and `{maturity}` inside the key prevents cross-region licensing leaks or mature titles leaking into kids profiles.
- **Key compaction:** In production, `{model_ver}` and `{policy_ver}` are short tokens (e.g., `m42`, `p3`) to keep key metadata small across millions of entries.

## TTL & Stale-While-Revalidate (SWR) Policy

| Entry | Soft Fresh TTL | Hard Expiry (SWR Window) | Refresh / Invalidation Trigger |
| --- | ---: | ---: | --- |
| Personalized homepage (`hp:v1:...`) | `15 min` | `60 min` | Background async refresh when age > `15 min`; jitter ±10% to prevent thundering herds |
| Event-driven refresh (`completion` / `rating`) | Immediate soft mark | `60 min` | Debounced refresh / mark stale so user sees updated rails on next load |
| Popular fallback rails (`fb:v1:...`) | `10 min` | `60 min` | Scheduled batch rebuild every 10 min; L1 RAM copy refreshes asynchronously |
| Online user features (`ft:v1:...`) | `7 days` rolling | `30 days` | Incremental update from `viewing_event`; rebuilt on miss from Postgres/store |
| Deletion fence (`del:fence:v1:...`) | Never stale | Never LRU-evicted | Removed only after full purge + retention window audit (typically ≥ 30–90 days) |

Each cached homepage envelope stores `{ generated_at, soft_expires_at, model_version, payload }`. On a hit where `soft_expires_at < now < hard_expires_at`, the serving API returns immediately with `cache_status: "stale_hit"` and triggers a deduplicated single-flight background recompute (keyed by profile + version) to avoid cache stampedes.

## Cold-Start & Popular Fallback Strategy

When a profile has little or no history (new profile, guest profile, or feature-store miss):
1. Check `fb:v1:{model_ver}:{region}:{maturity}` in L1 in-process RAM first (zero network hop).
2. Fall back to Redis L2 copy if L1 is cold/stale.
3. Build a balanced multi-row slate from precomputed regional popularity, evergreen genre rails, and newly released titles—strictly filtered by `region` and `maturity_rating`.
4. Emit `impression_event` with `is_fallback: true` and `fallback_reason: "cold_start"` (or `"feature_timeout"` / `"redis_outage"`).
5. As soon as `viewing_event` records arrive (typically after 1–3 plays/ratings), switch seamlessly to personalized candidate generation on the next refresh.

## Why `allkeys-lru` Must NOT Share a Redis Instance with State or Deletion Fences

Using `--maxmemory-policy allkeys-lru` is ideal for **pure, reconstructible caches** (like `hp:v1:...`), because Redis automatically drops the least recently used entries under memory pressure.

However, if **non-cache state**—especially **GDPR/CCPA deletion fences (`del:fence:v1:...`)**, **tombstones**, or **ingest idempotency markers (`evt:seen:v1:...`)**—shares the same Redis instance configured with `allkeys-lru`:

1. **Silent privacy / compliance violation:** Under memory pressure, a deletion fence for an inactive (already deleted!) profile is by definition *least recently used*—making it the **first key Redis evicts**. Once evicted, late viewing events or cached rebuilds could resurrect or re-personalize a deleted profile.
2. **Broken idempotency & double counting:** Evicting `evt:seen:v1:{event_id}` prematurely lets Kafka/client retries re-apply duplicate plays or ratings, skewing profile features and metrics.
3. **Unpredictable failure modes:** Cache bursts (e.g., new show drop or crawler spike) directly corrupt durability-sensitive control keys instead of merely lowering cache hit rate.

### Required Separation Rule
- **Cache Redis cluster:** `allkeys-lru`, reconstructible payloads only (`hp:v1:...`, optional `fb:v1:...`). Losing or evicting any key only impacts latency/hit rate.
- **State / Fence Redis instance (or Postgres-backed):** `noeviction` + persistence (AOF) + alerting at >70% RAM. Always fall back to querying the Postgres deletion ledger if the Redis fence is unreachable—**never treat a missing fence on error as "not deleted."**
- **Local Compose note:** `docker-compose.yml` uses a single local Redis instance set to `noeviction` solely for developer simplicity on macOS.
