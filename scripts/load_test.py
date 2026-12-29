"""Stdlib load-test harness measuring HomepageService latency, throughput, errors, and fallbacks."""

from __future__ import annotations

import argparse
from collections import Counter
from datetime import datetime, timedelta, timezone
import http.client
import json
from pathlib import Path
import random
import sys
import time
from typing import Any
from urllib.parse import urlparse

_REPO_ROOT = Path(__file__).resolve().parents[1]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

from scripts.seed_catalog import generate_catalog, generate_profiles
from services.serving import HomepageService


def percentile(values: list[float], pct: float) -> float:
    """Compute linear-interpolated percentile in [0, 100]."""
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = (len(ordered) - 1) * (pct / 100.0)
    lo = int(idx)
    hi = min(lo + 1, len(ordered) - 1)
    frac = idx - lo
    return round(ordered[lo] + (ordered[hi] - ordered[lo]) * frac, 3)


def _summarize(
    scenario: str,
    latencies_ms: list[float],
    elapsed_s: float,
    cache_counts: Counter[str],
    errors: int,
    fallbacks: int,
) -> dict[str, Any]:
    total = len(latencies_ms) + errors
    hits = cache_counts.get("hit", 0) + cache_counts.get("stale_hit", 0) + cache_counts.get("stale", 0)
    return {
        "report_type": "service_latency",
        "scenario": scenario,
        "requests": total,
        "rps": round(total / elapsed_s, 1) if elapsed_s > 0 else 0.0,
        "hit_rate": round(hits / total, 4) if total else 0.0,
        "error_rate": round(errors / total, 4) if total else 0.0,
        "fallback_rate": round(fallbacks / total, 4) if total else 0.0,
        "p50_ms": percentile(latencies_ms, 50),
        "p95_ms": percentile(latencies_ms, 95),
        "p99_ms": percentile(latencies_ms, 99),
        "mean_ms": round(sum(latencies_ms) / len(latencies_ms), 3) if latencies_ms else 0.0,
        "cache_status_counts": dict(sorted(cache_counts.items())),
    }


def run_inprocess_scenario(
    scenario: str,
    *,
    num_requests: int = 200,
    num_titles: int = 1000,
    num_profiles: int = 40,
    seed: int = 42,
) -> dict[str, Any]:
    """Run a deterministic in-process load scenario against ``HomepageService``."""
    rng = random.Random(seed)
    base_time = datetime(2026, 12, 30, 12, 0, 0, tzinfo=timezone.utc)
    current_time = [base_time]

    catalog = generate_catalog(num_titles, seed=seed, reference_time=base_time)
    profiles = generate_profiles(num_profiles, seed=seed)
    service = HomepageService(
        catalog,
        profiles,
        soft_ttl_seconds=60.0,
        hard_ttl_seconds=300.0,
        clock=lambda: current_time[0],
    )

    profile_ids = [p["profile_id"] for p in profiles]
    hit_pool = profile_ids[: max(5, len(profile_ids) // 2)]
    stale_pool = profile_ids[max(5, len(profile_ids) // 2) :]

    # Pre-warm pools depending on scenario.
    if scenario in {"cache_hit", "mixed"}:
        for pid in hit_pool:
            service.get_homepage(pid)
    if scenario == "mixed":
        # Warm stale_pool at base_time, then advance clock inside SWR window (120s).
        for pid in stale_pool:
            service.get_homepage(pid)
        current_time[0] = base_time + timedelta(seconds=120)

    latencies_ms: list[float] = []
    cache_counts: Counter[str] = Counter()
    errors = 0
    fallbacks = 0
    miss_counter = 0

    wall_start = time.perf_counter()
    for i in range(num_requests):
        if scenario == "cache_hit":
            pid = rng.choice(hit_pool)
        elif scenario == "cache_miss":
            miss_counter += 1
            pid = f"prof-miss-{miss_counter:06d}"
        else:
            # 60% fresh hit, 20% SWR stale hit, 20% uncached miss.
            bucket = i % 10
            if bucket < 6:
                # Keep hit_pool fresh by checking before soft TTL expires.
                current_time[0] = base_time + timedelta(seconds=30)
                pid = rng.choice(hit_pool)
            elif bucket < 8:
                current_time[0] = base_time + timedelta(seconds=120)
                pid = rng.choice(stale_pool)
            else:
                miss_counter += 1
                pid = f"prof-miss-{miss_counter:06d}"

        t0 = time.perf_counter()
        try:
            res = service.get_homepage(pid)
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            latencies_ms.append(elapsed_ms)
            cache_counts[str(res.payload["metadata"]["cache_status"])] += 1
            if res.payload["metadata"]["fallback"]:
                fallbacks += 1
        except Exception:
            errors += 1

    wall_elapsed = time.perf_counter() - wall_start
    service.storage.close()
    return _summarize(scenario, latencies_ms, wall_elapsed, cache_counts, errors, fallbacks)


def run_http_load_test(
    url: str,
    *,
    num_requests: int = 100,
    num_profiles: int = 20,
    seed: int = 42,
) -> dict[str, Any]:
    """Run load test against a live HTTP serving API using stdlib ``http.client``."""
    rng = random.Random(seed)
    parsed = urlparse(url)
    host = parsed.hostname or "127.0.0.1"
    port = parsed.port or (443 if parsed.scheme == "https" else 80)
    conn_cls = http.client.HTTPSConnection if parsed.scheme == "https" else http.client.HTTPConnection

    latencies_ms: list[float] = []
    cache_counts: Counter[str] = Counter()
    errors = 0
    fallbacks = 0

    wall_start = time.perf_counter()
    for _ in range(num_requests):
        pid = f"prof-{rng.randint(1, max(1, num_profiles)):06d}"
        path = f"/v1/homepage?profile_id={pid}&region=US"
        t0 = time.perf_counter()
        conn = conn_cls(host, port, timeout=5)
        try:
            conn.request("GET", path)
            resp = conn.getresponse()
            _ = resp.read()
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            if resp.status >= 400:
                errors += 1
            else:
                latencies_ms.append(elapsed_ms)
                cache_counts[str(resp.getheader("X-Cache-Status", "unknown"))] += 1
                if resp.getheader("X-Fallback-Used") == "true":
                    fallbacks += 1
        except Exception:
            errors += 1
        finally:
            conn.close()

    wall_elapsed = time.perf_counter() - wall_start
    return _summarize(f"http:{url}", latencies_ms, wall_elapsed, cache_counts, errors, fallbacks)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run recslate serving load test harness.")
    parser.add_argument(
        "--scenario",
        choices=["cache_hit", "cache_miss", "mixed", "all"],
        default="all",
    )
    parser.add_argument("--requests-per-scenario", type=int, default=200)
    parser.add_argument("--num-titles", type=int, default=1000)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--url", type=str, default=None, help="Optional live server base URL.")
    args = parser.parse_args(argv)

    if args.url:
        report = run_http_load_test(args.url, num_requests=args.requests_per_scenario, seed=args.seed)
        print(json.dumps(report, indent=2))
        return 0

    scenarios = ["cache_hit", "cache_miss", "mixed"] if args.scenario == "all" else [args.scenario]
    results = [
        run_inprocess_scenario(
            s,
            num_requests=args.requests_per_scenario,
            num_titles=args.num_titles,
            seed=args.seed,
        )
        for s in scenarios
    ]
    print(json.dumps({"results": results}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
