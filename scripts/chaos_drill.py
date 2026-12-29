"""Repeatable chaos drills verifying T4, T2, event resilience, and GDPR/CCPA deletion safety."""

from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import sys
from typing import Any

_REPO_ROOT = Path(__file__).resolve().parents[1]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

from scripts.seed_catalog import generate_catalog
from services.ingest import (
    InMemoryFakeCache,
    ProfileDeletionService,
    ViewingEventIngestor,
    create_storage,
    deletion_fence_key,
    format_utc_timestamp,
)
from services.recommender import MATURITY_ORDER, HomepageRecommender
from services.serving import (
    STATE_CLOSED,
    STATE_HALF_OPEN,
    STATE_OPEN,
    CircuitBreaker,
    HomepageService,
    build_homepage_cache_key,
)


class _OutageCache(InMemoryFakeCache):
    def get(self, key: str) -> str | None:
        raise ConnectionError("chaos-injected Redis outage")

    def exists(self, key: str) -> bool:
        raise ConnectionError("chaos-injected Redis outage")


def _assert_kids_safe(rows: list[dict[str, Any]], titles_by_id: dict[str, dict[str, Any]]) -> bool:
    for row in rows:
        for tid in row["title_ids"]:
            title = titles_by_id[tid]
            if MATURITY_ORDER.get(title["maturity_rating"], 5) > MATURITY_ORDER["PG"]:
                return False
    return True


def drill_redis_outage_t4() -> dict[str, Any]:
    now = datetime(2026, 12, 30, 12, 0, 0, tzinfo=timezone.utc)
    catalog = generate_catalog(300, seed=101, reference_time=now)
    titles_by_id = {t["title_id"]: t for t in catalog}
    kids_profile = {
        "profile_id": "prof-chaos-kid",
        "cohort": "kids",
        "region": "US",
        "max_maturity_rating": "PG",
    }
    svc = HomepageService(
        catalog,
        [kids_profile],
        online_cache=_OutageCache(),
        recommender=HomepageRecommender(catalog, items_per_row=6),
        clock=lambda: now,
    )
    try:
        res = svc.get_homepage("prof-chaos-kid")
        meta = res.payload["metadata"]
        kids_safe = _assert_kids_safe(res.payload["rows"], titles_by_id)
        passed = (
            meta["degradation_tier"] == "T4"
            and meta["cache_status"] == "unavailable"
            and meta["fallback"] is True
            and meta["fallback_reason"] == "redis_outage"
            and res.headers["X-Cache-Status"] == "bypass"
            and len(res.payload["rows"]) > 0
            and kids_safe
        )
        return {
            "drill": "redis_outage_t4",
            "passed": passed,
            "degradation_tier": meta["degradation_tier"],
            "cache_status": meta["cache_status"],
            "fallback_reason": meta["fallback_reason"],
            "kids_safe": kids_safe,
            "latency_ms": meta["latency_ms"],
        }
    finally:
        svc.storage.close()


def drill_ranker_timeout_t2() -> dict[str, Any]:
    now = datetime(2026, 12, 30, 12, 0, 0, tzinfo=timezone.utc)
    mono = [10.0]
    catalog = generate_catalog(300, seed=102, reference_time=now)
    titles_by_id = {t["title_id"]: t for t in catalog}
    kids_profile = {
        "profile_id": "prof-chaos-t2",
        "cohort": "kids",
        "region": "US",
        "max_maturity_rating": "PG",
    }
    cb = CircuitBreaker(failure_threshold=2, recovery_timeout_seconds=30.0, clock=lambda: mono[0])
    svc = HomepageService(
        catalog,
        [kids_profile],
        circuit_breaker=cb,
        recommender=HomepageRecommender(catalog, items_per_row=6),
        clock=lambda: now,
    )
    try:
        r1 = svc.get_homepage("prof-chaos-t2", simulate_ranker_error="timeout")
        r2 = svc.get_homepage("prof-chaos-t2", simulate_ranker_error="timeout")
        opened = cb.state == STATE_OPEN

        r3 = svc.get_homepage("prof-chaos-t2")
        short_circuited = (
            r3.payload["metadata"]["degradation_tier"] == "T2"
            and r3.payload["metadata"]["fallback_reason"] == "ranker_circuit_open"
        )
        kids_safe = _assert_kids_safe(r3.payload["rows"], titles_by_id)

        mono[0] += 31.0
        half_open = cb.state == STATE_HALF_OPEN
        r4 = svc.get_homepage("prof-chaos-t2")
        recovered = cb.state == STATE_CLOSED and r4.payload["metadata"]["degradation_tier"] == "T0"

        passed = (
            r1.payload["metadata"]["fallback_reason"] == "ranker_timeout"
            and r2.payload["metadata"]["fallback_reason"] == "ranker_timeout"
            and opened
            and short_circuited
            and kids_safe
            and half_open
            and recovered
        )
        return {
            "drill": "ranker_timeout_t2",
            "passed": passed,
            "circuit_opened": opened,
            "short_circuited_to_t2": short_circuited,
            "half_open_probe": half_open,
            "recovered_to_closed": recovered,
            "kids_safe": kids_safe,
        }
    finally:
        svc.storage.close()


def drill_duplicate_and_late_events() -> dict[str, Any]:
    base = datetime(2026, 12, 30, 12, 0, 0, tzinfo=timezone.utc)
    storage = create_storage("sqlite:///:memory:")
    try:
        ingestor = ViewingEventIngestor(storage, watermark_grace_seconds=300, late_policy="quarantine")

        def _ev(eid: str, ts: datetime) -> dict[str, Any]:
            return {
                "event_id": eid,
                "event_type": "play",
                "event_time": format_utc_timestamp(ts),
                "ingest_time": format_utc_timestamp(ts + timedelta(seconds=2)),
                "profile_id": "prof-chaos-ev",
                "title_id": "title-00001",
                "region": "US",
                "maturity_rating": "PG-13",
            }

        e_head = _ev("c-head", base + timedelta(minutes=30))
        r_head = ingestor.ingest_event(e_head)
        r_dup = ingestor.ingest_event(dict(e_head))
        r_grace = ingestor.ingest_event(_ev("c-grace", base + timedelta(minutes=27)))
        r_late = ingestor.ingest_event(_ev("c-late", base))

        m = ingestor.metrics.as_dict()
        passed = (
            r_head.status == "accepted"
            and r_dup.status == "duplicate"
            and r_grace.status == "accepted"
            and r_grace.is_late is True
            and r_late.status == "quarantined"
            and len(storage.get_viewing_events()) == 2
            and m["duplicates"] == 1
            and m["late_within_grace"] == 1
            and m["late_dropped"] == 1
        )
        return {
            "drill": "duplicate_and_late_events",
            "passed": passed,
            "metrics": m,
            "db_rows": len(storage.get_viewing_events()),
            "quarantined_rows": len(storage.get_quarantined_events()),
        }
    finally:
        storage.close()


def drill_deletion_cascade_and_fence() -> dict[str, Any]:
    now = datetime(2026, 12, 30, 12, 0, 0, tzinfo=timezone.utc)
    storage = create_storage("sqlite:///:memory:")
    try:
        online_cache = InMemoryFakeCache()
        fence_cache = InMemoryFakeCache()
        catalog = generate_catalog(120, seed=103, reference_time=now)
        profile = {
            "profile_id": "prof-chaos-del",
            "cohort": "regular",
            "region": "US",
            "max_maturity_rating": "PG-13",
        }
        svc = HomepageService(
            catalog,
            [profile],
            storage=storage,
            online_cache=online_cache,
            fence_cache=fence_cache,
            clock=lambda: now,
        )
        # Seed event and warm personalized cache.
        svc.ingest_event(
            {
                "event_id": "c-del-1",
                "event_type": "play",
                "event_time": format_utc_timestamp(now - timedelta(minutes=5)),
                "ingest_time": format_utc_timestamp(now - timedelta(minutes=4)),
                "profile_id": "prof-chaos-del",
                "title_id": catalog[0]["title_id"],
                "region": "US",
                "maturity_rating": "PG-13",
            }
        )
        svc.get_homepage("prof-chaos-del")
        hp_key = build_homepage_cache_key(
            model_version="logreg-v1",
            feature_version="v1",
            region="US",
            maturity_rating="PG-13",
            profile_id="prof-chaos-del",
        )
        warmed = online_cache.exists(hp_key)

        _, audit = svc.delete_profile("prof-chaos-del", {"jurisdiction": "GDPR"})
        cache_purged = not online_cache.exists(hp_key)

        # Simulate fence cache eviction; authoritative DB tombstone must still fence.
        fence_cache.delete(deletion_fence_key("prof-chaos-del"))
        _, post_ev = svc.ingest_event(
            {
                "event_id": "c-del-late",
                "event_type": "play",
                "event_time": format_utc_timestamp(now),
                "ingest_time": format_utc_timestamp(now + timedelta(seconds=1)),
                "profile_id": "prof-chaos-del",
                "title_id": catalog[0]["title_id"],
                "region": "US",
                "maturity_rating": "PG-13",
            }
        )
        after_hp = svc.get_homepage("prof-chaos-del")

        passed = (
            warmed
            and cache_purged
            and audit["online_status"] == "purged"
            and audit["offline_status"] == "purged_tombstoned"
            and audit["details"]["steps_executed"] == ["fence_written", "online_purged", "offline_tombstoned"]
            and post_ev["status"] == "fenced"
            and after_hp.payload["metadata"]["cache_status"] == "bypass"
            and after_hp.payload["metadata"]["fallback_reason"] == "deleted_profile"
            and storage.get_online_history("prof-chaos-del") == []
        )
        return {
            "drill": "deletion_cascade_and_fence",
            "passed": passed,
            "cache_purged": cache_purged,
            "post_delete_event_status": post_ev["status"],
            "post_delete_cache_status": after_hp.payload["metadata"]["cache_status"],
            "steps_executed": audit["details"]["steps_executed"],
        }
    finally:
        storage.close()


def run_all_drills() -> dict[str, Any]:
    results = [
        drill_redis_outage_t4(),
        drill_ranker_timeout_t2(),
        drill_duplicate_and_late_events(),
        drill_deletion_cascade_and_fence(),
    ]
    return {
        "all_passed": all(r["passed"] for r in results),
        "drills": results,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run repeatable recslate chaos drills.")
    parser.parse_args(argv)
    report = run_all_drills()
    print(json.dumps(report, indent=2))
    return 0 if report["all_passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
