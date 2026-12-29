"""Synthetic viewing-event simulator exercising validation, dedupe, watermarks, and deletions."""

from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import random
import sys
from typing import Any

# Allow direct execution via `python3 scripts/simulate_events.py` from repo root.
_REPO_ROOT = Path(__file__).resolve().parents[1]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

from scripts.seed_catalog import generate_catalog, generate_profiles, summarize_seed
from services.ingest import (
    InMemoryFakeCache,
    ProfileDeletionService,
    ViewingEventIngestor,
    create_storage,
    format_utc_timestamp,
)

DEVICES = ["tv", "mobile", "web", "tablet"]
MATURITY_ORDER = {"KIDS": 0, "G": 1, "PG": 2, "PG-13": 3, "R": 4, "TV-MA": 5}


def _eligible_titles_for_profile(
    profile: dict[str, Any],
    titles: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    max_rank = MATURITY_ORDER.get(profile["max_maturity_rating"], 5)
    region = profile["region"]
    eligible = [
        t
        for t in titles
        if region in t["regions"] and MATURITY_ORDER.get(t["maturity_rating"], 5) <= max_rank
    ]
    return eligible if eligible else titles[:20]


def _build_event(
    rng: random.Random,
    *,
    event_id: str,
    profile: dict[str, Any],
    title: dict[str, Any],
    event_time: datetime,
    ingest_time: datetime,
    seq: int,
) -> dict[str, Any]:
    event_type = rng.choices(
        ["play", "pause", "completion", "rating"],
        weights=[0.42, 0.25, 0.20, 0.13],
        k=1,
    )[0]
    duration_ms = int(title["duration_ms"])
    if event_type == "completion":
        position_ms = duration_ms
        completion_ratio = 1.0
        rating_value = None
    elif event_type == "pause":
        completion_ratio = round(rng.uniform(0.08, 0.85), 3)
        position_ms = int(duration_ms * completion_ratio)
        rating_value = None
    elif event_type == "rating":
        position_ms = duration_ms
        completion_ratio = 1.0
        rating_value = rng.choices([1, 2, 3, 4, 5], weights=[0.06, 0.10, 0.20, 0.34, 0.30], k=1)[0]
    else:
        completion_ratio = round(rng.uniform(0.0, 0.15), 3)
        position_ms = int(duration_ms * completion_ratio)
        rating_value = None

    event: dict[str, Any] = {
        "event_id": event_id,
        "event_type": event_type,
        "event_time": format_utc_timestamp(event_time),
        "ingest_time": format_utc_timestamp(ingest_time),
        "profile_id": profile["profile_id"],
        "title_id": title["title_id"],
        "region": profile["region"],
        "maturity_rating": profile["max_maturity_rating"],
        "session_id": f"sess-{profile['profile_id']}-{seq // 3}",
        "device_type": rng.choice(DEVICES),
        "position_ms": position_ms,
        "duration_ms": duration_ms,
        "completion_ratio": completion_ratio,
        "client_seq": seq,
        "source_request_id": f"req-{event_id}",
    }
    if rating_value is not None:
        event["rating_value"] = rating_value
    return event


def run_simulation(
    *,
    num_titles: int = 1000,
    num_profiles: int = 20_000,
    num_events: int = 500,
    num_duplicates: int = 40,
    num_late_in_grace: int = 25,
    num_late_outside_watermark: int = 25,
    num_deletions: int = 10,
    seed: int = 42,
    dsn: str = "sqlite:///:memory:",
    grace_seconds: int = 3600,
) -> dict[str, Any]:
    """Run an end-to-end synthetic simulation against ``ViewingEventIngestor``."""
    rng = random.Random(seed)
    titles = generate_catalog(num_titles, seed=seed)
    profiles = generate_profiles(num_profiles, seed=seed)
    seed_summary = summarize_seed(titles, profiles)

    # Sample active subset for event generation so individual profiles get rich
    # histories, duplicates, watermarks, and deletion tests.
    active_pool = rng.sample(profiles, k=min(len(profiles), max(50, num_events // 8)))
    eligible_cache = {
        p["profile_id"]: _eligible_titles_for_profile(p, titles) for p in active_pool
    }

    storage = create_storage(dsn)
    online_cache = InMemoryFakeCache()
    fence_cache = InMemoryFakeCache()
    ingestor = ViewingEventIngestor(
        storage,
        fence_cache=fence_cache,
        watermark_grace_seconds=grace_seconds,
        watermark_scope="profile",
        late_policy="quarantine",
    )
    deleter = ProfileDeletionService(
        storage,
        online_cache=online_cache,
        fence_cache=fence_cache,
    )

    base_time = datetime(2026, 12, 30, 12, 0, 0, tzinfo=timezone.utc)
    emitted_events: list[dict[str, Any]] = []
    profile_latest_time: dict[str, datetime] = {}

    # 1. Normal stream (slightly ordered forward per profile).
    for idx in range(num_events):
        profile = rng.choices(
            active_pool,
            weights=[3.0 if p["cohort"] == "power_user" else (0.3 if p["cohort"] == "cold_start" else 1.0) for p in active_pool],
            k=1,
        )[0]
        title = rng.choice(eligible_cache[profile["profile_id"]])
        event_time = base_time + timedelta(seconds=idx * 5)
        ingest_time = event_time + timedelta(seconds=rng.randint(1, 5))
        event = _build_event(
            rng,
            event_id=f"evt-sim-{idx:06d}",
            profile=profile,
            title=title,
            event_time=event_time,
            ingest_time=ingest_time,
            seq=idx,
        )
        emitted_events.append(event)
        profile_latest_time[profile["profile_id"]] = event_time
        online_cache.set(
            f"hp:v1:m1:p1:{profile['region']}:{profile['max_maturity_rating']}:{profile['profile_id']}",
            '{"rows":[]}',
        )
        online_cache.set(f"ft:v1:f1:{profile['profile_id']}", '{"vec":[]}')
        ingestor.ingest_event(event)

    # 2. Inject exact duplicate event replays.
    for dup_payload in rng.sample(emitted_events, k=min(num_duplicates, len(emitted_events))):
        ingestor.ingest_event(dict(dup_payload))

    # 3. Inject late/out-of-order events within and outside watermark grace window.
    watermarked_profiles = [
        p for p in active_pool if p["profile_id"] in profile_latest_time
    ]
    for i in range(num_late_in_grace):
        profile = rng.choice(watermarked_profiles)
        title = rng.choice(eligible_cache[profile["profile_id"]])
        latest = profile_latest_time[profile["profile_id"]]
        offset = max(1, grace_seconds // 3)
        event_time = latest - timedelta(seconds=offset + i)
        late_event = _build_event(
            rng,
            event_id=f"evt-late-grace-{i:04d}",
            profile=profile,
            title=title,
            event_time=event_time,
            ingest_time=latest + timedelta(seconds=10),
            seq=10_000 + i,
        )
        ingestor.ingest_event(late_event)

    for i in range(num_late_outside_watermark):
        profile = rng.choice(watermarked_profiles)
        title = rng.choice(eligible_cache[profile["profile_id"]])
        latest = profile_latest_time[profile["profile_id"]]
        event_time = latest - timedelta(seconds=grace_seconds + 600 + i * 10)
        too_late = _build_event(
            rng,
            event_id=f"evt-late-drop-{i:04d}",
            profile=profile,
            title=title,
            event_time=event_time,
            ingest_time=latest + timedelta(seconds=15),
            seq=20_000 + i,
        )
        ingestor.ingest_event(too_late)

    # 4. Execute deletion cascades and verify post-deletion late events are fenced.
    deletion_targets = rng.sample(
        watermarked_profiles, k=min(num_deletions, len(watermarked_profiles))
    )
    audit_records = []
    for i, target in enumerate(deletion_targets):
        audit = deleter.delete_profile(
            target["profile_id"],
            jurisdiction="GDPR" if i % 2 == 0 else "CCPA",
        )
        audit_records.append(audit.to_dict())

        # Post-deletion late event MUST be fenced.
        title = rng.choice(eligible_cache[target["profile_id"]])
        post_event = _build_event(
            rng,
            event_id=f"evt-post-del-{i:04d}",
            profile=target,
            title=title,
            event_time=profile_latest_time[target["profile_id"]] + timedelta(seconds=30),
            ingest_time=profile_latest_time[target["profile_id"]] + timedelta(seconds=35),
            seq=30_000 + i,
        )
        ingestor.ingest_event(post_event)

    report = {
        "seed_summary": seed_summary,
        "ingest_metrics": ingestor.metrics.as_dict(),
        "deletions_executed": len(audit_records),
        "quarantined_rows": len(storage.get_quarantined_events()),
        "accepted_rows_in_db": len(storage.get_viewing_events()),
        "online_history_rows": len(storage.get_online_history()),
        "audit_logs_emitted": len(storage.get_audit_logs()),
    }
    storage.close()
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run recslate synthetic event simulation.")
    parser.add_argument("--num-titles", type=int, default=1000)
    parser.add_argument("--num-profiles", type=int, default=20_000)
    parser.add_argument("--num-events", type=int, default=500)
    parser.add_argument("--num-duplicates", type=int, default=40)
    parser.add_argument("--num-late-in-grace", type=int, default=25)
    parser.add_argument("--num-late-outside", type=int, default=25)
    parser.add_argument("--num-deletions", type=int, default=10)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--dsn", type=str, default="sqlite:///:memory:")
    parser.add_argument("--grace-seconds", type=int, default=3600)
    args = parser.parse_args(argv)

    report = run_simulation(
        num_titles=args.num_titles,
        num_profiles=args.num_profiles,
        num_events=args.num_events,
        num_duplicates=args.num_duplicates,
        num_late_in_grace=args.num_late_in_grace,
        num_late_outside_watermark=args.num_late_outside,
        num_deletions=args.num_deletions,
        seed=args.seed,
        dsn=args.dsn,
        grace_seconds=args.grace_seconds,
    )
    print(json.dumps(report, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
