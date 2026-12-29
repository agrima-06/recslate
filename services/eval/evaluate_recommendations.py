"""Offline recommendation quality evaluation and score/feature drift checks.

Reports quality metrics (NDCG@K, Recall@K, CTR proxy, coverage, fallback share,
and drift) strictly separate from online service latency benchmarks.
"""

from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from collections.abc import Iterable, Mapping, Sequence
from datetime import datetime, timedelta, timezone
import json
import math
from pathlib import Path
import sys
from typing import Any

# Allow direct execution via `python3 services/eval/evaluate_recommendations.py`.
_REPO_ROOT = Path(__file__).resolve().parents[2]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

from services.features import FeatureStore, point_in_time_events
from services.ingest import format_utc_timestamp, parse_utc_timestamp
from services.recommender import HomepageRecommender, is_title_eligible


def dcg_at_k(recommended: Sequence[str], relevant: set[str] | frozenset[str], k: int) -> float:
    """Compute binary-relevance DCG@K."""
    if k <= 0 or not relevant:
        return 0.0
    score = 0.0
    for idx, item in enumerate(recommended[:k]):
        if item in relevant:
            score += 1.0 / math.log2(idx + 2)
    return score


def ndcg_at_k(recommended: Sequence[str], relevant: set[str] | frozenset[str], k: int) -> float:
    """Compute binary-relevance NDCG@K in [0.0, 1.0]."""
    if k <= 0 or not relevant:
        return 0.0
    ideal_hits = min(len(relevant), k)
    idcg = sum(1.0 / math.log2(idx + 2) for idx in range(ideal_hits))
    if idcg == 0.0:
        return 0.0
    return round(dcg_at_k(recommended, relevant, k) / idcg, 6)


def recall_at_k(recommended: Sequence[str], relevant: set[str] | frozenset[str], k: int) -> float:
    """Compute Recall@K in [0.0, 1.0]."""
    if k <= 0 or not relevant:
        return 0.0
    hits = sum(1 for item in recommended[:k] if item in relevant)
    return round(hits / len(relevant), 6)


def compute_ctr_proxy(
    impressions: Iterable[Mapping[str, Any]],
    positive_interactions: Iterable[Mapping[str, Any]],
) -> dict[str, float | int]:
    """Compute row-level and title-level CTR proxy from impressions & positive events.

    A title impression counts as a proxy click if the same ``profile_id`` had a
    positive interaction (``play``, ``completion``, or ``rating >= 4``) on that
    ``title_id``.
    """
    positives_by_profile: dict[str, set[str]] = defaultdict(set)
    for ev in positive_interactions:
        etype = str(ev.get("event_type", ""))
        rating = ev.get("rating_value")
        is_positive = etype in {"play", "completion"} or (
            etype == "rating" and rating is not None and int(rating) >= 4
        )
        if is_positive:
            positives_by_profile[str(ev["profile_id"])].add(str(ev["title_id"]))

    total_rows = 0
    clicked_rows = 0
    total_title_imps = 0
    clicked_title_imps = 0

    for imp in impressions:
        pid = str(imp["profile_id"])
        title_ids = [str(tid) for tid in imp.get("title_ids", [])]
        if not title_ids:
            continue
        pos = positives_by_profile.get(pid, set())
        hits = sum(1 for tid in title_ids if tid in pos)
        total_rows += 1
        if hits > 0:
            clicked_rows += 1
        total_title_imps += len(title_ids)
        clicked_title_imps += hits

    return {
        "total_row_impressions": total_rows,
        "clicked_row_impressions": clicked_rows,
        "row_ctr_proxy": round(clicked_rows / total_rows, 6) if total_rows else 0.0,
        "total_title_impressions": total_title_imps,
        "clicked_title_impressions": clicked_title_imps,
        "title_ctr_proxy": round(clicked_title_imps / total_title_imps, 6)
        if total_title_imps
        else 0.0,
    }


def compute_coverage_and_fallback(
    impressions: Iterable[Mapping[str, Any]],
    catalog_size: int,
    *,
    cold_start_title_ids: set[str] | frozenset[str] | None = None,
) -> dict[str, Any]:
    """Compute catalog coverage, cold-start title share, and fallback breakdown."""
    unique_titles: set[str] = set()
    total_rows = 0
    fallback_rows = 0
    cold_start_imps = 0
    total_title_imps = 0
    reasons: Counter[str] = Counter()

    for imp in impressions:
        tids = [str(t) for t in imp.get("title_ids", [])]
        if not tids:
            continue
        total_rows += 1
        unique_titles.update(tids)
        total_title_imps += len(tids)
        if cold_start_title_ids:
            cold_start_imps += sum(1 for t in tids if t in cold_start_title_ids)
        if imp.get("is_fallback"):
            fallback_rows += 1
            reasons[str(imp.get("fallback_reason") or "unspecified")] += 1

    return {
        "unique_recommended_titles": len(unique_titles),
        "catalog_size": catalog_size,
        "catalog_coverage": round(len(unique_titles) / catalog_size, 6) if catalog_size > 0 else 0.0,
        "total_rows": total_rows,
        "fallback_rows": fallback_rows,
        "fallback_share": round(fallback_rows / total_rows, 6) if total_rows > 0 else 0.0,
        "fallback_reasons": dict(sorted(reasons.items())),
        "cold_start_title_share": (
            round(cold_start_imps / total_title_imps, 6) if total_title_imps > 0 else 0.0
        ),
    }


def _histogram(values: Sequence[float], edges: Sequence[float]) -> list[float]:
    num_bins = len(edges) - 1
    counts = [0] * num_bins
    for v in values:
        placed = False
        for i in range(num_bins):
            is_last = i == num_bins - 1
            if (edges[i] <= v < edges[i + 1]) or (is_last and edges[i] <= v <= edges[i + 1]):
                counts[i] += 1
                placed = True
                break
        if not placed:
            if v < edges[0]:
                counts[0] += 1
            else:
                counts[-1] += 1
    # Laplace smoothing prevents tiny sample sizes from exploding log(c / b) on empty bins.
    total = float(len(values) + num_bins)
    return [(c + 1.0) / total for c in counts]


def compute_drift_report(
    baseline_scores: Sequence[float],
    current_scores: Sequence[float],
    *,
    label: str = "score_distribution",
    mean_shift_threshold: float = 0.05,
    psi_threshold: float = 0.10,
    bins: int = 5,
) -> dict[str, Any]:
    """Compare baseline vs current/lagged score distributions using mean shift and PSI."""
    if not baseline_scores or not current_scores:
        return {
            "label": label,
            "baseline_count": len(baseline_scores),
            "current_count": len(current_scores),
            "baseline_mean": 0.0,
            "current_mean": 0.0,
            "mean_shift": 0.0,
            "psi": 0.0,
            "is_drifted": False,
        }

    base_mean = sum(baseline_scores) / len(baseline_scores)
    cur_mean = sum(current_scores) / len(current_scores)
    mean_shift = abs(cur_mean - base_mean)

    lo = min(min(baseline_scores), min(current_scores))
    hi = max(max(baseline_scores), max(current_scores))
    if hi <= lo:
        psi = 0.0
    else:
        step = (hi - lo) / max(1, bins)
        edges = [lo + i * step for i in range(bins + 1)]
        p_base = _histogram(baseline_scores, edges)
        p_cur = _histogram(current_scores, edges)
        psi = sum((c - b) * math.log(c / b) for b, c in zip(p_base, p_cur))

    return {
        "label": label,
        "baseline_count": len(baseline_scores),
        "current_count": len(current_scores),
        "baseline_mean": round(base_mean, 6),
        "current_mean": round(cur_mean, 6),
        "mean_shift": round(mean_shift, 6),
        "psi": round(max(0.0, psi), 6),
        "mean_shift_threshold": mean_shift_threshold,
        "psi_threshold": psi_threshold,
        "is_drifted": mean_shift >= mean_shift_threshold or psi >= psi_threshold,
    }


def _to_dt(value: datetime | str) -> datetime:
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc) if value.tzinfo else value.replace(tzinfo=timezone.utc)
    return parse_utc_timestamp(value, "as_of_time")


def evaluate_offline(
    catalog: Sequence[Mapping[str, Any]],
    profiles: Sequence[Mapping[str, Any]],
    events: Sequence[Mapping[str, Any]],
    *,
    as_of_time: datetime | str,
    k: int = 10,
    horizon_seconds: int = 86_400,
    drift_lag_seconds: int = 7200,
    tombstoned_profiles: set[str] | frozenset[str] | None = None,
) -> dict[str, Any]:
    """Run offline quality evaluation comparing personalized recommender vs popular baseline."""
    cutoff = _to_dt(as_of_time)
    horizon_end = cutoff + timedelta(seconds=horizon_seconds)
    blocked = set(tombstoned_profiles) if tombstoned_profiles else set()

    # Collect ground-truth positives inside [as_of_time, as_of_time + horizon].
    relevant_by_profile: dict[str, set[str]] = defaultdict(set)
    future_positives: list[dict[str, Any]] = []
    for ev in events:
        pid = str(ev["profile_id"])
        if pid in blocked or ev.get("status") == "tombstoned":
            continue
        et = _to_dt(ev["event_time"])
        if cutoff <= et <= horizon_end:
            etype = str(ev.get("event_type", ""))
            rating = ev.get("rating_value")
            if etype in {"play", "completion"} or (
                etype == "rating" and rating is not None and int(rating) >= 4
            ):
                relevant_by_profile[pid].add(str(ev["title_id"]))
                future_positives.append(dict(ev))

    store = FeatureStore(catalog)
    recommender = HomepageRecommender(catalog, feature_store=store, items_per_row=k)
    pit_history = point_in_time_events(events, cutoff, tombstoned_profiles=blocked)
    recommender.fit_co_watch(pit_history, as_of_time=cutoff, tombstoned_profiles=blocked)

    # Popular baseline title order.
    popular_ids = [
        str(t["title_id"])
        for t in sorted(
            catalog,
            key=lambda t: (-float(t.get("popularity_score", 0.0)), str(t["title_id"])),
        )
    ]
    cold_start_titles = {str(t["title_id"]) for t in catalog if t.get("is_cold_start_title")}
    titles_by_id = {str(t["title_id"]): t for t in catalog}

    pers_ndcg: list[float] = []
    pers_recall: list[float] = []
    pop_ndcg: list[float] = []
    pop_recall: list[float] = []
    baseline_scores: list[float] = []
    lagged_scores: list[float] = []
    eval_impressions: list[dict[str, Any]] = []
    lagged_cutoff = cutoff - timedelta(seconds=drift_lag_seconds)

    for prof in profiles:
        pid = str(prof["profile_id"])
        if pid in blocked:
            continue
        relevant = relevant_by_profile.get(pid)
        if not relevant:
            continue

        resp = recommender.recommend(
            prof,
            events=pit_history,
            as_of_time=cutoff,
            tombstoned_profiles=blocked,
        )
        # Flatten unique slate preserving top_picks first, then remaining rows.
        top_row = next((r for r in resp["rows"] if r["row_id"] == "top_picks"), None)
        slate = list(top_row["title_ids"]) if top_row else []
        for row in resp["rows"]:
            if row["row_id"] == "top_picks":
                continue
            for tid in row["title_ids"]:
                if tid not in slate:
                    slate.append(tid)

        pers_ndcg.append(ndcg_at_k(slate, relevant, k))
        pers_recall.append(recall_at_k(slate, relevant, k))

        # Eligible popular baseline slate.
        is_kids = bool(prof.get("cohort") == "kids" or prof.get("is_kids", False))
        pop_slate = [
            tid
            for tid in popular_ids
            if is_title_eligible(
                titles_by_id[tid],
                region=str(prof["region"]),
                max_maturity_rating=str(prof.get("max_maturity_rating", "TV-MA")),
                is_kids_profile=is_kids,
            )
        ][:k]
        pop_ndcg.append(ndcg_at_k(pop_slate, relevant, k))
        pop_recall.append(recall_at_k(pop_slate, relevant, k))

        for row in resp["rows"]:
            eval_impressions.append(
                {
                    "request_id": resp["metadata"]["request_id"],
                    "profile_id": pid,
                    "row_id": row["row_id"],
                    "row_index": row["row_index"],
                    "title_ids": row["title_ids"],
                    "model_version": resp["metadata"]["model_version"],
                    "is_fallback": bool(row.get("is_fallback") or resp["metadata"]["fallback"]),
                    "fallback_reason": resp["metadata"].get("fallback_reason"),
                    "event_time": format_utc_timestamp(cutoff),
                }
            )

        # Drift comparison: profile genre-affinity score at cutoff vs freshness-lagged cutoff.
        p_now = store.compute_profile_batch_features(
            pid, pit_history, as_of_time=cutoff, record_freshness=False
        )
        p_lag = store.compute_profile_batch_features(
            pid, pit_history, as_of_time=lagged_cutoff, record_freshness=False
        )
        if p_now is not None:
            baseline_scores.append(p_now.completion_rate)
        if p_lag is not None:
            lagged_scores.append(p_lag.completion_rate)

    n_eval = len(pers_ndcg)
    avg = lambda vals: round(sum(vals) / len(vals), 6) if vals else 0.0

    return {
        "report_type": "offline_quality",
        "as_of_time": format_utc_timestamp(cutoff),
        "k": k,
        "evaluated_profiles": n_eval,
        "personalized": {
            "model_version": recommender.ranker.model_version,
            "feature_version": recommender.feature_version,
            f"ndcg@{k}": avg(pers_ndcg),
            f"recall@{k}": avg(pers_recall),
        },
        "popular_baseline": {
            f"ndcg@{k}": avg(pop_ndcg),
            f"recall@{k}": avg(pop_recall),
        },
        "ctr_proxy": compute_ctr_proxy(eval_impressions, future_positives),
        "coverage_and_fallback": compute_coverage_and_fallback(
            eval_impressions,
            len(catalog),
            cold_start_title_ids=cold_start_titles,
        ),
        "drift": compute_drift_report(
            baseline_scores,
            lagged_scores,
            label=f"completion_rate_lag_{drift_lag_seconds}s",
        ),
    }


def _generate_synthetic_eval_data(
    num_titles: int,
    num_profiles: int,
    seed: int,
    as_of: datetime,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    import random

    from scripts.seed_catalog import generate_catalog, generate_profiles
    from services.recommender import MATURITY_ORDER

    rng = random.Random(seed)
    catalog = generate_catalog(num_titles, seed=seed, reference_time=as_of)
    profiles = generate_profiles(num_profiles, seed=seed)
    events: list[dict[str, Any]] = []
    ev_idx = 0

    for prof in profiles:
        max_rank = MATURITY_ORDER.get(prof["max_maturity_rating"], 5)
        eligible = [
            t
            for t in catalog
            if prof["region"] in t["regions"] and MATURITY_ORDER.get(t["maturity_rating"], 5) <= max_rank
        ]
        if not eligible:
            continue
        pref_set = set(prof.get("preferred_genres", []))
        preferred = [t for t in eligible if pref_set.intersection(t["genres"])]
        pool = preferred if len(preferred) >= 4 else eligible

        # Past history (strictly before as_of).
        history_count = 0 if prof["cohort"] == "cold_start" else rng.randint(4, 10)
        for j in range(history_count):
            t = rng.choice(pool)
            et = as_of - timedelta(minutes=20 + j * 30)
            events.append(
                {
                    "event_id": f"eval-past-{ev_idx}",
                    "event_type": rng.choice(["play", "completion", "rating"]),
                    "event_time": format_utc_timestamp(et),
                    "ingest_time": format_utc_timestamp(et + timedelta(seconds=1)),
                    "profile_id": prof["profile_id"],
                    "title_id": t["title_id"],
                    "region": prof["region"],
                    "maturity_rating": prof["max_maturity_rating"],
                    "rating_value": 5,
                }
            )
            ev_idx += 1

        # Future ground-truth positives inside horizon.
        for j in range(rng.randint(1, 3)):
            t = rng.choice(pool)
            et = as_of + timedelta(minutes=15 + j * 45)
            events.append(
                {
                    "event_id": f"eval-fut-{ev_idx}",
                    "event_type": "completion",
                    "event_time": format_utc_timestamp(et),
                    "ingest_time": format_utc_timestamp(et + timedelta(seconds=1)),
                    "profile_id": prof["profile_id"],
                    "title_id": t["title_id"],
                    "region": prof["region"],
                    "maturity_rating": prof["max_maturity_rating"],
                }
            )
            ev_idx += 1

    return catalog, profiles, events


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run offline recommendation quality evaluation.")
    parser.add_argument("--num-titles", type=int, default=300)
    parser.add_argument("--num-profiles", type=int, default=60)
    parser.add_argument("--k", type=int, default=10)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args(argv)

    as_of = datetime(2026, 12, 30, 12, 0, 0, tzinfo=timezone.utc)
    catalog, profiles, events = _generate_synthetic_eval_data(
        args.num_titles, args.num_profiles, args.seed, as_of
    )
    report = evaluate_offline(catalog, profiles, events, as_of_time=as_of, k=args.k)
    print(json.dumps(report, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
