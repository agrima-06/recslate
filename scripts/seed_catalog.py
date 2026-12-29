"""Deterministic synthetic catalog (~1,000 titles) and profile (~20,000 profiles) generator."""

from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import random
from typing import Any

GENRES = [
    "Drama",
    "Comedy",
    "Sci-Fi",
    "Thriller",
    "Documentary",
    "Animation",
    "Kids",
    "Horror",
    "Action",
    "Romance",
    "Crime",
    "Fantasy",
]

REGIONS = ["US", "GB", "IN", "CA", "DE", "JP", "BR", "AU"]
REGION_WEIGHTS = [0.34, 0.14, 0.16, 0.08, 0.08, 0.07, 0.08, 0.05]

MATURITY_TIERS = ["KIDS", "G", "PG", "PG-13", "R", "TV-MA"]
KIDS_MATURITY_TIERS = ["KIDS", "G", "PG"]

TITLE_ADJECTIVES = [
    "Midnight",
    "Silent",
    "Broken",
    "Electric",
    "Lost",
    "Golden",
    "Crimson",
    "Hidden",
    "Neon",
    "Frozen",
    "Last",
    "Wild",
    "Rising",
    "Glass",
    "Forgotten",
]

TITLE_NOUNS = [
    "Signal",
    "Harbor",
    "Orbit",
    "Echo",
    "Chronicles",
    "Valley",
    "Circuit",
    "Shadow",
    "Horizon",
    "Archive",
    "Compass",
    "Bridge",
    "Garden",
    "Frontier",
    "Pulse",
]


def _pick_regions(rng: random.Random) -> list[str]:
    if rng.random() < 0.35:
        return list(REGIONS)
    count = rng.randint(2, len(REGIONS) - 1)
    return sorted(rng.sample(REGIONS, k=count))


def generate_catalog(
    num_titles: int = 1000,
    *,
    seed: int = 42,
    reference_time: datetime | None = None,
) -> list[dict[str, Any]]:
    """Generate a deterministic catalog with varied genres, regions, maturity, and cold-start releases."""
    rng = random.Random(seed)
    ref = reference_time or datetime(2026, 12, 30, 0, 0, 0, tzinfo=timezone.utc)
    titles: list[dict[str, Any]] = []

    for idx in range(1, num_titles + 1):
        primary_genre = GENRES[(idx - 1) % len(GENRES)]
        secondary_genre = rng.choice([g for g in GENRES if g != primary_genre])
        is_kids_genre = primary_genre in {"Kids", "Animation"} and rng.random() < 0.75
        if is_kids_genre:
            maturity = rng.choice(KIDS_MATURITY_TIERS)
        else:
            maturity = rng.choices(
                MATURITY_TIERS,
                weights=[0.08, 0.10, 0.16, 0.28, 0.20, 0.18],
                k=1,
            )[0]

        # ~12% recent releases (<= 30 days old) for cold-start title coverage.
        is_recent_release = rng.random() < 0.12
        age_days = rng.randint(0, 30) if is_recent_release else rng.randint(31, 365 * 8)
        release_date = (ref - timedelta(days=age_days)).date().isoformat()
        duration_ms = rng.randint(22, 145) * 60 * 1000
        # Zipf-like popularity skew across catalog.
        popularity = round(max(0.01, min(1.0, rng.paretovariate(2.2) * 0.18)), 4)

        titles.append(
            {
                "title_id": f"title-{idx:05d}",
                "name": f"{rng.choice(TITLE_ADJECTIVES)} {rng.choice(TITLE_NOUNS)} {idx}",
                "genres": [primary_genre, secondary_genre],
                "maturity_rating": maturity,
                "regions": _pick_regions(rng),
                "release_date": release_date,
                "is_cold_start_title": is_recent_release,
                "duration_ms": duration_ms,
                "popularity_score": popularity,
            }
        )
    return titles


def generate_profiles(
    num_profiles: int = 20_000,
    *,
    seed: int = 42,
) -> list[dict[str, Any]]:
    """Generate deterministic user profiles spanning power, regular, kids, and cold-start cohorts."""
    rng = random.Random(seed + 10_000)
    profiles: list[dict[str, Any]] = []
    cohorts = ["power_user", "regular", "kids", "cold_start"]
    cohort_weights = [0.15, 0.55, 0.15, 0.15]

    for idx in range(1, num_profiles + 1):
        cohort = rng.choices(cohorts, weights=cohort_weights, k=1)[0]
        region = rng.choices(REGIONS, weights=REGION_WEIGHTS, k=1)[0]
        if cohort == "kids":
            max_maturity = rng.choice(["KIDS", "G", "PG"])
            preferred_genres = rng.sample(["Kids", "Animation", "Comedy", "Fantasy"], k=2)
        else:
            max_maturity = rng.choices(
                ["PG", "PG-13", "R", "TV-MA"],
                weights=[0.10, 0.30, 0.25, 0.35],
                k=1,
            )[0]
            preferred_genres = rng.sample(GENRES, k=rng.randint(2, 4))

        profiles.append(
            {
                "profile_id": f"prof-{idx:06d}",
                "cohort": cohort,
                "region": region,
                "max_maturity_rating": max_maturity,
                "preferred_genres": preferred_genres,
                "is_cold_start": cohort == "cold_start",
            }
        )
    return profiles


def _write_jsonl(path: Path, rows: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as fh:
        for row in rows:
            fh.write(json.dumps(row, separators=(",", ":")) + "\n")


def summarize_seed(titles: list[dict[str, Any]], profiles: list[dict[str, Any]]) -> dict[str, Any]:
    cohort_counts: dict[str, int] = {}
    region_counts: dict[str, int] = {}
    for prof in profiles:
        cohort_counts[prof["cohort"]] = cohort_counts.get(prof["cohort"], 0) + 1
        region_counts[prof["region"]] = region_counts.get(prof["region"], 0) + 1

    maturity_counts: dict[str, int] = {}
    recent_count = 0
    for title in titles:
        maturity_counts[title["maturity_rating"]] = (
            maturity_counts.get(title["maturity_rating"], 0) + 1
        )
        if title["is_cold_start_title"]:
            recent_count += 1

    return {
        "num_titles": len(titles),
        "recent_cold_start_titles": recent_count,
        "title_maturity_counts": dict(sorted(maturity_counts.items())),
        "num_profiles": len(profiles),
        "profile_cohort_counts": dict(sorted(cohort_counts.items())),
        "profile_region_counts": dict(sorted(region_counts.items())),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Seed synthetic recslate catalog and profiles.")
    parser.add_argument("--num-titles", type=int, default=1000)
    parser.add_argument("--num-profiles", type=int, default=20_000)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--output-dir", type=Path, default=Path("data/seed"))
    args = parser.parse_args(argv)

    titles = generate_catalog(args.num_titles, seed=args.seed)
    profiles = generate_profiles(args.num_profiles, seed=args.seed)
    summary = summarize_seed(titles, profiles)

    _write_jsonl(args.output_dir / "catalog.jsonl", titles)
    _write_jsonl(args.output_dir / "profiles.jsonl", profiles)
    (args.output_dir / "seed_summary.json").write_text(
        json.dumps(summary, indent=2) + "\n", encoding="utf-8"
    )
    print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
