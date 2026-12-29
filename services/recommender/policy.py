"""Hard eligibility policy filters for regional availability and parental/maturity safety."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

MATURITY_ORDER: dict[str, int] = {
    "KIDS": 0,
    "G": 1,
    "PG": 2,
    "PG-13": 3,
    "R": 4,
    "TV-MA": 5,
}

KIDS_MAX_MATURITY_RANK = MATURITY_ORDER["PG"]


def is_region_eligible(title: Mapping[str, Any], region: str) -> bool:
    """Return True iff the title is licensed in ``region``."""
    if not region:
        return False
    regions = title.get("regions")
    if not regions:
        return False
    return region in regions


def is_maturity_eligible(
    title: Mapping[str, Any],
    max_maturity_rating: str,
    *,
    is_kids_profile: bool = False,
) -> bool:
    """Return True iff the title satisfies the profile's parental/maturity ceiling.

    Unknown ratings fail closed (treated as highest restriction ``TV-MA``).
    Kids profiles are additionally capped at ``PG`` regardless of raw tier string.
    """
    title_rank = MATURITY_ORDER.get(str(title.get("maturity_rating", "")), 5)
    profile_rank = MATURITY_ORDER.get(str(max_maturity_rating), 0)
    if is_kids_profile:
        profile_rank = min(profile_rank, KIDS_MAX_MATURITY_RANK)
    return title_rank <= profile_rank


def is_title_eligible(
    title: Mapping[str, Any],
    *,
    region: str,
    max_maturity_rating: str,
    is_kids_profile: bool = False,
) -> bool:
    """Enforce both hard regional and parental/maturity policies."""
    return is_region_eligible(title, region) and is_maturity_eligible(
        title, max_maturity_rating, is_kids_profile=is_kids_profile
    )
