"""End-to-end homepage recommendation pipeline with hard policy filters and 5-row assembly."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from datetime import datetime, timezone
import time
from typing import Any
import uuid

from services.features.store import (
    FEATURE_VERSION,
    FeatureStore,
    OnlineSessionFeatures,
    ProfileBatchFeatures,
    TitleBatchFeatures,
)
from services.ingest.validation import ViewingEvent, format_utc_timestamp
from services.recommender.candidates import Candidate, CandidateGenerator, CoWatchIndex
from services.recommender.policy import is_title_eligible
from services.recommender.ranker import (
    LinearRanker,
    RankerError,
    RankerTimeoutError,
    ScoredCandidate,
    heuristic_fallback_rank,
)


class HomepageRecommender:
    """Assembles the 5 personalized homepage rows with policy filters and duplicate suppression."""

    def __init__(
        self,
        catalog_titles: Iterable[Mapping[str, Any]],
        *,
        feature_store: FeatureStore | None = None,
        candidate_generator: CandidateGenerator | None = None,
        ranker: LinearRanker | None = None,
        items_per_row: int = 12,
        feature_version: str = FEATURE_VERSION,
    ) -> None:
        self.titles_by_id: dict[str, dict[str, Any]] = {
            str(t["title_id"]): dict(t) for t in catalog_titles
        }
        self.feature_store = feature_store or FeatureStore(
            self.titles_by_id.values(), feature_version=feature_version
        )
        self.candidate_generator = candidate_generator or CandidateGenerator(
            self.titles_by_id
        )
        self.ranker = ranker or LinearRanker()
        self.items_per_row = max(1, items_per_row)
        self.feature_version = feature_version

    def fit_co_watch(
        self,
        events: Iterable[Mapping[str, Any] | ViewingEvent],
        *,
        as_of_time: datetime | str | None = None,
        tombstoned_profiles: set[str] | frozenset[str] | None = None,
    ) -> CoWatchIndex:
        """Fit the item-item co-watch index from non-tombstoned viewing history."""
        return self.candidate_generator.co_watch_index.fit(
            events,
            as_of_time=as_of_time,
            tombstoned_profiles=tombstoned_profiles,
            storage=self.feature_store.storage,
        )

    def _is_eligible(
        self,
        title_id: str,
        *,
        region: str,
        max_maturity_rating: str,
        is_kids_profile: bool,
    ) -> bool:
        title = self.titles_by_id.get(title_id)
        if title is None:
            return False
        return is_title_eligible(
            title,
            region=region,
            max_maturity_rating=max_maturity_rating,
            is_kids_profile=is_kids_profile,
        )

    def recommend(
        self,
        profile: Mapping[str, Any],
        *,
        events: Iterable[Mapping[str, Any] | ViewingEvent] = (),
        as_of_time: datetime | str | None = None,
        title_features: Mapping[str, TitleBatchFeatures] | None = None,
        tombstoned_profiles: set[str] | frozenset[str] | None = None,
        cache_status: str = "miss",
        ranker_timeout_ms: float = 55.0,
        simulate_ranker_error: str | None = None,
        scorer_hook: Callable[[Candidate, float], float] | None = None,
        request_id: str | None = None,
    ) -> dict[str, Any]:
        """Generate a 5-row homepage response conforming to ``homepage_response.json``."""
        start = time.perf_counter()
        now_dt = datetime.now(timezone.utc)
        cutoff = as_of_time or now_dt
        req_id = request_id or f"req-{uuid.uuid4()}"

        profile_id = str(profile["profile_id"])
        region = str(profile["region"])
        max_maturity = str(profile.get("max_maturity_rating", "TV-MA"))
        is_kids = bool(profile.get("cohort") == "kids" or profile.get("is_kids", False))
        preferred_genres_hint = profile.get("preferred_genres")

        event_list = list(events)
        t_feats = (
            title_features
            if title_features is not None
            else self.feature_store.compute_title_batch_features(
                event_list,
                as_of_time=cutoff,
                tombstoned_profiles=tombstoned_profiles,
            )
        )

        # Check tombstone / deletion fence first.
        is_deleted = bool(tombstoned_profiles and profile_id in tombstoned_profiles)
        if not is_deleted and self.feature_store.storage is not None:
            is_deleted = self.feature_store.storage.get_tombstone(profile_id) is not None

        profile_features: ProfileBatchFeatures | None = None
        session_features: OnlineSessionFeatures | None = None
        fallback = False
        fallback_reason: str | None = None
        degradation_tier = "T0"

        if is_deleted:
            fallback = True
            fallback_reason = "deleted_profile"
            degradation_tier = "T5"
        else:
            profile_features = self.feature_store.compute_profile_batch_features(
                profile_id,
                event_list,
                as_of_time=cutoff,
                tombstoned_profiles=tombstoned_profiles,
            )
            session_features = self.feature_store.compute_online_session_features(
                profile_id,
                event_list,
                as_of_time=cutoff,
                tombstoned_profiles=tombstoned_profiles,
            )
            if profile_features is None or profile_features.is_cold_start:
                fallback = True
                fallback_reason = "cold_start"

        # Stage-1 multi-source candidate retrieval (hard policy filters enforced).
        bundle = self.candidate_generator.generate(
            region=region,
            max_maturity_rating=max_maturity,
            is_kids_profile=is_kids,
            profile_features=profile_features,
            session_features=session_features,
            title_features=t_feats,
            preferred_genres_hint=None if is_deleted else preferred_genres_hint,
        )

        # Stage-2 ranking with circuit-breaker timeout/error hook.
        if is_deleted:
            scored = heuristic_fallback_rank(bundle.candidates, t_feats)
        else:
            try:
                scored = self.ranker.rank(
                    profile_features,
                    session_features,
                    bundle.candidates,
                    t_feats,
                    timeout_ms=ranker_timeout_ms,
                    simulate_error=simulate_ranker_error,
                    scorer_hook=scorer_hook,
                )
            except RankerTimeoutError:
                scored = heuristic_fallback_rank(bundle.candidates, t_feats)
                fallback = True
                fallback_reason = "ranker_timeout"
                degradation_tier = "T2"
            except RankerError:
                scored = heuristic_fallback_rank(bundle.candidates, t_feats)
                fallback = True
                fallback_reason = "ranker_error"
                degradation_tier = "T2"

        score_map: dict[str, ScoredCandidate] = {s.title_id: s for s in scored}
        ranked_ids = [s.title_id for s in scored]

        def _order_by_score(ids: Iterable[str]) -> list[str]:
            unique = list(dict.fromkeys(ids))
            return sorted(
                unique,
                key=lambda tid: (-(score_map[tid].score if tid in score_map else 0.0), tid),
            )

        # Build raw candidate lists for the 5 homepage rows.
        continue_raw = [
            tid
            for tid in (
                session_features.continue_watching_title_ids if session_features else []
            )
            if self._is_eligible(
                tid,
                region=region,
                max_maturity_rating=max_maturity,
                is_kids_profile=is_kids,
            )
        ]
        # Top up Continue Watching with top genre/popular titles only when empty? No,
        # keep row authentic; if empty, fill from fallback pool so row contract stays valid.
        continue_row_type = "continue_watching" if continue_raw else "popular_fallback"
        if not continue_raw:
            continue_raw = _order_by_score(bundle.regional_popular_ids)

        top_picks_raw = ranked_ids if not is_deleted else bundle.regional_popular_ids

        anchor_id = bundle.co_watch_anchor_id if not is_deleted else None
        anchor_name = (
            self.titles_by_id[anchor_id]["name"]
            if anchor_id and anchor_id in self.titles_by_id
            else None
        )
        if anchor_name and bundle.co_watch_ids:
            because_title = f"Because You Watched {anchor_name}"
            because_raw = _order_by_score(bundle.co_watch_ids) + _order_by_score(
                bundle.genre_affinity_ids
            )
            because_type = "co_watch"
        else:
            because_title = "Because You Watched — Popular Picks"
            because_raw = _order_by_score(bundle.genre_affinity_ids) + list(
                bundle.regional_popular_ids
            )
            because_type = "popular_fallback"

        trending_raw = list(bundle.regional_popular_ids)
        newly_added_raw = list(bundle.newly_added_ids)

        row_specs: list[tuple[str, str, str, list[str], bool]] = [
            (
                "continue_watching",
                "Continue Watching",
                continue_row_type,
                continue_raw,
                continue_row_type == "popular_fallback",
            ),
            (
                "top_picks",
                "Top Picks for You",
                "popular_fallback" if fallback else "personalized",
                top_picks_raw,
                fallback,
            ),
            (
                "because_you_watched",
                because_title,
                because_type,
                because_raw,
                because_type == "popular_fallback",
            ),
            (
                "trending_region",
                "Trending in Your Region",
                "regional_popular",
                trending_raw,
                fallback and fallback_reason in {"cold_start", "deleted_profile"},
            ),
            (
                "newly_added",
                "Newly Added",
                "newly_added",
                newly_added_raw,
                False,
            ),
        ]

        # Enforce hard eligibility + cross-row duplicate suppression.
        seen_across_rows: set[str] = set()
        suppressed_duplicates = 0
        rows: list[dict[str, Any]] = []

        for row_index, (row_id, row_title, row_type, pool, row_is_fallback) in enumerate(
            row_specs
        ):
            selected: list[str] = []
            for tid in pool:
                if len(selected) >= self.items_per_row:
                    break
                if not self._is_eligible(
                    tid,
                    region=region,
                    max_maturity_rating=max_maturity,
                    is_kids_profile=is_kids,
                ):
                    continue
                if tid in seen_across_rows:
                    suppressed_duplicates += 1
                    continue
                seen_across_rows.add(tid)
                selected.append(tid)

            # Backfill from remaining eligible ranked pool if a row ran short after dedupe.
            if len(selected) < self.items_per_row:
                for tid in ranked_ids:
                    if len(selected) >= self.items_per_row:
                        break
                    if tid in seen_across_rows:
                        continue
                    if not self._is_eligible(
                        tid,
                        region=region,
                        max_maturity_rating=max_maturity,
                        is_kids_profile=is_kids,
                    ):
                        continue
                    seen_across_rows.add(tid)
                    selected.append(tid)

            if selected:
                rows.append(
                    {
                        "row_id": row_id,
                        "row_index": row_index,
                        "title": row_title,
                        "title_ids": selected,
                        "row_type": row_type,
                        "is_fallback": row_is_fallback,
                    }
                )

        latency_ms = round((time.perf_counter() - start) * 1000.0, 3)
        return {
            "rows": rows,
            "metadata": {
                "request_id": req_id,
                "cache_status": cache_status,
                "fallback": fallback,
                "fallback_reason": fallback_reason,
                "degradation_tier": degradation_tier,
                "model_version": self.ranker.model_version,
                "feature_version": self.feature_version,
                "latency_ms": latency_ms,
                "suppressed_duplicates": suppressed_duplicates,
                "generated_at": format_utc_timestamp(now_dt),
            },
        }
