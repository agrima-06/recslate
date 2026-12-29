"""Multi-source candidate generation with item-item co-watch, genre affinity, regional popular, and newly added pools."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import datetime
import math
from typing import Any

from services.features.store import (
    OnlineSessionFeatures,
    ProfileBatchFeatures,
    TitleBatchFeatures,
    point_in_time_events,
)
from services.ingest.storage import StorageBackend
from services.ingest.validation import ViewingEvent
from services.recommender.policy import is_title_eligible


@dataclass
class Candidate:
    """Merged candidate title retrieved from one or more sources."""

    title_id: str
    retrieval_score: float
    sources: set[str] = field(default_factory=set)
    co_watch_score: float = 0.0
    anchor_title_id: str | None = None


@dataclass(frozen=True)
class CandidateBundle:
    """Candidate retrieval output preserving per-source lists for row assembly."""

    candidates: list[Candidate]
    source_counts: dict[str, int]
    co_watch_ids: list[str]
    co_watch_anchor_id: str | None
    genre_affinity_ids: list[str]
    regional_popular_ids: list[str]
    newly_added_ids: list[str]


class CoWatchIndex:
    """Simple item-item co-occurrence index built from non-tombstoned viewing history."""

    def __init__(self) -> None:
        self._item_counts: dict[str, int] = defaultdict(int)
        self._co_counts: dict[str, dict[str, int]] = defaultdict(lambda: defaultdict(int))

    def fit(
        self,
        events: Iterable[Mapping[str, Any] | ViewingEvent],
        *,
        as_of_time: datetime | str | None = None,
        tombstoned_profiles: set[str] | frozenset[str] | None = None,
        storage: StorageBackend | None = None,
    ) -> "CoWatchIndex":
        """Build co-watch counts excluding tombstoned/deleted profiles."""
        if as_of_time is not None:
            rows = point_in_time_events(
                events,
                as_of_time,
                tombstoned_profiles=tombstoned_profiles,
                storage=storage,
            )
        else:
            blocked = set(tombstoned_profiles) if tombstoned_profiles else set()
            rows = []
            for raw in events:
                if isinstance(raw, ViewingEvent):
                    pid, tid, status = raw.profile_id, raw.title_id, "active"
                else:
                    pid = str(raw["profile_id"])
                    tid = str(raw["title_id"])
                    status = str(raw.get("status", "active"))
                if status == "tombstoned" or pid in blocked:
                    continue
                if storage is not None and storage.get_tombstone(pid) is not None:
                    continue
                rows.append({"profile_id": pid, "title_id": tid})

        titles_by_profile: dict[str, set[str]] = defaultdict(set)
        for row in rows:
            titles_by_profile[row["profile_id"]].add(row["title_id"])

        self._item_counts.clear()
        self._co_counts.clear()
        for titles in titles_by_profile.values():
            sorted_titles = sorted(titles)
            for tid in sorted_titles:
                self._item_counts[tid] += 1
            for i, a in enumerate(sorted_titles):
                for b in sorted_titles[i + 1 :]:
                    self._co_counts[a][b] += 1
                    self._co_counts[b][a] += 1
        return self

    def similar_to(
        self,
        anchor_title_ids: Iterable[str],
        *,
        limit: int = 100,
        exclude_ids: set[str] | None = None,
    ) -> list[tuple[str, float, str]]:
        """Return ``(title_id, cosine_similarity, anchor_title_id)`` tuples."""
        anchors = list(anchor_title_ids)
        excluded = set(exclude_ids) if exclude_ids else set()
        excluded.update(anchors)

        best_score: dict[str, tuple[float, str]] = {}
        for anchor in anchors:
            anchor_count = self._item_counts.get(anchor, 0)
            if anchor_count == 0:
                continue
            for other, co_count in self._co_counts.get(anchor, {}).items():
                if other in excluded:
                    continue
                other_count = self._item_counts.get(other, 0)
                if other_count == 0:
                    continue
                sim = co_count / math.sqrt(anchor_count * other_count)
                prev = best_score.get(other)
                if prev is None or sim > prev[0]:
                    best_score[other] = (round(sim, 4), anchor)

        ranked = sorted(best_score.items(), key=lambda kv: (-kv[1][0], kv[0]))[:limit]
        return [(tid, score_anchor[0], score_anchor[1]) for tid, score_anchor in ranked]


class CandidateGenerator:
    """Retrieves up to ``max_candidates`` policy-eligible titles from four sources."""

    def __init__(
        self,
        titles_by_id: Mapping[str, Mapping[str, Any]],
        *,
        co_watch_index: CoWatchIndex | None = None,
        max_candidates: int = 500,
        co_watch_limit: int = 150,
        genre_limit: int = 180,
        popular_limit: int = 150,
        newly_added_limit: int = 100,
    ) -> None:
        self.titles_by_id: dict[str, dict[str, Any]] = {
            str(tid): dict(t) for tid, t in titles_by_id.items()
        }
        self.co_watch_index = co_watch_index or CoWatchIndex()
        self.max_candidates = max(1, max_candidates)
        self.co_watch_limit = co_watch_limit
        self.genre_limit = genre_limit
        self.popular_limit = popular_limit
        self.newly_added_limit = newly_added_limit

    def generate(
        self,
        *,
        region: str,
        max_maturity_rating: str,
        is_kids_profile: bool = False,
        profile_features: ProfileBatchFeatures | None = None,
        session_features: OnlineSessionFeatures | None = None,
        title_features: Mapping[str, TitleBatchFeatures] | None = None,
        preferred_genres_hint: Iterable[str] | None = None,
    ) -> CandidateBundle:
        """Retrieve and merge eligible candidates across co-watch, genre, popular, and new pools."""
        eligible_ids = [
            tid
            for tid, title in self.titles_by_id.items()
            if is_title_eligible(
                title,
                region=region,
                max_maturity_rating=max_maturity_rating,
                is_kids_profile=is_kids_profile,
            )
        ]
        eligible_set = set(eligible_ids)

        def _pop(tid: str) -> float:
            if title_features and tid in title_features:
                return title_features[tid].popularity_score
            return float(self.titles_by_id[tid].get("popularity_score", 0.1))

        def _recency(tid: str) -> float:
            if title_features and tid in title_features:
                return title_features[tid].recency_score
            return 0.5 if self.titles_by_id[tid].get("is_cold_start_title") else 0.1

        def _is_new(tid: str) -> bool:
            if title_features and tid in title_features:
                return title_features[tid].is_cold_start_title
            return bool(self.titles_by_id[tid].get("is_cold_start_title", False))

        merged: dict[str, Candidate] = {}

        def _add(
            tid: str,
            source: str,
            score: float,
            *,
            co_watch_score: float = 0.0,
            anchor_title_id: str | None = None,
        ) -> None:
            cand = merged.get(tid)
            if cand is None:
                merged[tid] = Candidate(
                    title_id=tid,
                    retrieval_score=score,
                    sources={source},
                    co_watch_score=co_watch_score,
                    anchor_title_id=anchor_title_id,
                )
            else:
                cand.sources.add(source)
                cand.retrieval_score = max(cand.retrieval_score, score)
                if co_watch_score > cand.co_watch_score:
                    cand.co_watch_score = co_watch_score
                    cand.anchor_title_id = anchor_title_id

        # 1. Co-watch similarity (from recent session titles).
        co_watch_ids: list[str] = []
        co_watch_anchor_id: str | None = None
        recent_ids = (
            [tid for tid in session_features.recent_title_ids if tid in eligible_set]
            if session_features is not None
            else []
        )
        if recent_ids:
            # Prefer the most recent watched title as the "Because You Watched X" anchor.
            co_watch_anchor_id = recent_ids[0]
            sims = self.co_watch_index.similar_to(
                recent_ids[:5],
                limit=self.co_watch_limit * 2,
            )
            for tid, sim, anchor in sims:
                if tid not in eligible_set:
                    continue
                co_watch_ids.append(tid)
                _add(
                    tid,
                    "co_watch",
                    score=0.55 * sim + 0.45 * _pop(tid),
                    co_watch_score=sim,
                    anchor_title_id=anchor,
                )
                if len(co_watch_ids) >= self.co_watch_limit:
                    break

        # 2. Genre affinity match.
        genre_weights: dict[str, float] = {}
        if profile_features is not None and profile_features.genre_scores:
            genre_weights.update(profile_features.genre_scores)
        elif preferred_genres_hint:
            hints = [str(g) for g in preferred_genres_hint]
            if hints:
                w = round(1.0 / len(hints), 4)
                for g in hints:
                    genre_weights[g] = w

        genre_scored: list[tuple[float, str]] = []
        if genre_weights:
            for tid in eligible_ids:
                genres = self.titles_by_id[tid].get("genres", [])
                overlap = sum(genre_weights.get(str(g), 0.0) for g in genres)
                if overlap > 0.0:
                    score = 0.65 * min(1.0, overlap) + 0.35 * _pop(tid)
                    genre_scored.append((score, tid))
            genre_scored.sort(key=lambda kv: (-kv[0], kv[1]))
        genre_affinity_ids = [tid for _, tid in genre_scored[: self.genre_limit]]
        for score, tid in genre_scored[: self.genre_limit]:
            _add(tid, "genre_affinity", score=score)

        # 3. Regional popularity pool (cold-start user fallback + trending rail).
        popular_scored = sorted(eligible_ids, key=lambda tid: (-_pop(tid), tid))
        regional_popular_ids = popular_scored[: self.popular_limit]
        for tid in regional_popular_ids:
            _add(tid, "regional_popular", score=_pop(tid))

        # 4. Newly added titles pool (cold-start title exposure).
        new_candidates = [tid for tid in eligible_ids if _is_new(tid)]
        new_candidates.sort(key=lambda tid: (-_recency(tid), -_pop(tid), tid))
        newly_added_ids = new_candidates[: self.newly_added_limit]
        for tid in newly_added_ids:
            _add(tid, "newly_added", score=0.6 * _recency(tid) + 0.4 * _pop(tid))

        # Guarantee multi-source diversity inside max_candidates cap: keep top new
        # and popular slots even when co-watch + genre pools are large.
        ordered = sorted(
            merged.values(),
            key=lambda c: (-c.retrieval_score, -len(c.sources), c.title_id),
        )
        if len(ordered) > self.max_candidates:
            selected: dict[str, Candidate] = {}
            reserved_lists = [
                newly_added_ids[: min(40, len(newly_added_ids))],
                regional_popular_ids[: min(40, len(regional_popular_ids))],
                co_watch_ids[: min(40, len(co_watch_ids))],
            ]
            for group in reserved_lists:
                for tid in group:
                    if tid in merged and tid not in selected and len(selected) < self.max_candidates:
                        selected[tid] = merged[tid]
            for cand in ordered:
                if len(selected) >= self.max_candidates:
                    break
                selected.setdefault(cand.title_id, cand)
            final_candidates = sorted(
                selected.values(),
                key=lambda c: (-c.retrieval_score, -len(c.sources), c.title_id),
            )
        else:
            final_candidates = ordered

        source_counts = {
            "co_watch": len(co_watch_ids),
            "genre_affinity": len(genre_affinity_ids),
            "regional_popular": len(regional_popular_ids),
            "newly_added": len(newly_added_ids),
            "merged_total": len(final_candidates),
        }
        return CandidateBundle(
            candidates=final_candidates,
            source_counts=source_counts,
            co_watch_ids=co_watch_ids,
            co_watch_anchor_id=co_watch_anchor_id,
            genre_affinity_ids=genre_affinity_ids,
            regional_popular_ids=regional_popular_ids,
            newly_added_ids=newly_added_ids,
        )
