"""Versioned v1 feature store with point-in-time joins, deletion filtering, and freshness tracking."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import datetime, timezone
import math
from typing import Any

from services.ingest.storage import StorageBackend
from services.ingest.validation import ViewingEvent, format_utc_timestamp, parse_utc_timestamp

FEATURE_VERSION = "v1"

_WATCH_EVENT_TYPES = frozenset({"play", "pause", "completion"})


def _to_utc_datetime(value: datetime | str) -> datetime:
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc) if value.tzinfo else value.replace(tzinfo=timezone.utc)
    return parse_utc_timestamp(value, "timestamp")


def _extract_event_fields(event: Mapping[str, Any] | ViewingEvent) -> dict[str, Any]:
    """Normalize a raw DB/dict row or ViewingEvent dataclass into a common dict."""
    if isinstance(event, ViewingEvent):
        return {
            "event_id": event.event_id,
            "event_type": event.event_type,
            "event_time": event.event_time.astimezone(timezone.utc),
            "profile_id": event.profile_id,
            "title_id": event.title_id,
            "region": event.region,
            "maturity_rating": event.maturity_rating,
            "completion_ratio": event.completion_ratio,
            "rating_value": event.rating_value,
            "client_seq": event.client_seq if event.client_seq is not None else 0,
            "status": "active",
        }
    return {
        "event_id": str(event["event_id"]),
        "event_type": str(event["event_type"]),
        "event_time": _to_utc_datetime(event["event_time"]),
        "profile_id": str(event["profile_id"]),
        "title_id": str(event["title_id"]),
        "region": str(event.get("region", "")),
        "maturity_rating": str(event.get("maturity_rating", "")),
        "completion_ratio": event.get("completion_ratio"),
        "rating_value": event.get("rating_value"),
        "client_seq": int(event["client_seq"]) if event.get("client_seq") is not None else 0,
        "status": str(event.get("status", "active")),
    }


@dataclass(frozen=True)
class FreshnessInfo:
    """Freshness snapshot for a versioned feature entry."""

    feature_version: str
    last_updated_at: str | None
    age_seconds: float | None
    is_stale: bool
    max_age_seconds: float


class FreshnessTracker:
    """Tracks per-entity update timestamps and evaluates staleness thresholds."""

    def __init__(
        self,
        *,
        feature_version: str = FEATURE_VERSION,
        default_max_age_seconds: float = 900.0,
    ) -> None:
        self.feature_version = feature_version
        self.default_max_age_seconds = float(default_max_age_seconds)
        self._updated_at: dict[tuple[str, str], datetime] = {}

    def record_update(self, namespace: str, entity_id: str, updated_at: datetime | str) -> None:
        ts = _to_utc_datetime(updated_at)
        key = (namespace, entity_id)
        existing = self._updated_at.get(key)
        if existing is None or ts > existing:
            self._updated_at[key] = ts

    def get_freshness(
        self,
        namespace: str,
        entity_id: str,
        *,
        now: datetime | str | None = None,
        max_age_seconds: float | None = None,
    ) -> FreshnessInfo:
        threshold = (
            float(max_age_seconds)
            if max_age_seconds is not None
            else self.default_max_age_seconds
        )
        last = self._updated_at.get((namespace, entity_id))
        if last is None:
            return FreshnessInfo(
                feature_version=self.feature_version,
                last_updated_at=None,
                age_seconds=None,
                is_stale=True,
                max_age_seconds=threshold,
            )
        ref = _to_utc_datetime(now) if now is not None else datetime.now(timezone.utc)
        age = max(0.0, (ref - last).total_seconds())
        return FreshnessInfo(
            feature_version=self.feature_version,
            last_updated_at=format_utc_timestamp(last),
            age_seconds=round(age, 3),
            is_stale=age > threshold,
            max_age_seconds=threshold,
        )


@dataclass(frozen=True)
class ProfileBatchFeatures:
    """Offline v1 batch features for a viewer profile."""

    profile_id: str
    feature_version: str
    as_of_time: str
    watch_count: int
    completion_count: int
    completion_rate: float
    avg_rating: float | None
    top_genres: list[str]
    genre_scores: dict[str, float]
    is_cold_start: bool


@dataclass(frozen=True)
class TitleBatchFeatures:
    """Offline v1 batch features for a catalog title."""

    title_id: str
    feature_version: str
    as_of_time: str
    popularity_score: float
    watch_count: int
    completion_rate: float
    avg_rating: float | None
    release_date: str | None
    age_days: int
    is_cold_start_title: bool
    recency_score: float
    genres: list[str] = field(default_factory=list)
    regions: list[str] = field(default_factory=list)
    maturity_rating: str = "TV-MA"


@dataclass(frozen=True)
class OnlineSessionFeatures:
    """Online v1 session features for a viewer profile (last-N interactions)."""

    profile_id: str
    feature_version: str
    recent_title_ids: list[str]
    recent_genres: list[str]
    continue_watching_title_ids: list[str]
    last_event_time: str | None
    updated_at: str | None


@dataclass(frozen=True)
class TrainingExample:
    """Point-in-time training sample for the lightweight Stage-2 ranker."""

    profile_id: str
    title_id: str
    as_of_time: str
    label: int
    profile_features: ProfileBatchFeatures
    session_features: OnlineSessionFeatures
    title_features: TitleBatchFeatures


def point_in_time_events(
    events: Iterable[Mapping[str, Any] | ViewingEvent],
    as_of_time: datetime | str,
    *,
    tombstoned_profiles: set[str] | frozenset[str] | None = None,
    storage: StorageBackend | None = None,
) -> list[dict[str, Any]]:
    """Return events strictly before ``as_of_time`` excluding tombstoned/deleted profiles.

    Strictly enforces ``event_time < as_of_time`` to prevent future label leakage.
    """
    cutoff = _to_utc_datetime(as_of_time)
    blocked = set(tombstoned_profiles) if tombstoned_profiles else set()
    tombstone_cache: dict[str, bool] = {}

    def _is_deleted(profile_id: str) -> bool:
        if profile_id in blocked:
            return True
        if storage is None:
            return False
        if profile_id not in tombstone_cache:
            tombstone_cache[profile_id] = storage.get_tombstone(profile_id) is not None
        return tombstone_cache[profile_id]

    filtered: list[dict[str, Any]] = []
    for raw in events:
        row = _extract_event_fields(raw)
        if row["status"] == "tombstoned":
            continue
        if _is_deleted(row["profile_id"]):
            continue
        if row["event_time"] >= cutoff:
            continue
        filtered.append(row)
    return filtered


class FeatureStore:
    """Computes and tracks versioned ``v1`` offline batch and online session features."""

    def __init__(
        self,
        catalog_titles: Iterable[Mapping[str, Any]],
        *,
        storage: StorageBackend | None = None,
        feature_version: str = FEATURE_VERSION,
        default_max_age_seconds: float = 900.0,
    ) -> None:
        self.feature_version = feature_version
        self.storage = storage
        self.titles_by_id: dict[str, dict[str, Any]] = {
            str(t["title_id"]): dict(t) for t in catalog_titles
        }
        self.freshness = FreshnessTracker(
            feature_version=feature_version,
            default_max_age_seconds=default_max_age_seconds,
        )

    def _is_profile_tombstoned(
        self,
        profile_id: str,
        tombstoned_profiles: set[str] | frozenset[str] | None = None,
    ) -> bool:
        if tombstoned_profiles and profile_id in tombstoned_profiles:
            return True
        if self.storage is not None and self.storage.get_tombstone(profile_id) is not None:
            return True
        return False

    def compute_profile_batch_features(
        self,
        profile_id: str,
        events: Iterable[Mapping[str, Any] | ViewingEvent],
        *,
        as_of_time: datetime | str,
        top_k_genres: int = 5,
        tombstoned_profiles: set[str] | frozenset[str] | None = None,
        record_freshness: bool = True,
    ) -> ProfileBatchFeatures | None:
        """Compute point-in-time v1 batch features for ``profile_id``.

        Returns ``None`` if the profile has been tombstoned/deleted.
        """
        if self._is_profile_tombstoned(profile_id, tombstoned_profiles):
            return None

        cutoff = _to_utc_datetime(as_of_time)
        pit_rows = [
            row
            for row in point_in_time_events(
                events,
                cutoff,
                tombstoned_profiles=tombstoned_profiles,
                storage=self.storage,
            )
            if row["profile_id"] == profile_id
        ]

        watch_count = 0
        completion_count = 0
        ratings: list[int] = []
        genre_weights: dict[str, float] = defaultdict(float)
        latest_ts: datetime | None = None

        for row in pit_rows:
            ts = row["event_time"]
            if latest_ts is None or ts > latest_ts:
                latest_ts = ts

            etype = row["event_type"]
            weight = 0.0
            if etype in _WATCH_EVENT_TYPES:
                watch_count += 1
                weight = 1.0
            if etype == "completion":
                completion_count += 1
                weight = 2.0
            if etype == "rating" and row["rating_value"] is not None:
                rating = int(row["rating_value"])
                ratings.append(rating)
                if rating >= 4:
                    weight = 1.5
                elif rating == 3:
                    weight = 0.5
                else:
                    weight = -0.5

            title = self.titles_by_id.get(row["title_id"])
            if title and weight != 0.0:
                for genre in title.get("genres", []):
                    genre_weights[str(genre)] = max(0.0, genre_weights[str(genre)] + weight)

        total_genre_weight = sum(genre_weights.values())
        if total_genre_weight > 0.0:
            genre_scores = {
                g: round(w / total_genre_weight, 4)
                for g, w in sorted(genre_weights.items(), key=lambda kv: (-kv[1], kv[0]))
                if w > 0.0
            }
        else:
            genre_scores = {}

        top_genres = list(genre_scores.keys())[:top_k_genres]
        completion_rate = (
            round(min(1.0, completion_count / watch_count), 4) if watch_count > 0 else 0.0
        )
        avg_rating = round(sum(ratings) / len(ratings), 4) if ratings else None
        is_cold_start = watch_count == 0 and avg_rating is None

        if record_freshness:
            self.freshness.record_update("profile", profile_id, latest_ts or cutoff)

        return ProfileBatchFeatures(
            profile_id=profile_id,
            feature_version=self.feature_version,
            as_of_time=format_utc_timestamp(cutoff),
            watch_count=watch_count,
            completion_count=completion_count,
            completion_rate=completion_rate,
            avg_rating=avg_rating,
            top_genres=top_genres,
            genre_scores=genre_scores,
            is_cold_start=is_cold_start,
        )

    def compute_title_batch_features(
        self,
        events: Iterable[Mapping[str, Any] | ViewingEvent],
        *,
        as_of_time: datetime | str,
        tombstoned_profiles: set[str] | frozenset[str] | None = None,
        record_freshness: bool = True,
    ) -> dict[str, TitleBatchFeatures]:
        """Compute point-in-time v1 batch features for every title in the catalog."""
        cutoff = _to_utc_datetime(as_of_time)
        pit_rows = point_in_time_events(
            events,
            cutoff,
            tombstoned_profiles=tombstoned_profiles,
            storage=self.storage,
        )

        watch_counts: dict[str, int] = defaultdict(int)
        completion_counts: dict[str, int] = defaultdict(int)
        ratings_by_title: dict[str, list[int]] = defaultdict(list)

        for row in pit_rows:
            tid = row["title_id"]
            if row["event_type"] in _WATCH_EVENT_TYPES:
                watch_counts[tid] += 1
            if row["event_type"] == "completion":
                completion_counts[tid] += 1
            if row["event_type"] == "rating" and row["rating_value"] is not None:
                ratings_by_title[tid].append(int(row["rating_value"]))

        max_watches = max(watch_counts.values(), default=0)
        as_of_iso = format_utc_timestamp(cutoff)
        cutoff_date = cutoff.date()
        result: dict[str, TitleBatchFeatures] = {}

        for tid, title in self.titles_by_id.items():
            watches = watch_counts.get(tid, 0)
            completions = completion_counts.get(tid, 0)
            ratings = ratings_by_title.get(tid, [])

            prior_pop = float(title.get("popularity_score", 0.1))
            observed_pop = (watches / max_watches) if max_watches > 0 else 0.0
            blended_pop = round(min(1.0, 0.55 * prior_pop + 0.45 * observed_pop), 4)
            completion_rate = round(min(1.0, completions / watches), 4) if watches > 0 else 0.0
            avg_rating = round(sum(ratings) / len(ratings), 4) if ratings else None

            release_raw = title.get("release_date")
            age_days = 365
            if isinstance(release_raw, str) and release_raw:
                try:
                    rel_date = datetime.fromisoformat(release_raw).date()
                    age_days = max(0, (cutoff_date - rel_date).days)
                except ValueError:
                    age_days = 365
            recency_score = round(math.exp(-age_days / 60.0), 4)
            is_cold_start_title = bool(title.get("is_cold_start_title", age_days <= 30))

            result[tid] = TitleBatchFeatures(
                title_id=tid,
                feature_version=self.feature_version,
                as_of_time=as_of_iso,
                popularity_score=blended_pop,
                watch_count=watches,
                completion_rate=completion_rate,
                avg_rating=avg_rating,
                release_date=release_raw if isinstance(release_raw, str) else None,
                age_days=age_days,
                is_cold_start_title=is_cold_start_title,
                recency_score=recency_score,
                genres=[str(g) for g in title.get("genres", [])],
                regions=[str(r) for r in title.get("regions", [])],
                maturity_rating=str(title.get("maturity_rating", "TV-MA")),
            )
            if record_freshness:
                self.freshness.record_update("title", tid, cutoff)

        return result

    def compute_online_session_features(
        self,
        profile_id: str,
        events: Iterable[Mapping[str, Any] | ViewingEvent],
        *,
        last_n: int = 10,
        as_of_time: datetime | str | None = None,
        tombstoned_profiles: set[str] | frozenset[str] | None = None,
        record_freshness: bool = True,
    ) -> OnlineSessionFeatures | None:
        """Compute online session features (last-N recent title_ids, genres, continue watching).

        Returns ``None`` if the profile is tombstoned/deleted.
        """
        if self._is_profile_tombstoned(profile_id, tombstoned_profiles):
            return None

        if as_of_time is not None:
            rows = [
                r
                for r in point_in_time_events(
                    events,
                    as_of_time,
                    tombstoned_profiles=tombstoned_profiles,
                    storage=self.storage,
                )
                if r["profile_id"] == profile_id
            ]
        else:
            rows = []
            for raw in events:
                r = _extract_event_fields(raw)
                if r["profile_id"] != profile_id or r["status"] == "tombstoned":
                    continue
                rows.append(r)

        rows.sort(
            key=lambda r: (r["event_time"], r["client_seq"], r["event_id"]),
            reverse=True,
        )

        recent_title_ids: list[str] = []
        recent_genres: list[str] = []
        seen_titles: set[str] = set()
        seen_genres: set[str] = set()
        latest_state_by_title: dict[str, dict[str, Any]] = {}

        for row in rows:
            tid = row["title_id"]
            if tid not in latest_state_by_title:
                latest_state_by_title[tid] = row
            if tid not in seen_titles and len(recent_title_ids) < last_n:
                seen_titles.add(tid)
                recent_title_ids.append(tid)
                title = self.titles_by_id.get(tid)
                if title:
                    for genre in title.get("genres", []):
                        g = str(genre)
                        if g not in seen_genres:
                            seen_genres.add(g)
                            recent_genres.append(g)

        continue_watching: list[str] = []
        for tid, latest in latest_state_by_title.items():
            etype = latest["event_type"]
            ratio = latest.get("completion_ratio")
            if etype in {"play", "pause"} and (ratio is None or float(ratio) < 0.90):
                continue_watching.append(tid)

        last_event_ts = rows[0]["event_time"] if rows else None
        updated_iso = format_utc_timestamp(last_event_ts) if last_event_ts else None
        if record_freshness and last_event_ts is not None:
            self.freshness.record_update("session", profile_id, last_event_ts)

        return OnlineSessionFeatures(
            profile_id=profile_id,
            feature_version=self.feature_version,
            recent_title_ids=recent_title_ids,
            recent_genres=recent_genres,
            continue_watching_title_ids=continue_watching,
            last_event_time=updated_iso,
            updated_at=updated_iso,
        )

    def build_point_in_time_training_rows(
        self,
        events: Iterable[Mapping[str, Any] | ViewingEvent],
        *,
        as_of_time: datetime | str,
        label_horizon_seconds: int = 86_400,
        tombstoned_profiles: set[str] | frozenset[str] | None = None,
    ) -> list[TrainingExample]:
        """Build leak-free training rows using strict ``event_time < as_of_time`` features.

        Excludes tombstoned/deleted profiles (retrain anti-join) from both
        feature computation and label extraction.
        """
        cutoff = _to_utc_datetime(as_of_time)
        horizon_ms = cutoff.timestamp() + label_horizon_seconds
        normalized = [_extract_event_fields(e) for e in events]
        blocked = set(tombstoned_profiles) if tombstoned_profiles else set()

        title_feats = self.compute_title_batch_features(
            normalized,
            as_of_time=cutoff,
            tombstoned_profiles=blocked,
            record_freshness=False,
        )

        # Collect future label outcomes within [as_of_time, as_of_time + horizon]
        positives: set[tuple[str, str]] = set()
        seen_pairs: set[tuple[str, str]] = set()
        for row in normalized:
            pid = row["profile_id"]
            if row["status"] == "tombstoned" or self._is_profile_tombstoned(pid, blocked):
                continue
            ts_sec = row["event_time"].timestamp()
            if cutoff.timestamp() <= ts_sec <= horizon_ms:
                pair = (pid, row["title_id"])
                seen_pairs.add(pair)
                if row["event_type"] == "completion" or (
                    row["event_type"] == "rating"
                    and row["rating_value"] is not None
                    and int(row["rating_value"]) >= 4
                ):
                    positives.add(pair)

        examples: list[TrainingExample] = []
        profile_cache: dict[str, ProfileBatchFeatures | None] = {}
        session_cache: dict[str, OnlineSessionFeatures | None] = {}
        for pid, tid in sorted(seen_pairs):
            if tid not in title_feats:
                continue
            if pid not in profile_cache:
                profile_cache[pid] = self.compute_profile_batch_features(
                    pid,
                    normalized,
                    as_of_time=cutoff,
                    tombstoned_profiles=blocked,
                    record_freshness=False,
                )
                session_cache[pid] = self.compute_online_session_features(
                    pid,
                    normalized,
                    as_of_time=cutoff,
                    tombstoned_profiles=blocked,
                    record_freshness=False,
                )
            pfeat = profile_cache[pid]
            sfeat = session_cache[pid]
            if pfeat is None or sfeat is None:
                continue
            examples.append(
                TrainingExample(
                    profile_id=pid,
                    title_id=tid,
                    as_of_time=format_utc_timestamp(cutoff),
                    label=1 if (pid, tid) in positives else 0,
                    profile_features=pfeat,
                    session_features=sfeat,
                    title_features=title_feats[tid],
                )
            )
        return examples

    def get_profile_freshness(
        self,
        profile_id: str,
        *,
        now: datetime | str | None = None,
        max_age_seconds: float | None = None,
    ) -> FreshnessInfo:
        return self.freshness.get_freshness(
            "profile", profile_id, now=now, max_age_seconds=max_age_seconds
        )

    def get_session_freshness(
        self,
        profile_id: str,
        *,
        now: datetime | str | None = None,
        max_age_seconds: float | None = None,
    ) -> FreshnessInfo:
        return self.freshness.get_freshness(
            "session", profile_id, now=now, max_age_seconds=max_age_seconds
        )
