"""Homepage serving orchestration with SWR cache-aside, circuit breaker, and impression logging."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import json
import time
from typing import Any
import uuid

from services.features.store import FEATURE_VERSION, FeatureStore
from services.ingest.cache import (
    CacheClient,
    InMemoryFakeCache,
    deletion_fence_key,
)
from services.ingest.deletion import ProfileDeletionService
from services.ingest.pipeline import ViewingEventIngestor
from services.ingest.storage import StorageBackend, create_storage
from services.ingest.validation import format_utc_timestamp, parse_utc_timestamp
from services.recommender.pipeline import HomepageRecommender
from services.recommender.policy import is_title_eligible
from services.serving.circuit_breaker import CircuitBreaker
from services.serving.impressions import ImpressionStore


def build_homepage_cache_key(
    *,
    model_version: str,
    feature_version: str,
    region: str,
    maturity_rating: str,
    profile_id: str,
) -> str:
    """Build versioned homepage cache key matching Phase 2 invalidation patterns."""
    return f"hp:v1:{model_version}:{feature_version}:{region}:{maturity_rating}:{profile_id}"


def _cache_status_header(schema_status: str) -> str:
    """Map schema cache_status values to X-Cache-Status header values."""
    if schema_status == "stale_hit":
        return "stale"
    if schema_status in {"hit", "miss", "bypass"}:
        return schema_status
    return "bypass"


@dataclass(frozen=True)
class ServingResult:
    """HTTP-ready result bundle produced by ``HomepageService``."""

    status_code: int
    payload: dict[str, Any]
    headers: dict[str, str]


class HomepageService:
    """Coordinates caching (SWR), fencing, circuit breaking, fallback, and impression logging."""

    def __init__(
        self,
        catalog_titles: Iterable[Mapping[str, Any]],
        profiles: Iterable[Mapping[str, Any]] = (),
        *,
        storage: StorageBackend | None = None,
        online_cache: CacheClient | None = None,
        fence_cache: CacheClient | None = None,
        recommender: HomepageRecommender | None = None,
        feature_store: FeatureStore | None = None,
        ingestor: ViewingEventIngestor | None = None,
        deleter: ProfileDeletionService | None = None,
        impression_store: ImpressionStore | None = None,
        circuit_breaker: CircuitBreaker | None = None,
        soft_ttl_seconds: float = 900.0,
        hard_ttl_seconds: float = 3600.0,
        ranker_timeout_ms: float = 55.0,
        clock: Callable[[], datetime] | None = None,
        on_stale_refresh: Callable[[str], None] | None = None,
    ) -> None:
        self.catalog_titles = [dict(t) for t in catalog_titles]
        self.titles_by_id = {str(t["title_id"]): t for t in self.catalog_titles}
        self.profiles_by_id: dict[str, dict[str, Any]] = {
            str(p["profile_id"]): dict(p) for p in profiles
        }

        self.storage = storage or create_storage("sqlite:///:memory:")
        self.online_cache: CacheClient = online_cache if online_cache is not None else InMemoryFakeCache()
        self.fence_cache: CacheClient | None = fence_cache

        self.feature_store = feature_store or FeatureStore(
            self.catalog_titles,
            storage=self.storage,
            feature_version=FEATURE_VERSION,
        )
        self.recommender = recommender or HomepageRecommender(
            self.catalog_titles,
            feature_store=self.feature_store,
        )
        self.ingestor = ingestor or ViewingEventIngestor(
            self.storage,
            fence_cache=self.fence_cache,
        )
        self.deleter = deleter or ProfileDeletionService(
            self.storage,
            online_cache=self.online_cache,
            fence_cache=self.fence_cache,
        )
        self.impression_store = impression_store or ImpressionStore()
        self.circuit_breaker = circuit_breaker or CircuitBreaker()

        self.soft_ttl_seconds = float(soft_ttl_seconds)
        self.hard_ttl_seconds = float(max(hard_ttl_seconds, soft_ttl_seconds))
        self.ranker_timeout_ms = float(ranker_timeout_ms)
        self._clock = clock or (lambda: datetime.now(timezone.utc))
        self._on_stale_refresh = on_stale_refresh

        self.swr_refreshes_triggered = 0
        self._l1_fallback_slates: dict[tuple[str, str, bool], list[dict[str, Any]]] = {}

    def _resolve_profile(self, profile_id: str, region_override: str | None = None) -> dict[str, Any]:
        base = dict(self.profiles_by_id.get(profile_id, {}))
        base.setdefault("profile_id", profile_id)
        if region_override:
            base["region"] = region_override
        else:
            base.setdefault("region", "US")
        base.setdefault("max_maturity_rating", "TV-MA")
        base.setdefault("cohort", "cold_start" if profile_id not in self.profiles_by_id else "regular")
        return base

    def _is_fenced(self, profile_id: str) -> bool:
        if self.fence_cache is not None:
            try:
                if self.fence_cache.exists(deletion_fence_key(profile_id)):
                    return True
            except Exception:
                # Fail through to authoritative DB check; never assume active on error.
                pass
        return self.storage.get_tombstone(profile_id) is not None

    def _build_l1_popular_rows(
        self,
        *,
        region: str,
        max_maturity_rating: str,
        is_kids_profile: bool,
        items_per_row: int = 12,
    ) -> list[dict[str, Any]]:
        """Build region/maturity-safe popular fallback rows strictly from in-process L1 RAM."""
        key = (region, max_maturity_rating, is_kids_profile)
        cached = self._l1_fallback_slates.get(key)
        if cached is not None:
            return [dict(row, title_ids=list(row["title_ids"])) for row in cached]

        eligible = [
            t
            for t in self.catalog_titles
            if is_title_eligible(
                t,
                region=region,
                max_maturity_rating=max_maturity_rating,
                is_kids_profile=is_kids_profile,
            )
        ]
        popular = sorted(
            eligible,
            key=lambda t: (-float(t.get("popularity_score", 0.0)), str(t["title_id"])),
        )
        newest = sorted(
            [t for t in eligible if t.get("is_cold_start_title")],
            key=lambda t: (str(t.get("release_date", "")), -float(t.get("popularity_score", 0.0))),
            reverse=True,
        )

        seen: set[str] = set()
        specs = [
            ("continue_watching", "Continue Watching", popular),
            ("top_picks", "Top Picks for You", popular),
            ("because_you_watched", "Because You Watched — Popular Picks", popular),
            ("trending_region", "Trending in Your Region", popular),
            ("newly_added", "Newly Added", newest + popular),
        ]
        rows: list[dict[str, Any]] = []
        for idx, (row_id, title, pool) in enumerate(specs):
            selected: list[str] = []
            for item in pool:
                if len(selected) >= items_per_row:
                    break
                tid = str(item["title_id"])
                if tid in seen:
                    continue
                seen.add(tid)
                selected.append(tid)
            if selected:
                rows.append(
                    {
                        "row_id": row_id,
                        "row_index": idx,
                        "title": title,
                        "title_ids": selected,
                        "row_type": "popular_fallback",
                        "is_fallback": True,
                    }
                )
        self._l1_fallback_slates[key] = rows
        return [dict(row, title_ids=list(row["title_ids"])) for row in rows]

    def _build_headers(self, metadata: Mapping[str, Any]) -> dict[str, str]:
        return {
            "X-Latency-Ms": f"{float(metadata.get('latency_ms', 0.0)):.3f}",
            "X-Cache-Status": _cache_status_header(str(metadata.get("cache_status", "miss"))),
            "X-Fallback-Used": "true" if metadata.get("fallback") else "false",
            "X-Model-Version": str(metadata.get("model_version", self.recommender.ranker.model_version)),
            "X-Feature-Version": str(metadata.get("feature_version", self.recommender.feature_version)),
        }

    def _finalize_response(
        self,
        profile_id: str,
        response: dict[str, Any],
        *,
        start_perf: float,
        now_dt: datetime,
    ) -> ServingResult:
        latency_ms = round((time.perf_counter() - start_perf) * 1000.0, 3)
        response["metadata"]["latency_ms"] = latency_ms
        response["metadata"]["generated_at"] = format_utc_timestamp(now_dt)
        self.impression_store.emit_from_response(profile_id, response, event_time=now_dt)
        headers = self._build_headers(response["metadata"])
        return ServingResult(status_code=200, payload=response, headers=headers)

    def _store_cache_envelope(
        self,
        cache_key: str,
        payload: dict[str, Any],
        now_dt: datetime,
    ) -> None:
        envelope = {
            "generated_at": format_utc_timestamp(now_dt),
            "soft_expires_at": format_utc_timestamp(now_dt + timedelta(seconds=self.soft_ttl_seconds)),
            "hard_expires_at": format_utc_timestamp(now_dt + timedelta(seconds=self.hard_ttl_seconds)),
            "payload": payload,
        }
        try:
            self.online_cache.set(
                cache_key,
                json.dumps(envelope, separators=(",", ":")),
                ex=int(self.hard_ttl_seconds),
            )
        except Exception:
            # Cache write errors must never fail the serving response.
            pass

    def _build_degraded_response(
        self,
        *,
        request_id: str,
        profile: Mapping[str, Any],
        cache_status: str,
        fallback_reason: str,
        degradation_tier: str,
        suppressed_duplicates: int = 0,
    ) -> dict[str, Any]:
        is_kids = bool(profile.get("cohort") == "kids" or profile.get("is_kids", False))
        rows = self._build_l1_popular_rows(
            region=str(profile["region"]),
            max_maturity_rating=str(profile["max_maturity_rating"]),
            is_kids_profile=is_kids,
            items_per_row=self.recommender.items_per_row,
        )
        return {
            "rows": rows,
            "metadata": {
                "request_id": request_id,
                "cache_status": cache_status,
                "fallback": True,
                "fallback_reason": fallback_reason,
                "degradation_tier": degradation_tier,
                "model_version": self.recommender.ranker.model_version,
                "feature_version": self.recommender.feature_version,
                "latency_ms": 0.0,
                "suppressed_duplicates": suppressed_duplicates,
            },
        }

    def get_homepage(
        self,
        profile_id: str,
        *,
        region: str | None = None,
        simulate_ranker_error: str | None = None,
        request_id: str | None = None,
    ) -> ServingResult:
        """Serve homepage rows with fencing, SWR cache-aside, circuit breaking, and impressions."""
        start_perf = time.perf_counter()
        now_dt = self._clock()
        req_id = request_id or f"req-{uuid.uuid4()}"
        profile = self._resolve_profile(profile_id, region_override=region)
        is_kids = bool(profile.get("cohort") == "kids" or profile.get("is_kids", False))

        # 1. Deletion fence: always bypass cache for tombstoned/deleted profiles.
        if self._is_fenced(profile_id):
            resp = self._build_degraded_response(
                request_id=req_id,
                profile=profile,
                cache_status="bypass",
                fallback_reason="deleted_profile",
                degradation_tier="T5",
            )
            return self._finalize_response(profile_id, resp, start_perf=start_perf, now_dt=now_dt)

        cache_key = build_homepage_cache_key(
            model_version=self.recommender.ranker.model_version,
            feature_version=self.recommender.feature_version,
            region=str(profile["region"]),
            maturity_rating=str(profile["max_maturity_rating"]),
            profile_id=profile_id,
        )

        # 2. Cache-aside lookup with soft/hard TTL (SWR).
        cache_unavailable = False
        stale_payload: dict[str, Any] | None = None
        raw_entry: str | None = None
        try:
            raw_entry = self.online_cache.get(cache_key)
        except Exception:
            cache_unavailable = True

        if cache_unavailable:
            resp = self._build_degraded_response(
                request_id=req_id,
                profile=profile,
                cache_status="unavailable",
                fallback_reason="redis_outage",
                degradation_tier="T4",
            )
            return self._finalize_response(profile_id, resp, start_perf=start_perf, now_dt=now_dt)

        if raw_entry is not None:
            try:
                envelope = json.loads(raw_entry)
                soft_exp = parse_utc_timestamp(envelope["soft_expires_at"], "soft_expires_at")
                hard_exp = parse_utc_timestamp(envelope["hard_expires_at"], "hard_expires_at")
                cached_payload = dict(envelope["payload"])
                cached_meta = dict(cached_payload["metadata"])
                cached_meta["request_id"] = req_id

                if now_dt <= soft_exp:
                    cached_meta["cache_status"] = "hit"
                    cached_meta["degradation_tier"] = "T0"
                    cached_payload["metadata"] = cached_meta
                    return self._finalize_response(
                        profile_id, cached_payload, start_perf=start_perf, now_dt=now_dt
                    )
                if now_dt <= hard_exp:
                    cached_meta["cache_status"] = "stale_hit"
                    cached_meta["degradation_tier"] = "T1"
                    cached_payload["metadata"] = cached_meta
                    self.swr_refreshes_triggered += 1
                    if self._on_stale_refresh is not None:
                        self._on_stale_refresh(cache_key)
                    return self._finalize_response(
                        profile_id, cached_payload, start_perf=start_perf, now_dt=now_dt
                    )
                # Past hard TTL -> retain as emergency fallback if circuit breaker is open.
                stale_payload = cached_payload
            except Exception:
                stale_payload = None

        # 3. Cache miss compute path with circuit breaker around Stage-2 ranker.
        if not self.circuit_breaker.allow_request():
            if stale_payload is not None:
                stale_meta = dict(stale_payload["metadata"])
                stale_meta["request_id"] = req_id
                stale_meta["cache_status"] = "stale_hit"
                stale_meta["fallback"] = True
                stale_meta["fallback_reason"] = "ranker_circuit_open"
                stale_meta["degradation_tier"] = "T2"
                stale_payload["metadata"] = stale_meta
                return self._finalize_response(
                    profile_id, stale_payload, start_perf=start_perf, now_dt=now_dt
                )
            resp = self._build_degraded_response(
                request_id=req_id,
                profile=profile,
                cache_status="miss",
                fallback_reason="ranker_circuit_open",
                degradation_tier="T2",
            )
            return self._finalize_response(profile_id, resp, start_perf=start_perf, now_dt=now_dt)

        events = self.storage.get_viewing_events()
        resp = self.recommender.recommend(
            profile,
            events=events,
            as_of_time=now_dt,
            cache_status="miss",
            ranker_timeout_ms=self.ranker_timeout_ms,
            simulate_ranker_error=simulate_ranker_error,
            request_id=req_id,
        )

        reason = resp["metadata"].get("fallback_reason")
        if reason in {"ranker_timeout", "ranker_error"}:
            self.circuit_breaker.record_failure()
        else:
            self.circuit_breaker.record_success()
            # Only populate long-lived cache with non-error responses.
            self._store_cache_envelope(cache_key, resp, now_dt)

        return self._finalize_response(profile_id, resp, start_perf=start_perf, now_dt=now_dt)

    def ingest_event(self, payload: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        result = self.ingestor.ingest_event(payload)
        if result.status == "accepted":
            profile_id = str(payload.get("profile_id", ""))
            if profile_id:
                try:
                    self.online_cache.delete_by_pattern(f"hp:v1:*:*:*:*:{profile_id}")
                except Exception:
                    # Event ingest must succeed even if cache invalidation fails.
                    pass
        status_code = 400 if result.status == "invalid" else 202
        return status_code, {
            "event_id": result.event_id,
            "status": result.status,
            "reason": result.reason,
            "is_late": result.is_late,
            "partition_key": result.partition_key,
            "errors": result.errors,
        }

    def demo_profiles(self) -> list[dict[str, Any]]:
        """Return curated representative profiles (power_user, kids, cold_start) for the web demo."""
        selected: list[dict[str, Any]] = []
        for cohort in ("power_user", "kids", "cold_start"):
            match = next(
                (p for p in self.profiles_by_id.values() if p.get("cohort") == cohort),
                None,
            )
            if match is not None:
                selected.append(dict(match))
        if not selected:
            selected = [dict(p) for p in list(self.profiles_by_id.values())[:3]]
        return selected

    def delete_profile(
        self,
        profile_id: str,
        payload: dict[str, Any] | None = None,
    ) -> tuple[int, dict[str, Any]]:
        body = payload or {}
        audit = self.deleter.delete_profile(
            profile_id,
            jurisdiction=str(body.get("jurisdiction", "GDPR")),
            reason=str(body.get("reason", "user_request")),
        )
        return 200, audit.to_dict()

    def health(self) -> dict[str, Any]:
        cache_ok = True
        try:
            self.online_cache.exists("__healthcheck__")
        except Exception:
            cache_ok = False
        cb = self.circuit_breaker.snapshot()
        return {
            "status": "ok" if cache_ok else "degraded",
            "cache_ok": cache_ok,
            "model_version": self.recommender.ranker.model_version,
            "feature_version": self.recommender.feature_version,
            "impressions_emitted": len(self.impression_store.all()),
            "swr_refreshes_triggered": self.swr_refreshes_triggered,
            "ingest_metrics": self.ingestor.metrics.as_dict(),
            "circuit_breaker": {
                "state": cb.state,
                "consecutive_failures": cb.consecutive_failures,
                "total_trips": cb.total_trips,
                "total_short_circuits": cb.total_short_circuits,
            },
        }
