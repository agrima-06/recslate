"""Idempotent viewing-event ingestion with late-event watermarks and deletion fencing."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timezone
import hashlib
from typing import Any

from services.ingest.cache import CacheClient, deletion_fence_key
from services.ingest.storage import StorageBackend
from services.ingest.validation import (
    ValidationError,
    format_utc_timestamp,
    validate_viewing_event,
)


@dataclass
class IngestMetrics:
    """Counters exposed by ``ViewingEventIngestor`` for observability and tests."""

    received: int = 0
    accepted: int = 0
    duplicates: int = 0
    late_within_grace: int = 0
    late_dropped: int = 0
    fenced_deleted_profile: int = 0
    clock_skew_quarantined: int = 0
    invalid: int = 0

    def as_dict(self) -> dict[str, int]:
        return {
            "received": self.received,
            "accepted": self.accepted,
            "duplicates": self.duplicates,
            "late_within_grace": self.late_within_grace,
            "late_dropped": self.late_dropped,
            "fenced_deleted_profile": self.fenced_deleted_profile,
            "clock_skew_quarantined": self.clock_skew_quarantined,
            "invalid": self.invalid,
        }


@dataclass(frozen=True)
class IngestResult:
    """Outcome of processing a single viewing event."""

    event_id: str | None
    status: str  # accepted | duplicate | quarantined | dropped | fenced | invalid
    reason: str | None = None
    is_late: bool = False
    partition_key: str | None = None
    watermark_ms: int | None = None
    errors: list[str] = field(default_factory=list)


def compute_partition_key(profile_id: str, num_partitions: int = 16) -> str:
    """Deterministically hash a profile ID to a stable ingest partition."""
    digest = hashlib.blake2b(profile_id.encode("utf-8"), digest_size=4).digest()
    bucket = int.from_bytes(digest, "big") % max(1, num_partitions)
    return f"p{bucket:02d}"


class ViewingEventIngestor:
    """Validates, deduplicates, fences, and watermarks incoming viewing events."""

    def __init__(
        self,
        storage: StorageBackend,
        *,
        fence_cache: CacheClient | None = None,
        watermark_grace_seconds: int = 86_400,
        watermark_scope: str = "profile",
        late_policy: str = "quarantine",
        max_future_skew_seconds: int = 600,
        num_partitions: int = 16,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        if watermark_scope not in {"profile", "partition", "both"}:
            raise ValueError("watermark_scope must be 'profile', 'partition', or 'both'")
        if late_policy not in {"quarantine", "drop"}:
            raise ValueError("late_policy must be 'quarantine' or 'drop'")
        if watermark_grace_seconds < 0:
            raise ValueError("watermark_grace_seconds must be >= 0")

        self.storage = storage
        self.fence_cache = fence_cache
        self.watermark_grace_ms = watermark_grace_seconds * 1000
        self.watermark_scope = watermark_scope
        self.late_policy = late_policy
        self.max_future_skew_ms = max_future_skew_seconds * 1000
        self.num_partitions = num_partitions
        self._clock = clock or (lambda: datetime.now(timezone.utc))
        self.metrics = IngestMetrics()

    def _scope_keys(self, profile_id: str, partition_key: str) -> list[str]:
        if self.watermark_scope == "profile":
            return [f"profile:{profile_id}"]
        if self.watermark_scope == "partition":
            return [f"partition:{partition_key}"]
        return [f"profile:{profile_id}", f"partition:{partition_key}"]

    def is_profile_fenced(self, profile_id: str) -> bool:
        """Return True if the profile has an active deletion fence.

        Checks the dedicated ``noeviction`` fence cache first (if configured),
        then always checks the authoritative DB tombstone table so a missing or
        evicted cache key can never allow a deleted profile to be re-ingested.
        """
        if self.fence_cache is not None:
            try:
                if self.fence_cache.exists(deletion_fence_key(profile_id)):
                    return True
            except Exception:
                # Fall through to authoritative DB check; never assume active on error.
                pass
        return self.storage.get_tombstone(profile_id) is not None

    def _quarantine(
        self,
        *,
        event_id: str | None,
        profile_id: str | None,
        partition_key: str | None,
        reason: str,
        event_time: str | None,
        ingest_time: str | None,
        watermark_ms: int | None,
        payload: dict[str, Any],
    ) -> None:
        self.storage.record_quarantined_event(
            event_id=event_id,
            profile_id=profile_id,
            partition_key=partition_key,
            reason=reason,
            event_time=event_time,
            ingest_time=ingest_time,
            watermark_ms=watermark_ms,
            payload=payload,
            quarantined_at=format_utc_timestamp(self._clock()),
        )

    def ingest_event(self, payload: dict[str, Any]) -> IngestResult:
        """Process a single raw viewing event payload."""
        self.metrics.received += 1

        try:
            event = validate_viewing_event(payload)
        except ValidationError as exc:
            self.metrics.invalid += 1
            raw_id = payload.get("event_id") if isinstance(payload, dict) else None
            raw_profile = payload.get("profile_id") if isinstance(payload, dict) else None
            self._quarantine(
                event_id=raw_id if isinstance(raw_id, str) else None,
                profile_id=raw_profile if isinstance(raw_profile, str) else None,
                partition_key=None,
                reason="invalid_schema",
                event_time=None,
                ingest_time=None,
                watermark_ms=None,
                payload=payload if isinstance(payload, dict) else {"raw": repr(payload)},
            )
            return IngestResult(
                event_id=raw_id if isinstance(raw_id, str) else None,
                status="invalid",
                reason="invalid_schema",
                errors=exc.errors,
            )

        partition_key = compute_partition_key(event.profile_id, self.num_partitions)
        event_dict = event.to_dict()

        # 1. Deletion fence: always drop/quarantine events for deleted profiles.
        if self.is_profile_fenced(event.profile_id):
            self.metrics.fenced_deleted_profile += 1
            self._quarantine(
                event_id=event.event_id,
                profile_id=event.profile_id,
                partition_key=partition_key,
                reason="deleted_profile_fenced",
                event_time=event_dict["event_time"],
                ingest_time=event_dict["ingest_time"],
                watermark_ms=None,
                payload=event_dict,
            )
            return IngestResult(
                event_id=event.event_id,
                status="fenced",
                reason="deleted_profile_fenced",
                partition_key=partition_key,
            )

        # 2. Future clock-skew guard.
        if event.event_time_ms - event.ingest_time_ms > self.max_future_skew_ms:
            self.metrics.clock_skew_quarantined += 1
            self._quarantine(
                event_id=event.event_id,
                profile_id=event.profile_id,
                partition_key=partition_key,
                reason="future_clock_skew",
                event_time=event_dict["event_time"],
                ingest_time=event_dict["ingest_time"],
                watermark_ms=None,
                payload=event_dict,
            )
            return IngestResult(
                event_id=event.event_id,
                status="quarantined",
                reason="future_clock_skew",
                partition_key=partition_key,
            )

        # 3. Idempotency check BEFORE watermark evaluation so retries of old
        #    accepted events count as duplicates rather than late drops.
        if self.storage.event_exists(event.event_id):
            self.metrics.duplicates += 1
            return IngestResult(
                event_id=event.event_id,
                status="duplicate",
                reason="duplicate_event_id",
                partition_key=partition_key,
            )

        # 4. Watermark check per profile_id and/or partition.
        scope_keys = self._scope_keys(event.profile_id, partition_key)
        is_late = False
        strictest_watermark_ms: int | None = None
        for scope_key in scope_keys:
            current_max = self.storage.get_watermark(scope_key)
            if current_max is None:
                continue
            cutoff_ms = current_max - self.watermark_grace_ms
            if strictest_watermark_ms is None or cutoff_ms > strictest_watermark_ms:
                strictest_watermark_ms = cutoff_ms
            if event.event_time_ms < cutoff_ms:
                self.metrics.late_dropped += 1
                if self.late_policy == "quarantine":
                    self._quarantine(
                        event_id=event.event_id,
                        profile_id=event.profile_id,
                        partition_key=partition_key,
                        reason="late_outside_watermark",
                        event_time=event_dict["event_time"],
                        ingest_time=event_dict["ingest_time"],
                        watermark_ms=cutoff_ms,
                        payload=event_dict,
                    )
                    return IngestResult(
                        event_id=event.event_id,
                        status="quarantined",
                        reason="late_outside_watermark",
                        is_late=True,
                        partition_key=partition_key,
                        watermark_ms=cutoff_ms,
                    )
                return IngestResult(
                    event_id=event.event_id,
                    status="dropped",
                    reason="late_outside_watermark",
                    is_late=True,
                    partition_key=partition_key,
                    watermark_ms=cutoff_ms,
                )
            if event.event_time_ms < current_max:
                is_late = True

        # 5. Atomic idempotent persist + online history update.
        now_iso = format_utc_timestamp(self._clock())
        inserted = self.storage.insert_viewing_event(
            event,
            partition_key=partition_key,
            is_late=is_late,
            updated_at=now_iso,
        )
        if not inserted:
            self.metrics.duplicates += 1
            return IngestResult(
                event_id=event.event_id,
                status="duplicate",
                reason="duplicate_event_id",
                partition_key=partition_key,
            )

        # 6. Advance watermark(s) only after successful non-duplicate write.
        latest_max = event.event_time_ms
        for scope_key in scope_keys:
            latest_max = max(
                latest_max,
                self.storage.advance_watermark(scope_key, event.event_time_ms, now_iso),
            )

        self.metrics.accepted += 1
        if is_late:
            self.metrics.late_within_grace += 1

        return IngestResult(
            event_id=event.event_id,
            status="accepted",
            is_late=is_late,
            partition_key=partition_key,
            watermark_ms=latest_max - self.watermark_grace_ms,
        )

    def ingest_batch(self, payloads: list[dict[str, Any]]) -> list[IngestResult]:
        """Process a batch of viewing event payloads in order."""
        return [self.ingest_event(payload) for payload in payloads]
