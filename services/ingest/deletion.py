"""GDPR/CCPA profile deletion cascade with strict fence-first ordering and audit logging."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any
import uuid

from services.ingest.cache import (
    CacheClient,
    deletion_fence_key,
    homepage_cache_patterns,
)
from services.ingest.storage import StorageBackend
from services.ingest.validation import format_utc_timestamp


@dataclass(frozen=True)
class DeletionAuditRecord:
    """Immutable audit record emitted after executing a deletion cascade."""

    audit_id: str
    deletion_id: str
    profile_id: str
    fence_timestamp: str
    online_status: str
    offline_status: str
    cache_keys_deleted: int
    online_rows_deleted: int
    offline_rows_tombstoned: int
    created_at: str
    details: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return {
            "audit_id": self.audit_id,
            "deletion_id": self.deletion_id,
            "profile_id": self.profile_id,
            "fence_timestamp": self.fence_timestamp,
            "online_status": self.online_status,
            "offline_status": self.offline_status,
            "cache_keys_deleted": self.cache_keys_deleted,
            "online_rows_deleted": self.online_rows_deleted,
            "offline_rows_tombstoned": self.offline_rows_tombstoned,
            "created_at": self.created_at,
            "details": self.details,
        }


class ProfileDeletionService:
    """Executes the ordered deletion cascade from ``docs/03-failure-walkthrough.md``.

    Required step order:
      1. Write deletion tombstone & fence FIRST (DB tombstone + dedicated fence cache).
      2. Purge online profile history and cache keys (Redis / fake cache).
      3. Mark offline ledger rows as purged/tombstoned.
      4. Emit an immutable audit log record with online status, offline status,
         and fence timestamp.
    """

    def __init__(
        self,
        storage: StorageBackend,
        *,
        online_cache: CacheClient | None = None,
        fence_cache: CacheClient | None = None,
        clock: Callable[[], datetime] | None = None,
        audit_sink: Callable[[DeletionAuditRecord], None] | None = None,
    ) -> None:
        self.storage = storage
        self.online_cache = online_cache
        self.fence_cache = fence_cache
        self._clock = clock or (lambda: datetime.now(timezone.utc))
        self._audit_sink = audit_sink

    def delete_profile(
        self,
        profile_id: str,
        *,
        jurisdiction: str = "GDPR",
        reason: str = "user_request",
        deletion_id: str | None = None,
    ) -> DeletionAuditRecord:
        """Execute a full fence-first deletion cascade for ``profile_id``."""
        if not profile_id or not profile_id.strip():
            raise ValueError("profile_id must be a non-empty string")

        del_id = deletion_id or f"del-{uuid.uuid4()}"
        requested_at = format_utc_timestamp(self._clock())
        steps: list[str] = []
        notes: list[str] = []

        # Step 1: Write deletion tombstone & fence FIRST.
        fence_timestamp = self.storage.write_tombstone_and_ledger(
            deletion_id=del_id,
            profile_id=profile_id,
            jurisdiction=jurisdiction,
            requested_at=requested_at,
            fenced_at=requested_at,
            reason=reason,
        )
        fence_cache_written = False
        if self.fence_cache is not None:
            try:
                self.fence_cache.set(deletion_fence_key(profile_id), fence_timestamp)
                fence_cache_written = True
            except Exception as exc:
                notes.append(f"fence_cache_write_failed: {exc}")
        steps.append("fence_written")

        # Step 2: Purge online profile history and cache keys.
        online_rows_deleted = 0
        cache_keys_deleted = 0
        try:
            online_rows_deleted = self.storage.purge_online_history(profile_id)
            if self.online_cache is not None:
                for pattern in homepage_cache_patterns(profile_id):
                    cache_keys_deleted += self.online_cache.delete_by_pattern(pattern)
            online_status = "purged"
        except Exception as exc:
            online_status = "failed"
            notes.append(f"online_purge_failed: {exc}")
        steps.append("online_purged")

        # Step 3: Mark offline viewing/ledger rows as purged/tombstoned.
        offline_rows_tombstoned = 0
        try:
            offline_rows_tombstoned = self.storage.mark_offline_rows_tombstoned(profile_id)
            offline_status = "purged_tombstoned"
        except Exception as exc:
            offline_status = "failed"
            notes.append(f"offline_tombstone_failed: {exc}")
        steps.append("offline_tombstoned")

        overall_status = (
            "completed"
            if online_status == "purged" and offline_status == "purged_tombstoned"
            else "partial_failure"
        )
        self.storage.update_deletion_ledger_status(
            deletion_id=del_id,
            online_status=online_status,
            offline_status=offline_status,
            status=overall_status,
            notes="; ".join(notes) if notes else None,
        )

        # Step 4: Emit immutable audit record.
        audit_id = f"aud-{uuid.uuid4()}"
        created_at = format_utc_timestamp(self._clock())
        details: dict[str, Any] = {
            "jurisdiction": jurisdiction,
            "reason": reason,
            "steps_executed": steps,
            "fence_cache_written": fence_cache_written,
            "overall_status": overall_status,
            "notes": notes,
        }
        self.storage.write_deletion_audit(
            audit_id=audit_id,
            deletion_id=del_id,
            profile_id=profile_id,
            fence_timestamp=fence_timestamp,
            online_status=online_status,
            offline_status=offline_status,
            cache_keys_deleted=cache_keys_deleted,
            online_rows_deleted=online_rows_deleted,
            offline_rows_tombstoned=offline_rows_tombstoned,
            created_at=created_at,
            details=details,
        )

        record = DeletionAuditRecord(
            audit_id=audit_id,
            deletion_id=del_id,
            profile_id=profile_id,
            fence_timestamp=fence_timestamp,
            online_status=online_status,
            offline_status=offline_status,
            cache_keys_deleted=cache_keys_deleted,
            online_rows_deleted=online_rows_deleted,
            offline_rows_tombstoned=offline_rows_tombstoned,
            created_at=created_at,
            details=details,
        )
        if self._audit_sink is not None:
            self._audit_sink(record)
        return record
