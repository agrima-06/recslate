"""Tests for fence-first GDPR/CCPA profile deletion cascade and audit logging."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import unittest

from services.ingest import (
    InMemoryFakeCache,
    ProfileDeletionService,
    SQLiteStorage,
    ViewingEventIngestor,
    deletion_fence_key,
    format_utc_timestamp,
)


def make_event(
    event_id: str,
    profile_id: str,
    event_time: datetime,
    *,
    title_id: str = "title-001",
    event_type: str = "play",
    region: str = "US",
    maturity_rating: str = "PG-13",
) -> dict:
    return {
        "event_id": event_id,
        "event_type": event_type,
        "event_time": format_utc_timestamp(event_time),
        "ingest_time": format_utc_timestamp(event_time + timedelta(seconds=1)),
        "profile_id": profile_id,
        "title_id": title_id,
        "region": region,
        "maturity_rating": maturity_rating,
        "session_id": f"sess-{event_id}",
        "device_type": "tv",
        "source_request_id": f"req-{event_id}",
    }


class RecordingStorage(SQLiteStorage):
    """Spy subclass verifying the strict step order of the deletion cascade."""

    def __init__(self) -> None:
        self.call_order: list[str] = []
        super().__init__("sqlite:///:memory:")

    def write_tombstone_and_ledger(self, **kwargs):  # type: ignore[override]
        self.call_order.append("write_tombstone_and_ledger")
        return super().write_tombstone_and_ledger(**kwargs)

    def purge_online_history(self, profile_id: str) -> int:
        self.call_order.append("purge_online_history")
        return super().purge_online_history(profile_id)

    def mark_offline_rows_tombstoned(self, profile_id: str) -> int:
        self.call_order.append("mark_offline_rows_tombstoned")
        return super().mark_offline_rows_tombstoned(profile_id)

    def write_deletion_audit(self, **kwargs) -> None:  # type: ignore[override]
        self.call_order.append("write_deletion_audit")
        super().write_deletion_audit(**kwargs)


class FailingOnlineCache(InMemoryFakeCache):
    def delete_by_pattern(self, pattern: str) -> int:
        raise ConnectionError("simulated Redis outage during online purge")


class TestDeletionCascade(unittest.TestCase):
    def setUp(self) -> None:
        self.base = datetime(2026, 12, 30, 12, 0, 0, tzinfo=timezone.utc)
        self.storage = RecordingStorage()
        self.online_cache = InMemoryFakeCache()
        self.fence_cache = InMemoryFakeCache()
        self.ingestor = ViewingEventIngestor(
            self.storage,
            fence_cache=self.fence_cache,
            watermark_grace_seconds=3600,
        )
        self.deleter = ProfileDeletionService(
            self.storage,
            online_cache=self.online_cache,
            fence_cache=self.fence_cache,
        )

    def tearDown(self) -> None:
        self.storage.close()

    def test_cascade_order_purges_online_tombstones_offline_and_audits(self) -> None:
        # Seed two profiles.
        self.ingestor.ingest_event(make_event("e1", "prof-del", self.base))
        self.ingestor.ingest_event(
            make_event("e2", "prof-del", self.base + timedelta(minutes=2), title_id="title-002")
        )
        self.ingestor.ingest_event(make_event("e3", "prof-keep", self.base + timedelta(minutes=3)))

        # Seed profile cache keys in online_cache.
        self.online_cache.set("hp:v1:m1:p1:US:PG-13:prof-del", '{"rows":[]}')
        self.online_cache.set("ft:v1:f1:prof-del", '{"vec":[1,2]}')
        self.online_cache.set("hp:v1:m1:p1:US:PG-13:prof-keep", '{"rows":[]}')
        self.online_cache.set("ft:v1:f1:prof-keep", '{"vec":[3,4]}')

        audit = self.deleter.delete_profile("prof-del", jurisdiction="GDPR")

        # 1. Fence MUST happen first, before online purge, offline tombstone, and audit.
        self.assertEqual(
            self.storage.call_order,
            [
                "write_tombstone_and_ledger",
                "purge_online_history",
                "mark_offline_rows_tombstoned",
                "write_deletion_audit",
            ],
        )
        self.assertEqual(
            audit.details["steps_executed"],
            ["fence_written", "online_purged", "offline_tombstoned"],
        )

        # 2. Fence persisted in both dedicated fence cache and DB tombstone table.
        self.assertTrue(self.fence_cache.exists(deletion_fence_key("prof-del")))
        tombstone = self.storage.get_tombstone("prof-del")
        self.assertIsNotNone(tombstone)
        self.assertEqual(audit.fence_timestamp, tombstone["fenced_at"])

        # 3. Online history and cache keys purged ONLY for prof-del.
        self.assertEqual(self.storage.get_online_history("prof-del"), [])
        self.assertEqual(len(self.storage.get_online_history("prof-keep")), 1)
        self.assertEqual(audit.online_rows_deleted, 2)
        self.assertEqual(audit.cache_keys_deleted, 2)
        self.assertFalse(self.online_cache.exists("hp:v1:m1:p1:US:PG-13:prof-del"))
        self.assertFalse(self.online_cache.exists("ft:v1:f1:prof-del"))
        self.assertTrue(self.online_cache.exists("hp:v1:m1:p1:US:PG-13:prof-keep"))
        self.assertTrue(self.online_cache.exists("ft:v1:f1:prof-keep"))

        # 4. Offline viewing_events rows marked tombstoned & PII fields redacted.
        deleted_rows = self.storage.get_viewing_events("prof-del")
        self.assertEqual(len(deleted_rows), 2)
        for row in deleted_rows:
            self.assertEqual(row["status"], "tombstoned")
            self.assertIsNone(row["session_id"])
            self.assertIsNone(row["device_type"])
            self.assertIsNone(row["source_request_id"])
        keep_rows = self.storage.get_viewing_events("prof-keep")
        self.assertEqual(keep_rows[0]["status"], "active")

        # 5. Audit record persisted with required statuses and timestamp.
        self.assertEqual(audit.online_status, "purged")
        self.assertEqual(audit.offline_status, "purged_tombstoned")
        self.assertEqual(audit.offline_rows_tombstoned, 2)
        stored_audits = self.storage.get_audit_logs("prof-del")
        self.assertEqual(len(stored_audits), 1)
        self.assertEqual(stored_audits[0]["fence_timestamp"], audit.fence_timestamp)

    def test_late_events_are_fenced_even_if_fence_cache_is_wiped(self) -> None:
        self.ingestor.ingest_event(make_event("e1", "prof-del", self.base))
        self.deleter.delete_profile("prof-del", jurisdiction="CCPA")

        # Late event with fence cache populated.
        r1 = self.ingestor.ingest_event(
            make_event("e-late-1", "prof-del", self.base + timedelta(minutes=10))
        )
        self.assertEqual(r1.status, "fenced")

        # Simulate fence cache eviction/restart; DB tombstone must still fence.
        self.fence_cache.delete(deletion_fence_key("prof-del"))
        r2 = self.ingestor.ingest_event(
            make_event("e-late-2", "prof-del", self.base + timedelta(minutes=20))
        )
        self.assertEqual(r2.status, "fenced")
        self.assertEqual(self.ingestor.metrics.fenced_deleted_profile, 2)

        # Ensure neither late event entered viewing_events or online_profile_history.
        ids = [r["event_id"] for r in self.storage.get_viewing_events("prof-del")]
        self.assertEqual(ids, ["e1"])
        self.assertEqual(self.storage.get_online_history("prof-del"), [])

    def test_partial_online_cache_failure_keeps_fence_active(self) -> None:
        self.ingestor.ingest_event(make_event("e1", "prof-err", self.base))
        failing_deleter = ProfileDeletionService(
            self.storage,
            online_cache=FailingOnlineCache(),
            fence_cache=self.fence_cache,
        )
        audit = failing_deleter.delete_profile("prof-err", jurisdiction="GDPR")

        self.assertEqual(audit.online_status, "failed")
        self.assertEqual(audit.offline_status, "purged_tombstoned")
        self.assertEqual(audit.details["overall_status"], "partial_failure")

        # Subsequent event is STILL fenced despite online cache purge failure.
        res = self.ingestor.ingest_event(
            make_event("e-after", "prof-err", self.base + timedelta(minutes=5))
        )
        self.assertEqual(res.status, "fenced")

    def test_repeat_deletion_preserves_original_fence_timestamp(self) -> None:
        first_time = datetime(2026, 12, 30, 12, 0, 0, tzinfo=timezone.utc)
        second_time = first_time + timedelta(hours=1)
        clock_values = iter([first_time, first_time, second_time, second_time])
        deleter = ProfileDeletionService(
            self.storage,
            online_cache=self.online_cache,
            fence_cache=self.fence_cache,
            clock=lambda: next(clock_values),
        )
        a1 = deleter.delete_profile("prof-idem")
        a2 = deleter.delete_profile("prof-idem")
        self.assertEqual(a1.fence_timestamp, a2.fence_timestamp)
        self.assertEqual(len(self.storage.get_audit_logs("prof-idem")), 2)


if __name__ == "__main__":
    unittest.main()
