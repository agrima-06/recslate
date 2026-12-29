"""Tests for viewing-event validation, idempotency, and late-event watermarks."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import unittest

from services.ingest import (
    ValidationError,
    ViewingEventIngestor,
    create_storage,
    format_utc_timestamp,
    validate_viewing_event,
)


def make_event(
    event_id: str,
    *,
    profile_id: str = "prof-001",
    title_id: str = "title-001",
    event_type: str = "play",
    event_time: datetime | None = None,
    ingest_time: datetime | None = None,
    rating_value: int | float | bool | None = None,
    region: str = "US",
    maturity_rating: str = "PG-13",
    extra: dict | None = None,
) -> dict:
    et = event_time or datetime(2026, 12, 30, 12, 0, 0, tzinfo=timezone.utc)
    it = ingest_time or (et + timedelta(seconds=2))
    payload: dict = {
        "event_id": event_id,
        "event_type": event_type,
        "event_time": format_utc_timestamp(et),
        "ingest_time": format_utc_timestamp(it),
        "profile_id": profile_id,
        "title_id": title_id,
        "region": region,
        "maturity_rating": maturity_rating,
    }
    if rating_value is not None:
        payload["rating_value"] = rating_value
    if extra:
        payload.update(extra)
    return payload


class TestViewingEventValidation(unittest.TestCase):
    def test_valid_play_and_rating_boundaries(self) -> None:
        play = validate_viewing_event(make_event("e-play", event_type="play"))
        self.assertEqual(play.event_type, "play")
        self.assertIsNone(play.rating_value)

        for value in (1, 5):
            rated = validate_viewing_event(
                make_event("e-rate", event_type="rating", rating_value=value)
            )
            self.assertEqual(rated.rating_value, value)

    def test_rating_validation_rules(self) -> None:
        invalid_payloads = [
            make_event("r-missing", event_type="rating"),
            make_event("r-zero", event_type="rating", rating_value=0),
            make_event("r-six", event_type="rating", rating_value=6),
            make_event("r-float", event_type="rating", rating_value=3.5),
            make_event("r-bool", event_type="rating", rating_value=True),
            make_event("p-with-rating", event_type="play", rating_value=4),
        ]
        for payload in invalid_payloads:
            with self.subTest(event_id=payload["event_id"]):
                with self.assertRaises(ValidationError):
                    validate_viewing_event(payload)

    def test_rejects_unknown_fields_and_bad_region(self) -> None:
        with self.assertRaises(ValidationError):
            validate_viewing_event(make_event("e-extra", extra={"unexpected": 123}))
        with self.assertRaises(ValidationError):
            validate_viewing_event(make_event("e-reg", region="usa"))
        bad_ts = make_event("e-ts")
        bad_ts["event_time"] = "2026-12-30T12:00:00"  # missing timezone
        with self.assertRaises(ValidationError):
            validate_viewing_event(bad_ts)


class TestIdempotencyAndWatermarks(unittest.TestCase):
    def setUp(self) -> None:
        self.base = datetime(2026, 12, 30, 12, 0, 0, tzinfo=timezone.utc)
        self.storage = create_storage("sqlite:///:memory:")

    def tearDown(self) -> None:
        self.storage.close()

    def test_duplicate_events_never_double_count(self) -> None:
        ingestor = ViewingEventIngestor(self.storage, watermark_grace_seconds=300)
        e1 = make_event("evt-dup-1", event_time=self.base)

        first = ingestor.ingest_event(e1)
        second = ingestor.ingest_event(e1)
        third = ingestor.ingest_event(dict(e1))

        self.assertEqual(first.status, "accepted")
        self.assertEqual(second.status, "duplicate")
        self.assertEqual(third.status, "duplicate")

        self.assertEqual(len(self.storage.get_viewing_events()), 1)
        self.assertEqual(len(self.storage.get_online_history()), 1)
        self.assertEqual(ingestor.metrics.received, 3)
        self.assertEqual(ingestor.metrics.accepted, 1)
        self.assertEqual(ingestor.metrics.duplicates, 2)

    def test_duplicate_of_old_event_counts_as_duplicate_not_late(self) -> None:
        ingestor = ViewingEventIngestor(self.storage, watermark_grace_seconds=60)
        old = make_event("evt-old", event_time=self.base)
        newer = make_event("evt-new", event_time=self.base + timedelta(hours=2))

        self.assertEqual(ingestor.ingest_event(old).status, "accepted")
        self.assertEqual(ingestor.ingest_event(newer).status, "accepted")

        replay = ingestor.ingest_event(old)
        self.assertEqual(replay.status, "duplicate")
        self.assertEqual(ingestor.metrics.duplicates, 1)
        self.assertEqual(ingestor.metrics.late_dropped, 0)

    def test_watermark_accepts_within_grace_and_quarantines_outside(self) -> None:
        ingestor = ViewingEventIngestor(
            self.storage,
            watermark_grace_seconds=300,
            watermark_scope="profile",
            late_policy="quarantine",
        )
        t_head = self.base + timedelta(minutes=30)
        self.assertEqual(
            ingestor.ingest_event(make_event("evt-head", event_time=t_head)).status,
            "accepted",
        )

        # Within 300s grace window -> accepted with is_late=True
        in_grace = make_event("evt-grace", event_time=t_head - timedelta(seconds=120))
        res_in = ingestor.ingest_event(in_grace)
        self.assertEqual(res_in.status, "accepted")
        self.assertTrue(res_in.is_late)

        # Outside 300s grace window -> quarantined and excluded from viewing_events
        too_late = make_event("evt-too-late", event_time=t_head - timedelta(seconds=301))
        res_out = ingestor.ingest_event(too_late)
        self.assertEqual(res_out.status, "quarantined")
        self.assertEqual(res_out.reason, "late_outside_watermark")

        self.assertEqual(len(self.storage.get_viewing_events()), 2)
        quarantined = self.storage.get_quarantined_events(reason="late_outside_watermark")
        self.assertEqual(len(quarantined), 1)
        self.assertEqual(quarantined[0]["event_id"], "evt-too-late")
        self.assertEqual(ingestor.metrics.late_within_grace, 1)
        self.assertEqual(ingestor.metrics.late_dropped, 1)

    def test_profile_watermarks_are_isolated_from_other_profiles(self) -> None:
        ingestor = ViewingEventIngestor(
            self.storage,
            watermark_grace_seconds=60,
            watermark_scope="profile",
        )
        self.assertEqual(
            ingestor.ingest_event(
                make_event(
                    "evt-a",
                    profile_id="prof-A",
                    event_time=self.base + timedelta(hours=5),
                )
            ).status,
            "accepted",
        )
        # Profile B's much earlier event is still accepted under per-profile watermarks.
        self.assertEqual(
            ingestor.ingest_event(
                make_event("evt-b", profile_id="prof-B", event_time=self.base)
            ).status,
            "accepted",
        )
        self.assertEqual(ingestor.metrics.late_dropped, 0)

    def test_drop_policy_and_partition_watermark(self) -> None:
        ingestor = ViewingEventIngestor(
            self.storage,
            watermark_grace_seconds=60,
            watermark_scope="partition",
            late_policy="drop",
            num_partitions=1,
        )
        t_head = self.base + timedelta(minutes=10)
        ingestor.ingest_event(make_event("evt-p1", profile_id="prof-A", event_time=t_head))
        res = ingestor.ingest_event(
            make_event(
                "evt-p2",
                profile_id="prof-B",
                event_time=t_head - timedelta(minutes=5),
            )
        )
        self.assertEqual(res.status, "dropped")
        self.assertEqual(ingestor.metrics.late_dropped, 1)
        self.assertEqual(len(self.storage.get_quarantined_events()), 0)

    def test_invalid_event_increments_invalid_counter_and_quarantines(self) -> None:
        ingestor = ViewingEventIngestor(self.storage)
        bad = make_event("evt-bad-rate", event_type="rating", rating_value=9)
        res = ingestor.ingest_event(bad)
        self.assertEqual(res.status, "invalid")
        self.assertEqual(ingestor.metrics.invalid, 1)
        self.assertEqual(len(self.storage.get_quarantined_events(reason="invalid_schema")), 1)


if __name__ == "__main__":
    unittest.main()
