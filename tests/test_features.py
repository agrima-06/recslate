"""Tests for versioned v1 feature store, point-in-time joins, deletion exclusion, and freshness."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import unittest

from services.features import (
    FEATURE_VERSION,
    FeatureStore,
    FreshnessTracker,
    point_in_time_events,
)
from services.ingest import (
    ProfileDeletionService,
    ViewingEventIngestor,
    create_storage,
    format_utc_timestamp,
)


def make_catalog() -> list[dict]:
    return [
        {
            "title_id": "t-drama-old",
            "name": "Old Drama",
            "genres": ["Drama", "Crime"],
            "maturity_rating": "TV-MA",
            "regions": ["US", "GB"],
            "release_date": "2023-05-01",
            "is_cold_start_title": False,
            "popularity_score": 0.8,
        },
        {
            "title_id": "t-scifi-new",
            "name": "New Sci-Fi",
            "genres": ["Sci-Fi", "Thriller"],
            "maturity_rating": "PG-13",
            "regions": ["US", "IN"],
            "release_date": "2026-12-20",
            "is_cold_start_title": True,
            "popularity_score": 0.3,
        },
        {
            "title_id": "t-kids-1",
            "name": "Happy Clouds",
            "genres": ["Kids", "Animation"],
            "maturity_rating": "KIDS",
            "regions": ["US", "GB", "IN"],
            "release_date": "2025-01-10",
            "is_cold_start_title": False,
            "popularity_score": 0.6,
        },
    ]


def make_event(
    event_id: str,
    profile_id: str,
    title_id: str,
    event_type: str,
    event_time: datetime,
    *,
    rating_value: int | None = None,
    completion_ratio: float | None = None,
    region: str = "US",
    maturity_rating: str = "TV-MA",
    status: str = "active",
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
        "rating_value": rating_value,
        "completion_ratio": completion_ratio,
        "status": status,
    }


class TestFeatureStore(unittest.TestCase):
    def setUp(self) -> None:
        self.base = datetime(2026, 12, 30, 12, 0, 0, tzinfo=timezone.utc)
        self.catalog = make_catalog()
        self.store = FeatureStore(self.catalog)

    def test_point_in_time_join_strictly_excludes_future_and_boundary_events(self) -> None:
        as_of = self.base
        events = [
            make_event("e-past", "p1", "t-drama-old", "completion", as_of - timedelta(minutes=10)),
            make_event("e-equal", "p1", "t-scifi-new", "completion", as_of),
            make_event("e-future", "p1", "t-kids-1", "rating", as_of + timedelta(seconds=1), rating_value=5),
        ]

        pit = point_in_time_events(events, as_of)
        self.assertEqual([r["event_id"] for r in pit], ["e-past"])

        pfeat = self.store.compute_profile_batch_features("p1", events, as_of_time=as_of)
        assert pfeat is not None
        self.assertEqual(pfeat.feature_version, FEATURE_VERSION)
        self.assertEqual(pfeat.watch_count, 1)
        self.assertEqual(pfeat.completion_count, 1)
        self.assertEqual(pfeat.completion_rate, 1.0)
        self.assertIsNone(pfeat.avg_rating)
        self.assertEqual(set(pfeat.top_genres), {"Drama", "Crime"})

        # Future Sci-Fi & Kids watches must NOT leak into title counts.
        tfeats = self.store.compute_title_batch_features(events, as_of_time=as_of)
        self.assertEqual(tfeats["t-drama-old"].watch_count, 1)
        self.assertEqual(tfeats["t-scifi-new"].watch_count, 0)
        self.assertEqual(tfeats["t-kids-1"].watch_count, 0)

    def test_deleted_and_tombstoned_profiles_are_excluded(self) -> None:
        storage = create_storage("sqlite:///:memory:")
        self.addCleanup(storage.close)
        ingestor = ViewingEventIngestor(storage)
        deleter = ProfileDeletionService(storage)

        ingestor.ingest_event(
            {
                k: v
                for k, v in make_event(
                    "e-del", "prof-del", "t-drama-old", "completion", self.base - timedelta(hours=2)
                ).items()
                if k not in {"status", "rating_value"}
            }
        )
        ingestor.ingest_event(
            {
                k: v
                for k, v in make_event(
                    "e-ok", "prof-ok", "t-scifi-new", "play", self.base - timedelta(hours=1)
                ).items()
                if k not in {"status", "rating_value"}
            }
        )
        deleter.delete_profile("prof-del", jurisdiction="GDPR")

        store = FeatureStore(self.catalog, storage=storage)
        rows = storage.get_viewing_events()

        self.assertIsNone(
            store.compute_profile_batch_features("prof-del", rows, as_of_time=self.base)
        )
        self.assertIsNone(
            store.compute_online_session_features("prof-del", rows, as_of_time=self.base)
        )

        # Title features and training rows must exclude deleted profile (retrain anti-join).
        tfeats = store.compute_title_batch_features(rows, as_of_time=self.base)
        self.assertEqual(tfeats["t-drama-old"].watch_count, 0)
        self.assertEqual(tfeats["t-scifi-new"].watch_count, 1)

        examples = store.build_point_in_time_training_rows(
            rows,
            as_of_time=self.base - timedelta(hours=3),
            label_horizon_seconds=86_400,
        )
        self.assertEqual({ex.profile_id for ex in examples}, {"prof-ok"})

    def test_online_session_features_and_continue_watching(self) -> None:
        events = [
            make_event(
                "e1", "p1", "t-drama-old", "play", self.base - timedelta(minutes=30), completion_ratio=0.25
            ),
            make_event(
                "e2", "p1", "t-scifi-new", "play", self.base - timedelta(minutes=20), completion_ratio=0.10
            ),
            make_event(
                "e3", "p1", "t-scifi-new", "completion", self.base - timedelta(minutes=10), completion_ratio=1.0
            ),
            make_event(
                "e4", "p1", "t-kids-1", "pause", self.base - timedelta(minutes=5), completion_ratio=0.50
            ),
        ]
        sess = self.store.compute_online_session_features("p1", events, last_n=2)
        assert sess is not None
        self.assertEqual(sess.recent_title_ids, ["t-kids-1", "t-scifi-new"])
        self.assertIn("Kids", sess.recent_genres)
        # t-scifi-new is completed so must NOT appear in continue_watching.
        self.assertIn("t-kids-1", sess.continue_watching_title_ids)
        self.assertIn("t-drama-old", sess.continue_watching_title_ids)
        self.assertNotIn("t-scifi-new", sess.continue_watching_title_ids)

    def test_freshness_tracker_reports_version_age_and_staleness(self) -> None:
        tracker = FreshnessTracker(feature_version="v1", default_max_age_seconds=300)

        missing = tracker.get_freshness("profile", "p-missing", now=self.base)
        self.assertEqual(missing.feature_version, "v1")
        self.assertTrue(missing.is_stale)
        self.assertIsNone(missing.age_seconds)
        self.assertIsNone(missing.last_updated_at)

        tracker.record_update("profile", "p1", self.base - timedelta(seconds=120))
        fresh = tracker.get_freshness("profile", "p1", now=self.base)
        self.assertFalse(fresh.is_stale)
        self.assertEqual(fresh.age_seconds, 120.0)
        self.assertEqual(fresh.feature_version, "v1")

        stale = tracker.get_freshness(
            "profile", "p1", now=self.base + timedelta(seconds=240)
        )
        self.assertTrue(stale.is_stale)
        self.assertEqual(stale.age_seconds, 360.0)


if __name__ == "__main__":
    unittest.main()
