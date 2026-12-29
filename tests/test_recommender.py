"""Tests for candidate generation, linear ranker, policy filters, and 5-row assembly."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import unittest

from scripts.seed_catalog import generate_catalog, generate_profiles
from services.features import FeatureStore
from services.ingest import format_utc_timestamp
from services.recommender import (
    MATURITY_ORDER,
    CandidateGenerator,
    CoWatchIndex,
    HomepageRecommender,
    LinearRanker,
    RankerTimeoutError,
)


def make_event(
    event_id: str,
    profile_id: str,
    title_id: str,
    event_type: str,
    event_time: datetime,
    *,
    region: str = "US",
    maturity_rating: str = "TV-MA",
    completion_ratio: float | None = None,
    rating_value: int | None = None,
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
        "completion_ratio": completion_ratio,
        "rating_value": rating_value,
    }


def _all_title_ids(response: dict) -> list[str]:
    return [tid for row in response["rows"] for tid in row["title_ids"]]


class TestRecommenderPipeline(unittest.TestCase):
    def setUp(self) -> None:
        self.base = datetime(2026, 12, 30, 12, 0, 0, tzinfo=timezone.utc)
        self.catalog = generate_catalog(200, seed=7, reference_time=self.base)
        self.profiles = generate_profiles(40, seed=7)
        self.titles_by_id = {t["title_id"]: t for t in self.catalog}
        self.store = FeatureStore(self.catalog)
        self.recommender = HomepageRecommender(
            self.catalog,
            feature_store=self.store,
            items_per_row=10,
        )

    def test_five_rows_and_cross_row_duplicate_suppression(self) -> None:
        us_titles = [t for t in self.catalog if "US" in t["regions"]]
        t0, t1, t2 = us_titles[0]["title_id"], us_titles[1]["title_id"], us_titles[2]["title_id"]

        events = [
            make_event("e1", "p-active", t0, "play", self.base - timedelta(minutes=20), completion_ratio=0.3),
            make_event("e2", "p-active", t1, "completion", self.base - timedelta(minutes=40), completion_ratio=1.0),
            # Co-watch peer watched both t1 and t2 -> enables co-watch candidate generation.
            make_event("e3", "p-peer", t1, "completion", self.base - timedelta(hours=2)),
            make_event("e4", "p-peer", t2, "completion", self.base - timedelta(hours=1)),
        ]
        self.recommender.fit_co_watch(events, as_of_time=self.base)

        profile = {
            "profile_id": "p-active",
            "cohort": "power_user",
            "region": "US",
            "max_maturity_rating": "TV-MA",
            "preferred_genres": ["Drama", "Sci-Fi"],
        }
        resp = self.recommender.recommend(profile, events=events, as_of_time=self.base)

        expected_row_ids = [
            "continue_watching",
            "top_picks",
            "because_you_watched",
            "trending_region",
            "newly_added",
        ]
        self.assertEqual([r["row_id"] for r in resp["rows"]], expected_row_ids)
        self.assertEqual(resp["metadata"]["feature_version"], "v1")
        self.assertFalse(resp["metadata"]["fallback"])
        self.assertEqual(resp["metadata"]["degradation_tier"], "T0")

        # Strict cross-row duplicate suppression.
        all_ids = _all_title_ids(resp)
        self.assertEqual(len(all_ids), len(set(all_ids)))
        self.assertGreater(resp["metadata"]["suppressed_duplicates"], 0)
        # Continue Watching includes t0 (in-progress play).
        self.assertIn(t0, resp["rows"][0]["title_ids"])

    def test_cold_start_user_fallback_and_cold_start_title_inclusion(self) -> None:
        cold_profile = {
            "profile_id": "p-brand-new",
            "cohort": "cold_start",
            "region": "IN",
            "max_maturity_rating": "PG-13",
            "preferred_genres": [],
        }
        resp = self.recommender.recommend(cold_profile, events=[], as_of_time=self.base)

        self.assertTrue(resp["metadata"]["fallback"])
        self.assertEqual(resp["metadata"]["fallback_reason"], "cold_start")
        self.assertEqual(len(resp["rows"]), 5)

        all_ids = _all_title_ids(resp)
        self.assertEqual(len(all_ids), len(set(all_ids)))

        # Verify at least one recent cold-start title is included in the newly_added row.
        new_row = next(r for r in resp["rows"] if r["row_id"] == "newly_added")
        cold_start_in_row = [
            tid for tid in new_row["title_ids"] if self.titles_by_id[tid]["is_cold_start_title"]
        ]
        self.assertGreater(len(cold_start_in_row), 0)

    def test_regional_availability_and_kids_maturity_filtering(self) -> None:
        # Pick a title NOT licensed in JP and an R/TV-MA title even if watched earlier.
        non_jp = next(t for t in self.catalog if "JP" not in t["regions"])
        adult_title = next(
            t for t in self.catalog if t["maturity_rating"] == "TV-MA" and "US" in t["regions"]
        )
        events = [
            make_event(
                "e-bad-reg", "p-jp", non_jp["title_id"], "play", self.base - timedelta(minutes=10), region="JP"
            ),
            make_event(
                "e-bad-mat", "p-kid", adult_title["title_id"], "play", self.base - timedelta(minutes=5), region="US"
            ),
        ]

        jp_profile = {
            "profile_id": "p-jp",
            "cohort": "regular",
            "region": "JP",
            "max_maturity_rating": "TV-MA",
        }
        jp_resp = self.recommender.recommend(jp_profile, events=events, as_of_time=self.base)
        for tid in _all_title_ids(jp_resp):
            self.assertIn("JP", self.titles_by_id[tid]["regions"])
        self.assertNotIn(non_jp["title_id"], _all_title_ids(jp_resp))

        # Kids profile must never receive > PG even if max_maturity_rating were misconfigured.
        kids_profile = {
            "profile_id": "p-kid",
            "cohort": "kids",
            "region": "US",
            "max_maturity_rating": "TV-MA",
        }
        kids_resp = self.recommender.recommend(kids_profile, events=events, as_of_time=self.base)
        for tid in _all_title_ids(kids_resp):
            title = self.titles_by_id[tid]
            self.assertIn("US", title["regions"])
            self.assertLessEqual(MATURITY_ORDER[title["maturity_rating"]], MATURITY_ORDER["PG"])
        self.assertNotIn(adult_title["title_id"], _all_title_ids(kids_resp))

    def test_ranker_timeout_and_error_hooks_trigger_t2_fallback(self) -> None:
        profile = {
            "profile_id": "p-norm",
            "cohort": "regular",
            "region": "US",
            "max_maturity_rating": "PG-13",
        }
        t_sample = next(t for t in self.catalog if "US" in t["regions"] and t["maturity_rating"] == "PG")
        events = [
            make_event("e1", "p-norm", t_sample["title_id"], "completion", self.base - timedelta(hours=1))
        ]

        resp_timeout = self.recommender.recommend(
            profile,
            events=events,
            as_of_time=self.base,
            simulate_ranker_error="timeout",
        )
        self.assertTrue(resp_timeout["metadata"]["fallback"])
        self.assertEqual(resp_timeout["metadata"]["fallback_reason"], "ranker_timeout")
        self.assertEqual(resp_timeout["metadata"]["degradation_tier"], "T2")
        self.assertEqual(len(resp_timeout["rows"]), 5)

        resp_err = self.recommender.recommend(
            profile,
            events=events,
            as_of_time=self.base,
            simulate_ranker_error="error",
        )
        self.assertTrue(resp_err["metadata"]["fallback"])
        self.assertEqual(resp_err["metadata"]["fallback_reason"], "ranker_error")
        self.assertEqual(resp_err["metadata"]["degradation_tier"], "T2")

        # Direct call raises RankerTimeoutError so serving layer circuit breaker can catch it.
        ranker = LinearRanker()
        with self.assertRaises(RankerTimeoutError):
            ranker.rank(None, None, [], {}, simulate_error="timeout")

    def test_deleted_profile_gets_t5_safe_fallback(self) -> None:
        profile = {
            "profile_id": "p-deleted",
            "cohort": "regular",
            "region": "US",
            "max_maturity_rating": "PG",
        }
        resp = self.recommender.recommend(
            profile,
            events=[],
            as_of_time=self.base,
            tombstoned_profiles={"p-deleted"},
        )
        self.assertTrue(resp["metadata"]["fallback"])
        self.assertEqual(resp["metadata"]["fallback_reason"], "deleted_profile")
        self.assertEqual(resp["metadata"]["degradation_tier"], "T5")
        for tid in _all_title_ids(resp):
            self.assertLessEqual(
                MATURITY_ORDER[self.titles_by_id[tid]["maturity_rating"]],
                MATURITY_ORDER["PG"],
            )

    def test_candidate_generator_caps_and_linear_ranker_fit(self) -> None:
        gen = CandidateGenerator(self.titles_by_id, max_candidates=60)
        bundle = gen.generate(region="US", max_maturity_rating="TV-MA")
        self.assertLessEqual(len(bundle.candidates), 60)
        self.assertGreater(bundle.source_counts["regional_popular"], 0)
        self.assertGreater(bundle.source_counts["newly_added"], 0)

        # Verify pure-Python SGD fit runs cleanly on point-in-time training examples.
        us_titles = [t for t in self.catalog if "US" in t["regions"]]
        events = [
            make_event("p1", "u1", us_titles[0]["title_id"], "play", self.base - timedelta(hours=10)),
            make_event("p2", "u1", us_titles[1]["title_id"], "completion", self.base - timedelta(hours=2)),
            make_event("p3", "u1", us_titles[2]["title_id"], "pause", self.base - timedelta(hours=1)),
        ]
        examples = self.store.build_point_in_time_training_rows(
            events,
            as_of_time=self.base - timedelta(hours=5),
            label_horizon_seconds=86_400,
        )
        self.assertEqual(len(examples), 2)
        ranker = LinearRanker()
        stats = ranker.fit(examples, epochs=10, lr=0.1)
        self.assertEqual(stats["examples"], 2.0)
        self.assertGreaterEqual(stats["final_loss"], 0.0)


if __name__ == "__main__":
    unittest.main()
