"""Tests for offline evaluation metrics, drift detection, load test harness, and chaos drills."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import unittest

from scripts.chaos_drill import run_all_drills
from scripts.load_test import percentile, run_inprocess_scenario
from scripts.seed_catalog import generate_catalog, generate_profiles
from services.eval import (
    compute_coverage_and_fallback,
    compute_ctr_proxy,
    compute_drift_report,
    evaluate_offline,
    ndcg_at_k,
    recall_at_k,
)
from services.ingest import format_utc_timestamp


class TestOfflineEvaluation(unittest.TestCase):
    def test_ndcg_and_recall_exact_math(self) -> None:
        relevant = {"a", "b"}
        self.assertEqual(ndcg_at_k(["a", "b", "c"], relevant, 3), 1.0)
        self.assertEqual(recall_at_k(["a", "b", "c"], relevant, 3), 1.0)

        self.assertEqual(ndcg_at_k(["x", "y", "z"], relevant, 3), 0.0)
        self.assertEqual(recall_at_k(["x", "y", "z"], relevant, 3), 0.0)

        # Partial hit at rank 2 (index 1): DCG = 1/log2(3) = 0.63093, IDCG = 1 + 0.63093 = 1.63093
        expected_ndcg = round((1.0 / 1.5849625007211563) / (1.0 + 1.0 / 1.5849625007211563), 6)
        self.assertAlmostEqual(ndcg_at_k(["x", "a", "y"], relevant, 3), expected_ndcg, places=4)
        self.assertEqual(recall_at_k(["x", "a", "y"], relevant, 3), 0.5)

        # Empty relevant set safe guard.
        self.assertEqual(ndcg_at_k(["a"], set(), 5), 0.0)
        self.assertEqual(recall_at_k(["a"], set(), 5), 0.0)

    def test_ctr_proxy_and_coverage_fallback_metrics(self) -> None:
        impressions = [
            {
                "profile_id": "p1",
                "title_ids": ["t1", "t2", "t3"],
                "is_fallback": False,
                "fallback_reason": None,
            },
            {
                "profile_id": "p2",
                "title_ids": ["t2", "t4"],
                "is_fallback": True,
                "fallback_reason": "cold_start",
            },
        ]
        positives = [
            {"profile_id": "p1", "title_id": "t2", "event_type": "completion"},
            {"profile_id": "p1", "title_id": "t99", "event_type": "rating", "rating_value": 5},
            {"profile_id": "p2", "title_id": "t4", "event_type": "rating", "rating_value": 2},  # not positive
        ]
        ctr = compute_ctr_proxy(impressions, positives)
        self.assertEqual(ctr["total_row_impressions"], 2)
        self.assertEqual(ctr["clicked_row_impressions"], 1)
        self.assertEqual(ctr["row_ctr_proxy"], 0.5)
        self.assertEqual(ctr["total_title_impressions"], 5)
        self.assertEqual(ctr["clicked_title_impressions"], 1)
        self.assertEqual(ctr["title_ctr_proxy"], 0.2)

        cov = compute_coverage_and_fallback(
            impressions, catalog_size=10, cold_start_title_ids={"t3", "t4"}
        )
        self.assertEqual(cov["unique_recommended_titles"], 4)
        self.assertEqual(cov["catalog_coverage"], 0.4)
        self.assertEqual(cov["fallback_share"], 0.5)
        self.assertEqual(cov["fallback_reasons"], {"cold_start": 1})
        self.assertEqual(cov["cold_start_title_share"], 0.4)

    def test_drift_detection_flags_shifted_distribution(self) -> None:
        base = [0.60, 0.65, 0.62, 0.68, 0.64, 0.61, 0.66, 0.63]
        same = [0.61, 0.64, 0.63, 0.67, 0.65, 0.62, 0.65, 0.64]
        shifted = [0.10, 0.15, 0.12, 0.18, 0.14, 0.11, 0.16, 0.13]

        no_drift = compute_drift_report(base, same)
        self.assertFalse(no_drift["is_drifted"])

        drifted = compute_drift_report(base, shifted)
        self.assertTrue(drifted["is_drifted"])
        self.assertGreater(drifted["mean_shift"], 0.4)
        self.assertGreater(drifted["psi"], 0.5)

    def test_evaluate_offline_produces_quality_report_separate_from_latency(self) -> None:
        as_of = datetime(2026, 12, 30, 12, 0, 0, tzinfo=timezone.utc)
        catalog = generate_catalog(120, seed=5, reference_time=as_of)
        profiles = generate_profiles(15, seed=5)
        us_titles = [t for t in catalog if "US" in t["regions"]]
        events = []
        for idx, prof in enumerate(profiles):
            t = us_titles[idx % len(us_titles)]
            events.append(
                {
                    "event_id": f"ev-past-{idx}",
                    "event_type": "completion",
                    "event_time": format_utc_timestamp(as_of - timedelta(minutes=30)),
                    "ingest_time": format_utc_timestamp(as_of - timedelta(minutes=29)),
                    "profile_id": prof["profile_id"],
                    "title_id": t["title_id"],
                    "region": prof["region"],
                    "maturity_rating": prof["max_maturity_rating"],
                }
            )
            events.append(
                {
                    "event_id": f"ev-fut-{idx}",
                    "event_type": "completion",
                    "event_time": format_utc_timestamp(as_of + timedelta(minutes=30)),
                    "ingest_time": format_utc_timestamp(as_of + timedelta(minutes=31)),
                    "profile_id": prof["profile_id"],
                    "title_id": us_titles[(idx + 1) % len(us_titles)]["title_id"],
                    "region": prof["region"],
                    "maturity_rating": prof["max_maturity_rating"],
                }
            )

        report = evaluate_offline(catalog, profiles, events, as_of_time=as_of, k=10)
        self.assertEqual(report["report_type"], "offline_quality")
        self.assertNotIn("p95_ms", report)
        self.assertIn("ndcg@10", report["personalized"])
        self.assertIn("recall@10", report["personalized"])
        self.assertIn("ndcg@10", report["popular_baseline"])
        self.assertIn("ctr_proxy", report)
        self.assertIn("coverage_and_fallback", report)
        self.assertIn("drift", report)


class TestLoadTestAndChaosDrills(unittest.TestCase):
    def test_load_test_summary_and_percentiles(self) -> None:
        self.assertEqual(percentile([1.0, 2.0, 3.0, 4.0, 5.0], 50), 3.0)
        summary = run_inprocess_scenario("mixed", num_requests=30, num_titles=150, num_profiles=12)
        self.assertEqual(summary["report_type"], "service_latency")
        self.assertEqual(summary["requests"], 30)
        self.assertEqual(summary["error_rate"], 0.0)
        self.assertGreater(summary["rps"], 0.0)
        self.assertGreater(summary["hit_rate"], 0.0)
        self.assertLessEqual(summary["p50_ms"], summary["p95_ms"])
        self.assertLessEqual(summary["p95_ms"], summary["p99_ms"])
        self.assertIn("hit", summary["cache_status_counts"])
        self.assertIn("stale_hit", summary["cache_status_counts"])
        self.assertIn("miss", summary["cache_status_counts"])

    def test_all_four_chaos_drills_pass(self) -> None:
        report = run_all_drills()
        self.assertTrue(report["all_passed"], msg=report)
        names = [d["drill"] for d in report["drills"]]
        self.assertEqual(
            names,
            [
                "redis_outage_t4",
                "ranker_timeout_t2",
                "duplicate_and_late_events",
                "deletion_cascade_and_fence",
            ],
        )
        for drill in report["drills"]:
            self.assertTrue(drill["passed"], msg=drill)
            if "kids_safe" in drill:
                self.assertTrue(drill["kids_safe"])


if __name__ == "__main__":
    unittest.main()
