"""Offline recommendation quality evaluation and drift checks."""

from services.eval.evaluate_recommendations import (
    compute_coverage_and_fallback,
    compute_ctr_proxy,
    compute_drift_report,
    dcg_at_k,
    evaluate_offline,
    ndcg_at_k,
    recall_at_k,
)

__all__ = [
    "compute_coverage_and_fallback",
    "compute_ctr_proxy",
    "compute_drift_report",
    "dcg_at_k",
    "evaluate_offline",
    "ndcg_at_k",
    "recall_at_k",
]
