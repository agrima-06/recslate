"""Two-stage recommendation pipeline: policy filters, candidates, ranker, and row assembly."""

from services.recommender.candidates import (
    Candidate,
    CandidateBundle,
    CandidateGenerator,
    CoWatchIndex,
)
from services.recommender.pipeline import HomepageRecommender
from services.recommender.policy import (
    KIDS_MAX_MATURITY_RANK,
    MATURITY_ORDER,
    is_maturity_eligible,
    is_region_eligible,
    is_title_eligible,
)
from services.recommender.ranker import (
    DEFAULT_WEIGHTS,
    FEATURE_NAMES,
    LinearRanker,
    RankerError,
    RankerTimeoutError,
    ScoredCandidate,
    extract_ranker_features,
    heuristic_fallback_rank,
)

__all__ = [
    "Candidate",
    "CandidateBundle",
    "CandidateGenerator",
    "CoWatchIndex",
    "DEFAULT_WEIGHTS",
    "FEATURE_NAMES",
    "HomepageRecommender",
    "KIDS_MAX_MATURITY_RANK",
    "LinearRanker",
    "MATURITY_ORDER",
    "RankerError",
    "RankerTimeoutError",
    "ScoredCandidate",
    "extract_ranker_features",
    "heuristic_fallback_rank",
    "is_maturity_eligible",
    "is_region_eligible",
    "is_title_eligible",
]
