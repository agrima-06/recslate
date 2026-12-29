"""Lightweight pure-Python trainable logistic-regression Stage-2 ranker."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
import math
import time

from services.features.store import (
    OnlineSessionFeatures,
    ProfileBatchFeatures,
    TitleBatchFeatures,
    TrainingExample,
)
from services.recommender.candidates import Candidate

FEATURE_NAMES: tuple[str, ...] = (
    "bias",
    "title_popularity",
    "title_recency",
    "title_completion_rate",
    "title_avg_rating_norm",
    "genre_affinity_overlap",
    "session_genre_match",
    "co_watch_score",
    "profile_completion_rate",
    "is_cold_start_title",
    "source_count_norm",
)

DEFAULT_WEIGHTS: tuple[float, ...] = (
    -0.55,  # bias
    1.15,   # title_popularity
    0.55,   # title_recency
    0.70,   # title_completion_rate
    0.45,   # title_avg_rating_norm
    1.45,   # genre_affinity_overlap
    0.85,   # session_genre_match
    1.25,   # co_watch_score
    0.25,   # profile_completion_rate
    0.30,   # is_cold_start_title (gentle exploration boost)
    0.45,   # source_count_norm
)


class RankerError(RuntimeError):
    """Raised when the Stage-2 ranker encounters an inference error."""


class RankerTimeoutError(RankerError):
    """Raised when Stage-2 ranking exceeds its hard latency budget."""


@dataclass(frozen=True)
class ScoredCandidate:
    """Candidate paired with Stage-2 ranking score and attribution metadata."""

    title_id: str
    score: float
    sources: frozenset[str]
    anchor_title_id: str | None = None
    fallback_scored: bool = False


def _sigmoid(z: float) -> float:
    if z >= 0:
        ez = math.exp(-min(z, 60.0))
        return 1.0 / (1.0 + ez)
    ez = math.exp(max(z, -60.0))
    return ez / (1.0 + ez)


def extract_ranker_features(
    profile_features: ProfileBatchFeatures | None,
    session_features: OnlineSessionFeatures | None,
    title_features: TitleBatchFeatures,
    *,
    sources: Iterable[str] = (),
    co_watch_score: float = 0.0,
) -> list[float]:
    """Build numeric feature vector for ``(profile, recent_activity, title)``."""
    title_genres = title_features.genres
    n_genres = max(1, len(title_genres))

    genre_overlap = 0.0
    profile_comp_rate = 0.0
    if profile_features is not None:
        profile_comp_rate = profile_features.completion_rate
        genre_overlap = min(
            1.0,
            sum(profile_features.genre_scores.get(g, 0.0) for g in title_genres),
        )

    session_genre_match = 0.0
    if session_features is not None and session_features.recent_genres:
        recent_set = set(session_features.recent_genres)
        session_genre_match = sum(1 for g in title_genres if g in recent_set) / n_genres

    rating_norm = (
        (title_features.avg_rating - 3.0) / 2.0
        if title_features.avg_rating is not None
        else 0.0
    )
    source_count_norm = min(1.0, len(set(sources)) / 4.0)

    return [
        1.0,
        title_features.popularity_score,
        title_features.recency_score,
        title_features.completion_rate,
        rating_norm,
        genre_overlap,
        session_genre_match,
        max(0.0, min(1.0, co_watch_score)),
        profile_comp_rate,
        1.0 if title_features.is_cold_start_title else 0.0,
        source_count_norm,
    ]


class LinearRanker:
    """Trainable pure-Python logistic regression baseline for Stage-2 scoring."""

    def __init__(
        self,
        *,
        model_version: str = "logreg-v1",
        weights: Iterable[float] | None = None,
    ) -> None:
        self.model_version = model_version
        init_weights = list(weights) if weights is not None else list(DEFAULT_WEIGHTS)
        if len(init_weights) != len(FEATURE_NAMES):
            raise ValueError(f"expected {len(FEATURE_NAMES)} weights, got {len(init_weights)}")
        self.weights = init_weights

    def predict_proba(self, features: list[float]) -> float:
        dot = sum(w * x for w, x in zip(self.weights, features))
        return round(_sigmoid(dot), 6)

    def fit(
        self,
        examples: Iterable[TrainingExample],
        *,
        epochs: int = 20,
        lr: float = 0.12,
        l2: float = 1e-3,
    ) -> dict[str, float]:
        """Train weights via SGD on binary cross-entropy loss with L2 regularization."""
        dataset = [
            (
                extract_ranker_features(
                    ex.profile_features,
                    ex.session_features,
                    ex.title_features,
                    sources=("genre_affinity",) if ex.profile_features.top_genres else (),
                ),
                1.0 if ex.label else 0.0,
            )
            for ex in examples
        ]
        if not dataset:
            return {"examples": 0.0, "final_loss": 0.0}

        final_loss = 0.0
        n = float(len(dataset))
        for _ in range(max(1, epochs)):
            epoch_loss = 0.0
            for x, y in dataset:
                pred = _sigmoid(sum(w * xi for w, xi in zip(self.weights, x)))
                eps = 1e-7
                p = min(1.0 - eps, max(eps, pred))
                epoch_loss += -(y * math.log(p) + (1.0 - y) * math.log(1.0 - p))
                err = pred - y
                for i in range(len(self.weights)):
                    reg = l2 * self.weights[i] if i > 0 else 0.0
                    self.weights[i] -= lr * (err * x[i] + reg)
            final_loss = epoch_loss / n

        return {"examples": n, "final_loss": round(final_loss, 6)}

    def rank(
        self,
        profile_features: ProfileBatchFeatures | None,
        session_features: OnlineSessionFeatures | None,
        candidates: Iterable[Candidate],
        title_features_map: Mapping[str, TitleBatchFeatures],
        *,
        timeout_ms: float = 55.0,
        simulate_error: str | None = None,
        scorer_hook: Callable[[Candidate, float], float] | None = None,
        clock: Callable[[], float] | None = None,
    ) -> list[ScoredCandidate]:
        """Score and rank candidates within ``timeout_ms``.

        Exposes ``simulate_error`` (``"timeout"`` | ``"error"``) and ``scorer_hook``
        so the serving layer / chaos drills can trip the Stage-2 circuit breaker cleanly.
        """
        if simulate_error == "timeout":
            raise RankerTimeoutError(f"stage-2 ranker exceeded {timeout_ms:.1f} ms budget")
        if simulate_error == "error":
            raise RankerError("stage-2 ranker encountered an injected inference error")

        now_ms = (lambda: (clock or time.perf_counter)() * 1000.0)
        start_ms = now_ms()
        scored: list[ScoredCandidate] = []

        for cand in candidates:
            if (now_ms() - start_ms) > timeout_ms:
                raise RankerTimeoutError(
                    f"stage-2 ranker timed out after {now_ms() - start_ms:.1f} ms (limit {timeout_ms:.1f} ms)"
                )
            tfeat = title_features_map.get(cand.title_id)
            if tfeat is None:
                continue
            vec = extract_ranker_features(
                profile_features,
                session_features,
                tfeat,
                sources=cand.sources,
                co_watch_score=cand.co_watch_score,
            )
            score = self.predict_proba(vec)
            if scorer_hook is not None:
                score = float(scorer_hook(cand, score))
            scored.append(
                ScoredCandidate(
                    title_id=cand.title_id,
                    score=score,
                    sources=frozenset(cand.sources),
                    anchor_title_id=cand.anchor_title_id,
                    fallback_scored=False,
                )
            )

        scored.sort(key=lambda s: (-s.score, s.title_id))
        return scored


def heuristic_fallback_rank(
    candidates: Iterable[Candidate],
    title_features_map: Mapping[str, TitleBatchFeatures],
) -> list[ScoredCandidate]:
    """Deterministic lightweight Stage-1 fallback scoring for degradation tier T2."""
    scored: list[ScoredCandidate] = []
    for cand in candidates:
        tfeat = title_features_map.get(cand.title_id)
        pop = tfeat.popularity_score if tfeat else 0.1
        rec = tfeat.recency_score if tfeat else 0.1
        score = round(0.55 * pop + 0.30 * cand.retrieval_score + 0.15 * rec, 6)
        scored.append(
            ScoredCandidate(
                title_id=cand.title_id,
                score=score,
                sources=frozenset(cand.sources),
                anchor_title_id=cand.anchor_title_id,
                fallback_scored=True,
            )
        )
    scored.sort(key=lambda s: (-s.score, s.title_id))
    return scored
