"""Validation for viewing events against the Phase 1 contract."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
import re
from typing import Any

EVENT_TYPES = frozenset({"play", "pause", "completion", "rating"})

REQUIRED_FIELDS = frozenset(
    {
        "event_id",
        "event_type",
        "event_time",
        "ingest_time",
        "profile_id",
        "title_id",
        "region",
        "maturity_rating",
    }
)

OPTIONAL_FIELDS = frozenset(
    {
        "session_id",
        "device_type",
        "position_ms",
        "duration_ms",
        "completion_ratio",
        "rating_value",
        "client_seq",
        "source_request_id",
    }
)

ALLOWED_FIELDS = REQUIRED_FIELDS | OPTIONAL_FIELDS

_REGION_RE = re.compile(r"^[A-Z]{2}$")


class ValidationError(ValueError):
    """Raised when a viewing event violates the Phase 1 schema contract."""

    def __init__(self, errors: list[str]) -> None:
        self.errors = list(errors)
        super().__init__("; ".join(self.errors))


@dataclass(frozen=True)
class ViewingEvent:
    """Validated viewing interaction event."""

    event_id: str
    event_type: str
    event_time: datetime
    ingest_time: datetime
    profile_id: str
    title_id: str
    region: str
    maturity_rating: str
    session_id: str | None = None
    device_type: str | None = None
    position_ms: int | None = None
    duration_ms: int | None = None
    completion_ratio: float | None = None
    rating_value: int | None = None
    client_seq: int | None = None
    source_request_id: str | None = None

    @property
    def event_time_ms(self) -> int:
        return int(round(self.event_time.timestamp() * 1000))

    @property
    def ingest_time_ms(self) -> int:
        return int(round(self.ingest_time.timestamp() * 1000))

    def to_dict(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "event_type": self.event_type,
            "event_time": format_utc_timestamp(self.event_time),
            "ingest_time": format_utc_timestamp(self.ingest_time),
            "profile_id": self.profile_id,
            "title_id": self.title_id,
            "region": self.region,
            "maturity_rating": self.maturity_rating,
            "session_id": self.session_id,
            "device_type": self.device_type,
            "position_ms": self.position_ms,
            "duration_ms": self.duration_ms,
            "completion_ratio": self.completion_ratio,
            "rating_value": self.rating_value,
            "client_seq": self.client_seq,
            "source_request_id": self.source_request_id,
        }


def get_json_schema_path() -> Path:
    """Return the path to the Phase 1 viewing event JSON Schema."""
    return Path(__file__).resolve().parents[2] / "schemas" / "events" / "viewing_event.json"


def format_utc_timestamp(dt: datetime) -> str:
    """Format a datetime as RFC 3339 UTC string with millisecond precision."""
    utc_dt = dt.astimezone(timezone.utc) if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    return utc_dt.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def parse_utc_timestamp(value: Any, field_name: str) -> datetime:
    """Parse an RFC 3339 / ISO-8601 timestamp string with explicit timezone."""
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{field_name} must be a non-empty ISO-8601 date-time string")
    raw = value.strip()
    if raw.endswith("Z"):
        raw = raw[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(raw)
    except ValueError as exc:
        raise ValueError(f"{field_name} is not a valid ISO-8601 date-time: {value!r}") from exc
    if dt.tzinfo is None:
        raise ValueError(f"{field_name} must include timezone info (e.g., trailing 'Z')")
    return dt.astimezone(timezone.utc)


def _is_strict_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _is_strict_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def validate_viewing_event(payload: dict[str, Any]) -> ViewingEvent:
    """Validate a raw dictionary against the Phase 1 viewing_event contract.

    Enforces all required fields, disallowed extra properties, timestamp formats,
    numeric bounds, and the conditional rule:
    ``event_type == "rating"`` requires integer ``rating_value`` in ``1..5``,
    while non-rating events must omit ``rating_value`` or set it to ``None``.
    """
    if not isinstance(payload, dict):
        raise ValidationError(["event payload must be a JSON object/dict"])

    errors: list[str] = []

    extra_keys = sorted(set(payload.keys()) - ALLOWED_FIELDS)
    if extra_keys:
        errors.append(f"unexpected fields not allowed by schema: {', '.join(extra_keys)}")

    missing_keys = sorted(REQUIRED_FIELDS - set(payload.keys()))
    if missing_keys:
        errors.append(f"missing required fields: {', '.join(missing_keys)}")

    # Required non-empty strings
    for key in ("event_id", "profile_id", "title_id", "maturity_rating"):
        if key in payload:
            val = payload[key]
            if not isinstance(val, str) or not val.strip():
                errors.append(f"{key} must be a non-empty string")

    event_type = payload.get("event_type")
    if "event_type" in payload:
        if not isinstance(event_type, str) or event_type not in EVENT_TYPES:
            errors.append(f"event_type must be one of {sorted(EVENT_TYPES)}")

    region = payload.get("region")
    if "region" in payload:
        if not isinstance(region, str) or not _REGION_RE.match(region):
            errors.append("region must be a 2-letter uppercase ISO 3166-1 alpha-2 code")

    event_time: datetime | None = None
    if "event_time" in payload:
        try:
            event_time = parse_utc_timestamp(payload["event_time"], "event_time")
        except ValueError as exc:
            errors.append(str(exc))

    ingest_time: datetime | None = None
    if "ingest_time" in payload:
        try:
            ingest_time = parse_utc_timestamp(payload["ingest_time"], "ingest_time")
        except ValueError as exc:
            errors.append(str(exc))

    # Optional non-empty strings
    for key in ("session_id", "device_type", "source_request_id"):
        val = payload.get(key)
        if val is not None and (not isinstance(val, str) or not val.strip()):
            errors.append(f"{key} must be a non-empty string or null")

    # Optional integer bounds
    position_ms = payload.get("position_ms")
    if position_ms is not None and (not _is_strict_int(position_ms) or position_ms < 0):
        errors.append("position_ms must be an integer >= 0 or null")

    duration_ms = payload.get("duration_ms")
    if duration_ms is not None and (not _is_strict_int(duration_ms) or duration_ms < 1):
        errors.append("duration_ms must be an integer >= 1 or null")

    client_seq = payload.get("client_seq")
    if client_seq is not None and (not _is_strict_int(client_seq) or client_seq < 0):
        errors.append("client_seq must be an integer >= 0 or null")

    # Optional float ratio
    completion_ratio = payload.get("completion_ratio")
    if completion_ratio is not None:
        if not _is_strict_number(completion_ratio) or not (0.0 <= float(completion_ratio) <= 1.0):
            errors.append("completion_ratio must be a number between 0.0 and 1.0 or null")

    # Conditional rating_value rule
    rating_value = payload.get("rating_value")
    if event_type == "rating":
        if "rating_value" not in payload or rating_value is None:
            errors.append("rating_value is required when event_type == 'rating'")
        elif not _is_strict_int(rating_value) or not (1 <= rating_value <= 5):
            errors.append("rating_value must be an integer in 1..5 when event_type == 'rating'")
    elif event_type in EVENT_TYPES:
        if rating_value is not None:
            errors.append("rating_value must be null or omitted when event_type != 'rating'")
    elif rating_value is not None:
        if not _is_strict_int(rating_value) or not (1 <= rating_value <= 5):
            errors.append("rating_value must be an integer in 1..5 or null")

    if errors:
        raise ValidationError(errors)

    assert event_time is not None and ingest_time is not None
    return ViewingEvent(
        event_id=payload["event_id"],
        event_type=payload["event_type"],
        event_time=event_time,
        ingest_time=ingest_time,
        profile_id=payload["profile_id"],
        title_id=payload["title_id"],
        region=payload["region"],
        maturity_rating=payload["maturity_rating"],
        session_id=payload.get("session_id"),
        device_type=payload.get("device_type"),
        position_ms=position_ms,
        duration_ms=duration_ms,
        completion_ratio=float(completion_ratio) if completion_ratio is not None else None,
        rating_value=rating_value,
        client_seq=client_seq,
        source_request_id=payload.get("source_request_id"),
    )
