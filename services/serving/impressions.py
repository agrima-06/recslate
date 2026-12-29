"""Row-level impression event emitter matching schemas/events/impression_event.json."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime, timezone
import json
from pathlib import Path
from typing import Any

from services.ingest.validation import format_utc_timestamp

_VALID_CACHE_STATUSES = frozenset({"hit", "miss", "stale_hit", "bypass", "unavailable", None})


class ImpressionStore:
    """Collects validated row-level impression events for Phase 5 offline evaluation."""

    def __init__(self, *, jsonl_path: Path | str | None = None) -> None:
        self._events: list[dict[str, Any]] = []
        self._jsonl_path = Path(jsonl_path) if jsonl_path is not None else None

    def emit(self, event: Mapping[str, Any]) -> dict[str, Any]:
        """Validate and persist a single row-level impression event."""
        record = {
            "request_id": str(event["request_id"]),
            "profile_id": str(event["profile_id"]),
            "row_id": str(event["row_id"]),
            "row_index": int(event["row_index"]),
            "title_ids": [str(tid) for tid in event["title_ids"]],
            "model_version": str(event["model_version"]),
            "is_fallback": bool(event["is_fallback"]),
            "event_time": str(event["event_time"]),
            "fallback_reason": event.get("fallback_reason"),
            "cache_status": event.get("cache_status"),
        }
        if record["row_index"] < 0:
            raise ValueError("row_index must be >= 0")
        if not record["title_ids"]:
            raise ValueError("title_ids must be non-empty")
        if record["cache_status"] not in _VALID_CACHE_STATUSES:
            raise ValueError(f"invalid cache_status: {record['cache_status']!r}")

        self._events.append(record)
        if self._jsonl_path is not None:
            self._jsonl_path.parent.mkdir(parents=True, exist_ok=True)
            with self._jsonl_path.open("a", encoding="utf-8") as fh:
                fh.write(json.dumps(record, separators=(",", ":")) + "\n")
        return record

    def emit_from_response(
        self,
        profile_id: str,
        response: Mapping[str, Any],
        *,
        event_time: datetime | None = None,
    ) -> list[dict[str, Any]]:
        """Emit one impression_event per rendered row in a HomepageResponse payload."""
        meta = response["metadata"]
        request_id = str(meta["request_id"])
        model_version = str(meta["model_version"])
        cache_status = meta.get("cache_status")
        response_fallback = bool(meta.get("fallback", False))
        fallback_reason = meta.get("fallback_reason")
        ts = format_utc_timestamp(event_time or datetime.now(timezone.utc))

        emitted: list[dict[str, Any]] = []
        for row in response.get("rows", []):
            if not row.get("title_ids"):
                continue
            is_row_fallback = bool(row.get("is_fallback", False) or response_fallback)
            emitted.append(
                self.emit(
                    {
                        "request_id": request_id,
                        "profile_id": profile_id,
                        "row_id": row["row_id"],
                        "row_index": row["row_index"],
                        "title_ids": row["title_ids"],
                        "model_version": model_version,
                        "is_fallback": is_row_fallback,
                        "event_time": ts,
                        "fallback_reason": fallback_reason if is_row_fallback else None,
                        "cache_status": cache_status,
                    }
                )
            )
        return emitted

    def all(self) -> list[dict[str, Any]]:
        return list(self._events)

    def filter_by_request(self, request_id: str) -> list[dict[str, Any]]:
        return [e for e in self._events if e["request_id"] == request_id]

    def filter_by_profile(self, profile_id: str) -> list[dict[str, Any]]:
        return [e for e in self._events if e["profile_id"] == profile_id]

    def clear(self) -> None:
        self._events.clear()
