"""Storage backends for idempotent ingest, watermarks, deletion ledger, and audit logs.

Supports SQLite (including ``sqlite:///:memory:``) out of the box using stdlib
``sqlite3``, plus an optional Postgres adapter when ``psycopg`` or ``psycopg2``
is installed.
"""

from __future__ import annotations

from dataclasses import dataclass
import json
import sqlite3
from typing import Any

from services.ingest.validation import ViewingEvent


_SQLITE_SCHEMA = """
CREATE TABLE IF NOT EXISTS viewing_events (
    event_id TEXT PRIMARY KEY,
    event_type TEXT NOT NULL,
    event_time TEXT NOT NULL,
    event_time_ms INTEGER NOT NULL,
    ingest_time TEXT NOT NULL,
    ingest_time_ms INTEGER NOT NULL,
    profile_id TEXT NOT NULL,
    title_id TEXT NOT NULL,
    region TEXT NOT NULL,
    maturity_rating TEXT NOT NULL,
    session_id TEXT,
    device_type TEXT,
    position_ms INTEGER,
    duration_ms INTEGER,
    completion_ratio REAL,
    rating_value INTEGER,
    client_seq INTEGER,
    source_request_id TEXT,
    partition_key TEXT NOT NULL,
    is_late INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'active'
);

CREATE INDEX IF NOT EXISTS idx_viewing_events_profile
    ON viewing_events (profile_id, event_time_ms);

CREATE TABLE IF NOT EXISTS online_profile_history (
    profile_id TEXT NOT NULL,
    event_id TEXT NOT NULL,
    title_id TEXT NOT NULL,
    event_type TEXT NOT NULL,
    event_time_ms INTEGER NOT NULL,
    rating_value INTEGER,
    position_ms INTEGER,
    completion_ratio REAL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (profile_id, event_id)
);

CREATE TABLE IF NOT EXISTS quarantined_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id TEXT,
    profile_id TEXT,
    partition_key TEXT,
    reason TEXT NOT NULL,
    event_time TEXT,
    ingest_time TEXT,
    watermark_ms INTEGER,
    payload_json TEXT NOT NULL,
    quarantined_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS watermarks (
    scope_key TEXT PRIMARY KEY,
    max_event_time_ms INTEGER NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS deletion_tombstones (
    profile_id TEXT PRIMARY KEY,
    deletion_id TEXT NOT NULL,
    fenced_at TEXT NOT NULL,
    reason TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS deletion_ledger (
    deletion_id TEXT PRIMARY KEY,
    profile_id TEXT NOT NULL,
    jurisdiction TEXT NOT NULL,
    requested_at TEXT NOT NULL,
    fenced_at TEXT NOT NULL,
    online_status TEXT NOT NULL,
    offline_status TEXT NOT NULL,
    status TEXT NOT NULL,
    notes TEXT
);

CREATE TABLE IF NOT EXISTS deletion_audit_log (
    audit_id TEXT PRIMARY KEY,
    deletion_id TEXT NOT NULL,
    profile_id TEXT NOT NULL,
    fence_timestamp TEXT NOT NULL,
    online_status TEXT NOT NULL,
    offline_status TEXT NOT NULL,
    cache_keys_deleted INTEGER NOT NULL,
    online_rows_deleted INTEGER NOT NULL,
    offline_rows_tombstoned INTEGER NOT NULL,
    created_at TEXT NOT NULL,
    details_json TEXT NOT NULL
);
"""


_POSTGRES_SCHEMA = """
CREATE TABLE IF NOT EXISTS viewing_events (
    event_id TEXT PRIMARY KEY,
    event_type TEXT NOT NULL,
    event_time TEXT NOT NULL,
    event_time_ms BIGINT NOT NULL,
    ingest_time TEXT NOT NULL,
    ingest_time_ms BIGINT NOT NULL,
    profile_id TEXT NOT NULL,
    title_id TEXT NOT NULL,
    region TEXT NOT NULL,
    maturity_rating TEXT NOT NULL,
    session_id TEXT,
    device_type TEXT,
    position_ms BIGINT,
    duration_ms BIGINT,
    completion_ratio DOUBLE PRECISION,
    rating_value INTEGER,
    client_seq BIGINT,
    source_request_id TEXT,
    partition_key TEXT NOT NULL,
    is_late BOOLEAN NOT NULL DEFAULT FALSE,
    status TEXT NOT NULL DEFAULT 'active'
);

CREATE INDEX IF NOT EXISTS idx_viewing_events_profile
    ON viewing_events (profile_id, event_time_ms);

CREATE TABLE IF NOT EXISTS online_profile_history (
    profile_id TEXT NOT NULL,
    event_id TEXT NOT NULL,
    title_id TEXT NOT NULL,
    event_type TEXT NOT NULL,
    event_time_ms BIGINT NOT NULL,
    rating_value INTEGER,
    position_ms BIGINT,
    completion_ratio DOUBLE PRECISION,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (profile_id, event_id)
);

CREATE TABLE IF NOT EXISTS quarantined_events (
    id BIGSERIAL PRIMARY KEY,
    event_id TEXT,
    profile_id TEXT,
    partition_key TEXT,
    reason TEXT NOT NULL,
    event_time TEXT,
    ingest_time TEXT,
    watermark_ms BIGINT,
    payload_json TEXT NOT NULL,
    quarantined_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS watermarks (
    scope_key TEXT PRIMARY KEY,
    max_event_time_ms BIGINT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS deletion_tombstones (
    profile_id TEXT PRIMARY KEY,
    deletion_id TEXT NOT NULL,
    fenced_at TEXT NOT NULL,
    reason TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS deletion_ledger (
    deletion_id TEXT PRIMARY KEY,
    profile_id TEXT NOT NULL,
    jurisdiction TEXT NOT NULL,
    requested_at TEXT NOT NULL,
    fenced_at TEXT NOT NULL,
    online_status TEXT NOT NULL,
    offline_status TEXT NOT NULL,
    status TEXT NOT NULL,
    notes TEXT
);

CREATE TABLE IF NOT EXISTS deletion_audit_log (
    audit_id TEXT PRIMARY KEY,
    deletion_id TEXT NOT NULL,
    profile_id TEXT NOT NULL,
    fence_timestamp TEXT NOT NULL,
    online_status TEXT NOT NULL,
    offline_status TEXT NOT NULL,
    cache_keys_deleted INTEGER NOT NULL,
    online_rows_deleted INTEGER NOT NULL,
    offline_rows_tombstoned INTEGER NOT NULL,
    created_at TEXT NOT NULL,
    details_json TEXT NOT NULL
);
"""


def _normalize_sqlite_path(dsn: str) -> str:
    if dsn in (":memory:", "sqlite:///:memory:", "sqlite://"):
        return ":memory:"
    if dsn.startswith("sqlite:///"):
        return dsn[len("sqlite:///") :]
    return dsn


@dataclass(frozen=True)
class WatermarkRow:
    scope_key: str
    max_event_time_ms: int
    updated_at: str


class SQLiteStorage:
    """SQLite storage backend (default local and unit-test store)."""

    placeholder = "?"

    def __init__(self, dsn: str = "sqlite:///:memory:") -> None:
        self.dsn = dsn
        self._conn = sqlite3.connect(_normalize_sqlite_path(dsn))
        self._conn.row_factory = sqlite3.Row
        self.init_schema()

    def init_schema(self) -> None:
        self._conn.executescript(_SQLITE_SCHEMA)
        self._conn.commit()

    def close(self) -> None:
        self._conn.close()

    def _fetchall(self, sql: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
        cur = self._conn.execute(sql, params)
        return [dict(row) for row in cur.fetchall()]

    def _fetchone(self, sql: str, params: tuple[Any, ...] = ()) -> dict[str, Any] | None:
        cur = self._conn.execute(sql, params)
        row = cur.fetchone()
        return dict(row) if row is not None else None

    def event_exists(self, event_id: str) -> bool:
        row = self._fetchone(
            "SELECT 1 AS found FROM viewing_events WHERE event_id = ?", (event_id,)
        )
        return row is not None

    def insert_viewing_event(
        self,
        event: ViewingEvent,
        *,
        partition_key: str,
        is_late: bool,
        updated_at: str,
    ) -> bool:
        """Atomically insert an accepted viewing event and update online history.

        Returns ``True`` if inserted, or ``False`` if ``event_id`` already existed.
        """
        data = event.to_dict()
        with self._conn:
            cur = self._conn.execute(
                """
                INSERT OR IGNORE INTO viewing_events (
                    event_id, event_type, event_time, event_time_ms,
                    ingest_time, ingest_time_ms, profile_id, title_id,
                    region, maturity_rating, session_id, device_type,
                    position_ms, duration_ms, completion_ratio, rating_value,
                    client_seq, source_request_id, partition_key, is_late, status
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'active')
                """,
                (
                    event.event_id,
                    event.event_type,
                    data["event_time"],
                    event.event_time_ms,
                    data["ingest_time"],
                    event.ingest_time_ms,
                    event.profile_id,
                    event.title_id,
                    event.region,
                    event.maturity_rating,
                    event.session_id,
                    event.device_type,
                    event.position_ms,
                    event.duration_ms,
                    event.completion_ratio,
                    event.rating_value,
                    event.client_seq,
                    event.source_request_id,
                    partition_key,
                    1 if is_late else 0,
                ),
            )
            if cur.rowcount == 0:
                return False

            self._conn.execute(
                """
                INSERT OR IGNORE INTO online_profile_history (
                    profile_id, event_id, title_id, event_type, event_time_ms,
                    rating_value, position_ms, completion_ratio, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    event.profile_id,
                    event.event_id,
                    event.title_id,
                    event.event_type,
                    event.event_time_ms,
                    event.rating_value,
                    event.position_ms,
                    event.completion_ratio,
                    updated_at,
                ),
            )
        return True

    def record_quarantined_event(
        self,
        *,
        event_id: str | None,
        profile_id: str | None,
        partition_key: str | None,
        reason: str,
        event_time: str | None,
        ingest_time: str | None,
        watermark_ms: int | None,
        payload: dict[str, Any],
        quarantined_at: str,
    ) -> None:
        with self._conn:
            self._conn.execute(
                """
                INSERT INTO quarantined_events (
                    event_id, profile_id, partition_key, reason,
                    event_time, ingest_time, watermark_ms, payload_json, quarantined_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    event_id,
                    profile_id,
                    partition_key,
                    reason,
                    event_time,
                    ingest_time,
                    watermark_ms,
                    json.dumps(payload, sort_keys=True, default=str),
                    quarantined_at,
                ),
            )

    def get_watermark(self, scope_key: str) -> int | None:
        row = self._fetchone(
            "SELECT max_event_time_ms FROM watermarks WHERE scope_key = ?", (scope_key,)
        )
        return int(row["max_event_time_ms"]) if row is not None else None

    def advance_watermark(self, scope_key: str, event_time_ms: int, updated_at: str) -> int:
        with self._conn:
            current = self.get_watermark(scope_key)
            new_max = event_time_ms if current is None else max(current, event_time_ms)
            self._conn.execute(
                """
                INSERT INTO watermarks (scope_key, max_event_time_ms, updated_at)
                VALUES (?, ?, ?)
                ON CONFLICT(scope_key) DO UPDATE SET
                    max_event_time_ms = MAX(watermarks.max_event_time_ms, excluded.max_event_time_ms),
                    updated_at = excluded.updated_at
                """,
                (scope_key, new_max, updated_at),
            )
        return new_max

    def get_tombstone(self, profile_id: str) -> dict[str, Any] | None:
        return self._fetchone(
            "SELECT profile_id, deletion_id, fenced_at, reason FROM deletion_tombstones WHERE profile_id = ?",
            (profile_id,),
        )

    def write_tombstone_and_ledger(
        self,
        *,
        deletion_id: str,
        profile_id: str,
        jurisdiction: str,
        requested_at: str,
        fenced_at: str,
        reason: str,
    ) -> str:
        """Persist deletion tombstone and initial fenced ledger row FIRST.

        Returns the authoritative ``fenced_at`` timestamp (preserving any
        earlier fence timestamp if the profile was already tombstoned).
        """
        with self._conn:
            existing = self.get_tombstone(profile_id)
            authoritative_fenced_at = existing["fenced_at"] if existing else fenced_at
            if existing is None:
                self._conn.execute(
                    """
                    INSERT INTO deletion_tombstones (profile_id, deletion_id, fenced_at, reason)
                    VALUES (?, ?, ?, ?)
                    """,
                    (profile_id, deletion_id, authoritative_fenced_at, reason),
                )
            self._conn.execute(
                """
                INSERT INTO deletion_ledger (
                    deletion_id, profile_id, jurisdiction, requested_at,
                    fenced_at, online_status, offline_status, status, notes
                ) VALUES (?, ?, ?, ?, ?, 'pending', 'pending', 'fenced', NULL)
                """,
                (deletion_id, profile_id, jurisdiction, requested_at, authoritative_fenced_at),
            )
        return str(authoritative_fenced_at)

    def purge_online_history(self, profile_id: str) -> int:
        with self._conn:
            cur = self._conn.execute(
                "DELETE FROM online_profile_history WHERE profile_id = ?", (profile_id,)
            )
            return int(cur.rowcount)

    def mark_offline_rows_tombstoned(self, profile_id: str) -> int:
        with self._conn:
            cur = self._conn.execute(
                """
                UPDATE viewing_events
                SET status = 'tombstoned',
                    session_id = NULL,
                    device_type = NULL,
                    source_request_id = NULL
                WHERE profile_id = ? AND status != 'tombstoned'
                """,
                (profile_id,),
            )
            return int(cur.rowcount)

    def update_deletion_ledger_status(
        self,
        *,
        deletion_id: str,
        online_status: str,
        offline_status: str,
        status: str,
        notes: str | None = None,
    ) -> None:
        with self._conn:
            self._conn.execute(
                """
                UPDATE deletion_ledger
                SET online_status = ?, offline_status = ?, status = ?, notes = ?
                WHERE deletion_id = ?
                """,
                (online_status, offline_status, status, notes, deletion_id),
            )

    def write_deletion_audit(
        self,
        *,
        audit_id: str,
        deletion_id: str,
        profile_id: str,
        fence_timestamp: str,
        online_status: str,
        offline_status: str,
        cache_keys_deleted: int,
        online_rows_deleted: int,
        offline_rows_tombstoned: int,
        created_at: str,
        details: dict[str, Any],
    ) -> None:
        with self._conn:
            self._conn.execute(
                """
                INSERT INTO deletion_audit_log (
                    audit_id, deletion_id, profile_id, fence_timestamp,
                    online_status, offline_status, cache_keys_deleted,
                    online_rows_deleted, offline_rows_tombstoned, created_at, details_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    audit_id,
                    deletion_id,
                    profile_id,
                    fence_timestamp,
                    online_status,
                    offline_status,
                    cache_keys_deleted,
                    online_rows_deleted,
                    offline_rows_tombstoned,
                    created_at,
                    json.dumps(details, sort_keys=True),
                ),
            )

    def get_viewing_events(self, profile_id: str | None = None) -> list[dict[str, Any]]:
        if profile_id is not None:
            return self._fetchall(
                "SELECT * FROM viewing_events WHERE profile_id = ? ORDER BY event_time_ms, event_id",
                (profile_id,),
            )
        return self._fetchall("SELECT * FROM viewing_events ORDER BY event_time_ms, event_id")

    def get_online_history(self, profile_id: str | None = None) -> list[dict[str, Any]]:
        if profile_id is not None:
            return self._fetchall(
                "SELECT * FROM online_profile_history WHERE profile_id = ? ORDER BY event_time_ms, event_id",
                (profile_id,),
            )
        return self._fetchall(
            "SELECT * FROM online_profile_history ORDER BY event_time_ms, event_id"
        )

    def get_quarantined_events(self, reason: str | None = None) -> list[dict[str, Any]]:
        if reason is not None:
            return self._fetchall(
                "SELECT * FROM quarantined_events WHERE reason = ? ORDER BY id", (reason,)
            )
        return self._fetchall("SELECT * FROM quarantined_events ORDER BY id")

    def get_deletion_ledger(self, profile_id: str | None = None) -> list[dict[str, Any]]:
        if profile_id is not None:
            return self._fetchall(
                "SELECT * FROM deletion_ledger WHERE profile_id = ? ORDER BY requested_at",
                (profile_id,),
            )
        return self._fetchall("SELECT * FROM deletion_ledger ORDER BY requested_at")

    def get_audit_logs(self, profile_id: str | None = None) -> list[dict[str, Any]]:
        if profile_id is not None:
            rows = self._fetchall(
                "SELECT * FROM deletion_audit_log WHERE profile_id = ? ORDER BY created_at",
                (profile_id,),
            )
        else:
            rows = self._fetchall("SELECT * FROM deletion_audit_log ORDER BY created_at")
        for row in rows:
            row["details"] = json.loads(row["details_json"])
        return rows


class PostgresStorage:
    """Optional Postgres storage backend (requires ``psycopg`` or ``psycopg2``)."""

    def __init__(self, dsn: str) -> None:
        self.dsn = dsn
        self._conn = self._connect(dsn)
        self.init_schema()

    @staticmethod
    def _connect(dsn: str) -> Any:
        try:
            import psycopg  # type: ignore[import-not-found]

            return psycopg.connect(dsn)
        except ImportError:
            pass
        try:
            import psycopg2  # type: ignore[import-not-found]

            return psycopg2.connect(dsn)
        except ImportError as exc:
            raise RuntimeError(
                "Postgres driver not installed; install 'psycopg' or 'psycopg2', "
                "or use sqlite:///:memory: for local dev/tests."
            ) from exc

    def init_schema(self) -> None:
        with self._conn.cursor() as cur:
            cur.execute(_POSTGRES_SCHEMA)
        self._conn.commit()

    def close(self) -> None:
        self._conn.close()

    def _fetchall(self, sql: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
        with self._conn.cursor() as cur:
            cur.execute(sql, params)
            cols = [desc[0] for desc in cur.description]
            return [dict(zip(cols, row)) for row in cur.fetchall()]

    def _fetchone(self, sql: str, params: tuple[Any, ...] = ()) -> dict[str, Any] | None:
        rows = self._fetchall(sql, params)
        return rows[0] if rows else None

    def event_exists(self, event_id: str) -> bool:
        return (
            self._fetchone(
                "SELECT 1 AS found FROM viewing_events WHERE event_id = %s", (event_id,)
            )
            is not None
        )

    def insert_viewing_event(
        self,
        event: ViewingEvent,
        *,
        partition_key: str,
        is_late: bool,
        updated_at: str,
    ) -> bool:
        data = event.to_dict()
        with self._conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO viewing_events (
                    event_id, event_type, event_time, event_time_ms,
                    ingest_time, ingest_time_ms, profile_id, title_id,
                    region, maturity_rating, session_id, device_type,
                    position_ms, duration_ms, completion_ratio, rating_value,
                    client_seq, source_request_id, partition_key, is_late, status
                ) VALUES (
                    %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                    %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, 'active'
                )
                ON CONFLICT (event_id) DO NOTHING
                """,
                (
                    event.event_id,
                    event.event_type,
                    data["event_time"],
                    event.event_time_ms,
                    data["ingest_time"],
                    event.ingest_time_ms,
                    event.profile_id,
                    event.title_id,
                    event.region,
                    event.maturity_rating,
                    event.session_id,
                    event.device_type,
                    event.position_ms,
                    event.duration_ms,
                    event.completion_ratio,
                    event.rating_value,
                    event.client_seq,
                    event.source_request_id,
                    partition_key,
                    is_late,
                ),
            )
            if cur.rowcount == 0:
                self._conn.commit()
                return False
            cur.execute(
                """
                INSERT INTO online_profile_history (
                    profile_id, event_id, title_id, event_type, event_time_ms,
                    rating_value, position_ms, completion_ratio, updated_at
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (profile_id, event_id) DO NOTHING
                """,
                (
                    event.profile_id,
                    event.event_id,
                    event.title_id,
                    event.event_type,
                    event.event_time_ms,
                    event.rating_value,
                    event.position_ms,
                    event.completion_ratio,
                    updated_at,
                ),
            )
        self._conn.commit()
        return True

    def record_quarantined_event(
        self,
        *,
        event_id: str | None,
        profile_id: str | None,
        partition_key: str | None,
        reason: str,
        event_time: str | None,
        ingest_time: str | None,
        watermark_ms: int | None,
        payload: dict[str, Any],
        quarantined_at: str,
    ) -> None:
        with self._conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO quarantined_events (
                    event_id, profile_id, partition_key, reason,
                    event_time, ingest_time, watermark_ms, payload_json, quarantined_at
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    event_id,
                    profile_id,
                    partition_key,
                    reason,
                    event_time,
                    ingest_time,
                    watermark_ms,
                    json.dumps(payload, sort_keys=True, default=str),
                    quarantined_at,
                ),
            )
        self._conn.commit()

    def get_watermark(self, scope_key: str) -> int | None:
        row = self._fetchone(
            "SELECT max_event_time_ms FROM watermarks WHERE scope_key = %s", (scope_key,)
        )
        return int(row["max_event_time_ms"]) if row is not None else None

    def advance_watermark(self, scope_key: str, event_time_ms: int, updated_at: str) -> int:
        with self._conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO watermarks (scope_key, max_event_time_ms, updated_at)
                VALUES (%s, %s, %s)
                ON CONFLICT (scope_key) DO UPDATE SET
                    max_event_time_ms = GREATEST(watermarks.max_event_time_ms, EXCLUDED.max_event_time_ms),
                    updated_at = EXCLUDED.updated_at
                RETURNING max_event_time_ms
                """,
                (scope_key, event_time_ms, updated_at),
            )
            new_max = int(cur.fetchone()[0])
        self._conn.commit()
        return new_max

    def get_tombstone(self, profile_id: str) -> dict[str, Any] | None:
        return self._fetchone(
            "SELECT profile_id, deletion_id, fenced_at, reason FROM deletion_tombstones WHERE profile_id = %s",
            (profile_id,),
        )

    def write_tombstone_and_ledger(
        self,
        *,
        deletion_id: str,
        profile_id: str,
        jurisdiction: str,
        requested_at: str,
        fenced_at: str,
        reason: str,
    ) -> str:
        existing = self.get_tombstone(profile_id)
        authoritative_fenced_at = existing["fenced_at"] if existing else fenced_at
        with self._conn.cursor() as cur:
            if existing is None:
                cur.execute(
                    """
                    INSERT INTO deletion_tombstones (profile_id, deletion_id, fenced_at, reason)
                    VALUES (%s, %s, %s, %s)
                    ON CONFLICT (profile_id) DO NOTHING
                    """,
                    (profile_id, deletion_id, authoritative_fenced_at, reason),
                )
            cur.execute(
                """
                INSERT INTO deletion_ledger (
                    deletion_id, profile_id, jurisdiction, requested_at,
                    fenced_at, online_status, offline_status, status, notes
                ) VALUES (%s, %s, %s, %s, %s, 'pending', 'pending', 'fenced', NULL)
                """,
                (deletion_id, profile_id, jurisdiction, requested_at, authoritative_fenced_at),
            )
        self._conn.commit()
        return str(authoritative_fenced_at)

    def purge_online_history(self, profile_id: str) -> int:
        with self._conn.cursor() as cur:
            cur.execute(
                "DELETE FROM online_profile_history WHERE profile_id = %s", (profile_id,)
            )
            deleted = int(cur.rowcount)
        self._conn.commit()
        return deleted

    def mark_offline_rows_tombstoned(self, profile_id: str) -> int:
        with self._conn.cursor() as cur:
            cur.execute(
                """
                UPDATE viewing_events
                SET status = 'tombstoned',
                    session_id = NULL,
                    device_type = NULL,
                    source_request_id = NULL
                WHERE profile_id = %s AND status != 'tombstoned'
                """,
                (profile_id,),
            )
            updated = int(cur.rowcount)
        self._conn.commit()
        return updated

    def update_deletion_ledger_status(
        self,
        *,
        deletion_id: str,
        online_status: str,
        offline_status: str,
        status: str,
        notes: str | None = None,
    ) -> None:
        with self._conn.cursor() as cur:
            cur.execute(
                """
                UPDATE deletion_ledger
                SET online_status = %s, offline_status = %s, status = %s, notes = %s
                WHERE deletion_id = %s
                """,
                (online_status, offline_status, status, notes, deletion_id),
            )
        self._conn.commit()

    def write_deletion_audit(
        self,
        *,
        audit_id: str,
        deletion_id: str,
        profile_id: str,
        fence_timestamp: str,
        online_status: str,
        offline_status: str,
        cache_keys_deleted: int,
        online_rows_deleted: int,
        offline_rows_tombstoned: int,
        created_at: str,
        details: dict[str, Any],
    ) -> None:
        with self._conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO deletion_audit_log (
                    audit_id, deletion_id, profile_id, fence_timestamp,
                    online_status, offline_status, cache_keys_deleted,
                    online_rows_deleted, offline_rows_tombstoned, created_at, details_json
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    audit_id,
                    deletion_id,
                    profile_id,
                    fence_timestamp,
                    online_status,
                    offline_status,
                    cache_keys_deleted,
                    online_rows_deleted,
                    offline_rows_tombstoned,
                    created_at,
                    json.dumps(details, sort_keys=True),
                ),
            )
        self._conn.commit()

    def get_viewing_events(self, profile_id: str | None = None) -> list[dict[str, Any]]:
        if profile_id is not None:
            return self._fetchall(
                "SELECT * FROM viewing_events WHERE profile_id = %s ORDER BY event_time_ms, event_id",
                (profile_id,),
            )
        return self._fetchall("SELECT * FROM viewing_events ORDER BY event_time_ms, event_id")

    def get_online_history(self, profile_id: str | None = None) -> list[dict[str, Any]]:
        if profile_id is not None:
            return self._fetchall(
                "SELECT * FROM online_profile_history WHERE profile_id = %s ORDER BY event_time_ms, event_id",
                (profile_id,),
            )
        return self._fetchall(
            "SELECT * FROM online_profile_history ORDER BY event_time_ms, event_id"
        )

    def get_quarantined_events(self, reason: str | None = None) -> list[dict[str, Any]]:
        if reason is not None:
            return self._fetchall(
                "SELECT * FROM quarantined_events WHERE reason = %s ORDER BY id", (reason,)
            )
        return self._fetchall("SELECT * FROM quarantined_events ORDER BY id")

    def get_deletion_ledger(self, profile_id: str | None = None) -> list[dict[str, Any]]:
        if profile_id is not None:
            return self._fetchall(
                "SELECT * FROM deletion_ledger WHERE profile_id = %s ORDER BY requested_at",
                (profile_id,),
            )
        return self._fetchall("SELECT * FROM deletion_ledger ORDER BY requested_at")

    def get_audit_logs(self, profile_id: str | None = None) -> list[dict[str, Any]]:
        if profile_id is not None:
            rows = self._fetchall(
                "SELECT * FROM deletion_audit_log WHERE profile_id = %s ORDER BY created_at",
                (profile_id,),
            )
        else:
            rows = self._fetchall("SELECT * FROM deletion_audit_log ORDER BY created_at")
        for row in rows:
            row["details"] = json.loads(row["details_json"])
        return rows


StorageBackend = SQLiteStorage | PostgresStorage


def create_storage(dsn: str = "sqlite:///:memory:") -> StorageBackend:
    """Create a storage backend from a DSN (SQLite default, Postgres optional)."""
    if dsn.startswith("postgresql://") or dsn.startswith("postgres://"):
        return PostgresStorage(dsn)
    return SQLiteStorage(dsn)
