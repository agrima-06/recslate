"""Ingestion, validation, watermark tracking, and GDPR/CCPA deletion cascade."""

from services.ingest.cache import (
    CacheClient,
    InMemoryFakeCache,
    RedisCacheAdapter,
    deletion_fence_key,
    homepage_cache_patterns,
)
from services.ingest.deletion import DeletionAuditRecord, ProfileDeletionService
from services.ingest.pipeline import (
    IngestMetrics,
    IngestResult,
    ViewingEventIngestor,
    compute_partition_key,
)
from services.ingest.storage import (
    PostgresStorage,
    SQLiteStorage,
    StorageBackend,
    create_storage,
)
from services.ingest.validation import (
    EVENT_TYPES,
    ValidationError,
    ViewingEvent,
    format_utc_timestamp,
    parse_utc_timestamp,
    validate_viewing_event,
)

__all__ = [
    "CacheClient",
    "DeletionAuditRecord",
    "EVENT_TYPES",
    "InMemoryFakeCache",
    "IngestMetrics",
    "IngestResult",
    "PostgresStorage",
    "ProfileDeletionService",
    "RedisCacheAdapter",
    "SQLiteStorage",
    "StorageBackend",
    "ValidationError",
    "ViewingEvent",
    "ViewingEventIngestor",
    "compute_partition_key",
    "create_storage",
    "deletion_fence_key",
    "format_utc_timestamp",
    "homepage_cache_patterns",
    "parse_utc_timestamp",
    "validate_viewing_event",
]
