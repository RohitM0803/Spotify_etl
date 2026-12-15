"""Transactional PostgreSQL Silver loading and run reconciliation."""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from uuid import UUID

import psycopg

LOGGER = logging.getLogger(__name__)
SCHEMA_SQL = Path(__file__).resolve().parents[2] / "sql" / "001_create_silver.sql"


class WarehouseError(RuntimeError):
    """Raised when Silver loading or reconciliation fails."""


@dataclass(frozen=True)
class LoadSummary:
    inserted_count: int
    valid_count: int
    rejected_count: int
    source_count: int


def _as_uuid(value: str) -> UUID:
    try:
        return UUID(value)
    except (ValueError, TypeError, AttributeError) as exc:
        raise ValueError("run_id must be a UUID") from exc


def _apply_schema(cursor: Any) -> None:
    try:
        statements = SCHEMA_SQL.read_text(encoding="utf-8").split(";")
    except OSError as exc:
        raise WarehouseError(f"Cannot read Silver schema file: {SCHEMA_SQL}") from exc
    for statement in statements:
        if statement.strip():
            cursor.execute(statement)


def get_max_loaded_played_at(dsn: str) -> datetime | None:
    """Return the latest successfully committed Silver event timestamp."""
    try:
        with psycopg.connect(dsn, connect_timeout=10) as connection:
            with connection.cursor() as cursor:
                _apply_schema(cursor)
                cursor.execute("SELECT MAX(played_at) FROM silver.plays")
                result = cursor.fetchone()
                return result[0] if result else None
    except psycopg.Error as exc:
        LOGGER.error("Unable to read Silver watermark (%s)", type(exc).__name__)
        raise WarehouseError("Unable to read the Silver watermark") from exc


def clear_silver_for_rebuild(*, dsn: str) -> None:
    """Explicitly clear Silver tables before a confirmed Bronze rebuild."""
    try:
        with psycopg.connect(dsn, connect_timeout=10) as connection:
            with connection.cursor() as cursor:
                _apply_schema(cursor)
                cursor.execute("TRUNCATE TABLE silver.plays, silver.ingestion_audit")
        LOGGER.warning("Silver tables were truncated for a confirmed Bronze rebuild")
    except psycopg.Error as exc:
        LOGGER.error("Silver rebuild reset failed (%s)", type(exc).__name__)
        raise WarehouseError("Could not reset Silver tables for rebuild") from exc


def load_silver(
    *,
    dsn: str,
    run_id: str,
    watermark: datetime,
    valid_records: list[dict[str, Any]],
    rejected_count: int,
    source_count: int,
    started_at: datetime | None = None,
) -> LoadSummary:
    """Upsert one transformed batch and its audit row in one transaction."""
    identifier = _as_uuid(run_id)
    if watermark.tzinfo is None or watermark.utcoffset() is None:
        raise ValueError("watermark must be timezone-aware")
    if rejected_count < 0 or source_count < 0:
        raise ValueError("record counts cannot be negative")
    valid_count = len(valid_records)
    if source_count != valid_count + rejected_count:
        raise ValueError("source_count must equal valid_count + rejected_count")
    started = started_at or datetime.now(timezone.utc)
    if started.tzinfo is None or started.utcoffset() is None:
        raise ValueError("started_at must be timezone-aware")

    insert_sql = """
        INSERT INTO silver.plays (
            played_at, track_id, track_name, album_id, album_name, duration_ms,
            artist_ids, artist_names, context_type, context_uri, source_run_id
        ) VALUES (
            %s::timestamptz, %s, %s, %s, %s, %s,
            %s::jsonb, %s::jsonb, %s, %s, %s::uuid
        )
        ON CONFLICT (played_at, track_id) DO NOTHING
    """
    try:
        with psycopg.connect(dsn, connect_timeout=10) as connection:
            with connection.cursor() as cursor:
                _apply_schema(cursor)
                for record in valid_records:
                    cursor.execute(
                        insert_sql,
                        (
                            record["played_at"], record["track_id"], record["track_name"],
                            record.get("album_id"), record.get("album_name"),
                            record.get("duration_ms"), json.dumps(record.get("artist_ids", [])),
                            json.dumps(record.get("artist_names", [])),
                            record.get("context_type"), record.get("context_uri"), str(identifier),
                        ),
                    )
                cursor.execute(
                    "SELECT COUNT(*) FROM silver.plays WHERE source_run_id = %s",
                    (identifier,),
                )
                inserted_row = cursor.fetchone()
                inserted_count = int(inserted_row[0]) if inserted_row else 0
                cursor.execute(
                    """
                    INSERT INTO silver.ingestion_audit (
                        run_id, watermark, source_count, valid_count, rejected_count,
                        inserted_count, status, started_at
                    ) VALUES (%s, %s, %s, %s, %s, %s, 'loaded', %s)
                    ON CONFLICT (run_id) DO UPDATE SET
                        watermark = EXCLUDED.watermark,
                        source_count = EXCLUDED.source_count,
                        valid_count = EXCLUDED.valid_count,
                        rejected_count = EXCLUDED.rejected_count,
                        inserted_count = EXCLUDED.inserted_count,
                        status = CASE
                            WHEN silver.ingestion_audit.status = 'succeeded' THEN 'succeeded'
                            ELSE 'loaded'
                        END,
                        started_at = LEAST(silver.ingestion_audit.started_at, EXCLUDED.started_at)
                    """,
                    (
                        identifier, watermark.astimezone(timezone.utc), source_count,
                        valid_count, rejected_count, inserted_count,
                        started.astimezone(timezone.utc),
                    ),
                )
        LOGGER.info(
            "Silver load run %s: %d new, %d valid, %d rejected",
            identifier, inserted_count, valid_count, rejected_count,
        )
        return LoadSummary(inserted_count, valid_count, rejected_count, source_count)
    except psycopg.Error as exc:
        LOGGER.error("Silver transaction failed (%s)", type(exc).__name__)
        raise WarehouseError("Silver load transaction failed and was rolled back") from exc


def reconcile_success(*, dsn: str, run_id: str) -> LoadSummary:
    """Verify persisted counts and mark the run successful after downstream work."""
    identifier = _as_uuid(run_id)
    try:
        with psycopg.connect(dsn, connect_timeout=10) as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    SELECT source_count, valid_count, rejected_count, inserted_count, status
                    FROM silver.ingestion_audit WHERE run_id = %s
                    """,
                    (identifier,),
                )
                row = cursor.fetchone()
                if row is None:
                    raise WarehouseError("No audit row exists for this run")
                source_count, valid_count, rejected_count, inserted_count, status = row
                cursor.execute(
                    "SELECT COUNT(*) FROM silver.plays WHERE source_run_id = %s",
                    (identifier,),
                )
                persisted = int(cursor.fetchone()[0])
                if source_count != valid_count + rejected_count:
                    raise WarehouseError("Source reconciliation failed")
                if inserted_count > valid_count or persisted != inserted_count:
                    raise WarehouseError("Silver insert reconciliation failed")
                if status == "failed":
                    raise WarehouseError("This run is marked failed and cannot be reconciled")
                cursor.execute(
                    """
                    UPDATE silver.ingestion_audit
                    SET status = 'succeeded', finished_at = %s
                    WHERE run_id = %s
                    """,
                    (datetime.now(timezone.utc), identifier),
                )
        return LoadSummary(inserted_count, valid_count, rejected_count, source_count)
    except WarehouseError:
        raise
    except psycopg.Error as exc:
        LOGGER.error("Reconciliation failed (%s)", type(exc).__name__)
        raise WarehouseError("Run reconciliation failed") from exc


def record_failure(*, dsn: str, run_id: str, failure_type: str) -> None:
    """Record a failed run without storing exception text or credentials."""
    identifier = _as_uuid(run_id)
    safe_type = "".join(character for character in failure_type if character.isalnum() or character in "_.")[:100]
    with psycopg.connect(dsn, connect_timeout=10) as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                INSERT INTO silver.ingestion_audit (
                    run_id, watermark, source_count, valid_count, rejected_count,
                    inserted_count, status, started_at, finished_at, failure_type
                ) VALUES (
                    %s, now(), 0, 0, 0, 0, 'failed', now(), now(), %s
                )
                ON CONFLICT (run_id) DO UPDATE SET
                    status = CASE
                        WHEN silver.ingestion_audit.status = 'succeeded' THEN 'succeeded'
                        ELSE 'failed'
                    END,
                    finished_at = now(),
                    failure_type = EXCLUDED.failure_type
                """,
                (identifier, safe_type or "UnknownError"),
            )
