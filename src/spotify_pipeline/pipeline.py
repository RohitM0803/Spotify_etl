"""Small orchestration functions shared by Airflow and local tooling."""

from __future__ import annotations

import json
import logging
import os
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlparse
from uuid import NAMESPACE_URL, uuid5

import boto3

from spotify_pipeline.auth import TokenStore, get_access_token
from spotify_pipeline.bronze import S3BronzeStore
from spotify_pipeline.config import Settings
from spotify_pipeline.extraction import RecentlyPlayedClient, extraction_watermark
from spotify_pipeline.transform import transform_raw_pages
from spotify_pipeline.warehouse import (
    clear_silver_for_rebuild,
    get_max_loaded_played_at,
    load_silver,
    reconcile_success,
    record_failure,
)

LOGGER = logging.getLogger(__name__)
PROJECT_ROOT = Path(__file__).resolve().parents[2]


def airflow_run_uuid(dag_id: str, airflow_run_id: str, try_number: int = 1) -> str:
    """Map one Airflow extraction attempt to a stable UUID usable as a DB key."""
    return str(uuid5(NAMESPACE_URL, f"spotify-pipeline:{dag_id}:{airflow_run_id}:try:{try_number}"))


def make_store(settings: Settings) -> S3BronzeStore:
    settings.require_s3()
    session = boto3.Session(region_name=settings.aws_region)
    return S3BronzeStore(client=session.client("s3"), bucket=settings.s3_bucket)


def refresh_auth(settings: Settings) -> None:
    """Ensure a usable token exists without returning or logging its value."""
    settings.require_spotify()
    get_access_token(
        client_id=settings.spotify_client_id,
        store=TokenStore(settings.spotify_token_file),
    )


def extract_to_bronze(*, settings: Settings, run_id: str) -> dict[str, Any]:
    """Derive a safe overlap watermark, fetch API pages, and commit raw Bronze."""
    settings.require_spotify()
    settings.require_warehouse()
    token = get_access_token(
        client_id=settings.spotify_client_id,
        store=TokenStore(settings.spotify_token_file),
    )
    latest_loaded = get_max_loaded_played_at(settings.warehouse_dsn)
    watermark = extraction_watermark(
        latest_loaded,
        lookback_minutes=settings.watermark_lookback_minutes,
        initial_lookback_hours=settings.initial_lookback_hours,
    )
    pages = RecentlyPlayedClient(
        access_token=token, max_pages=settings.max_api_pages
    ).fetch_since(watermark)
    ingested_at = datetime.now(timezone.utc)
    run = make_store(settings).write_raw_run(
        pages=pages, watermark=watermark, run_id=run_id, ingested_at=ingested_at
    )
    return {
        "run_id": run.run_id,
        "raw_manifest_key": run.manifest_key,
        "watermark": watermark.isoformat(),
        "ingested_at": ingested_at.isoformat(),
        "source_count": run.item_count,
    }


def transform_bronze(*, settings: Settings, extraction: dict[str, Any]) -> dict[str, Any]:
    """Read a raw manifest, validate pages, and write valid/rejected outputs."""
    store = make_store(settings)
    try:
        manifest = json.loads(store.read_bytes(extraction["raw_manifest_key"]))
        if manifest["run_id"] != extraction["run_id"]:
            raise ValueError("Raw manifest run_id does not match extraction metadata")
        raw_pages = [store.read_bytes(key) for key in manifest["raw_object_keys"]]
    except (KeyError, TypeError, json.JSONDecodeError) as exc:
        raise ValueError("Raw manifest is malformed") from exc
    result = transform_raw_pages(raw_pages)
    objects = store.write_transform_results(
        run_id=extraction["run_id"],
        ingested_at=datetime.fromisoformat(extraction["ingested_at"]),
        valid_records=result.valid_records,
        rejected_records=result.rejected_records,
    )
    return {
        "run_id": extraction["run_id"],
        "raw_manifest_key": extraction["raw_manifest_key"],
        "transform_manifest_key": objects.manifest_key,
        "watermark": extraction["watermark"],
        "ingested_at": extraction["ingested_at"],
        "source_count": result.source_count,
        "valid_count": len(result.valid_records),
        "rejected_count": len(result.rejected_records),
    }


def load_silver_stage(*, settings: Settings, transformed: dict[str, Any]) -> dict[str, int | str]:
    """Load validated records from S3 and commit Silver plus audit atomically."""
    settings.require_warehouse()
    store = make_store(settings)
    try:
        manifest = json.loads(store.read_bytes(transformed["transform_manifest_key"]))
        if manifest["run_id"] != transformed["run_id"]:
            raise ValueError("Transform manifest run_id does not match task metadata")
        valid_records = json.loads(store.read_bytes(manifest["valid_key"]))
    except (KeyError, TypeError, json.JSONDecodeError) as exc:
        raise ValueError("Transform manifest is malformed") from exc
    if not isinstance(valid_records, list):
        raise ValueError("Staged valid records must be a JSON array")
    summary = load_silver(
        dsn=settings.warehouse_dsn,
        run_id=transformed["run_id"],
        watermark=datetime.fromisoformat(transformed["watermark"]),
        valid_records=valid_records,
        rejected_count=int(transformed["rejected_count"]),
        source_count=int(transformed["source_count"]),
        started_at=datetime.fromisoformat(transformed["ingested_at"]),
    )
    return {
        "run_id": transformed["run_id"],
        "inserted_count": summary.inserted_count,
        "valid_count": summary.valid_count,
        "rejected_count": summary.rejected_count,
        "source_count": summary.source_count,
    }


def _dbt_environment(dsn: str) -> dict[str, str]:
    parsed = urlparse(dsn)
    if parsed.scheme not in {"postgres", "postgresql"} or not parsed.hostname:
        raise ValueError("WAREHOUSE_DATABASE_URL must be a PostgreSQL URL")
    return {
        "DBT_WAREHOUSE_HOST": parsed.hostname,
        "DBT_WAREHOUSE_PORT": str(parsed.port or 5432),
        "DBT_WAREHOUSE_USER": unquote(parsed.username or ""),
        "DBT_WAREHOUSE_PASSWORD": unquote(parsed.password or ""),
        "DBT_WAREHOUSE_DATABASE": unquote(parsed.path.lstrip("/")),
        "DBT_WAREHOUSE_SCHEMA": "gold",
    }


def build_gold(*, settings: Settings) -> None:
    """Run dbt tests and models using the configured warehouse connection."""
    settings.require_warehouse()
    project_dir = Path(os.getenv("DBT_PROJECT_DIR", str(PROJECT_ROOT / "dbt")))
    profiles_dir = project_dir / "profiles"
    if not project_dir.is_dir():
        raise FileNotFoundError(f"dbt project directory not found: {project_dir}")
    child_env = os.environ.copy()
    child_env.pop("WAREHOUSE_DATABASE_URL", None)
    child_env.pop("AIRFLOW__CORE__FERNET_KEY", None)
    child_env.update(_dbt_environment(settings.warehouse_dsn))
    dbt_executable = os.getenv("DBT_EXECUTABLE")
    command = (
        [dbt_executable, "build"]
        if dbt_executable
        else [sys.executable, "-m", "dbt", "build"]
    ) + ["--project-dir", str(project_dir), "--profiles-dir", str(profiles_dir)]
    LOGGER.info("Starting dbt build")
    try:
        subprocess.run(command, check=True, timeout=900, env=child_env)
    except subprocess.TimeoutExpired as exc:
        raise RuntimeError("dbt build exceeded the 15-minute task limit") from exc


def reconcile_pipeline_run(*, settings: Settings, run_id: str) -> dict[str, int | str]:
    """Verify persisted pipeline counts and mark the run successful."""
    settings.require_warehouse()
    summary = reconcile_success(dsn=settings.warehouse_dsn, run_id=run_id)
    return {
        "run_id": run_id,
        "source_count": summary.source_count,
        "valid_count": summary.valid_count,
        "rejected_count": summary.rejected_count,
        "inserted_count": summary.inserted_count,
    }


def record_pipeline_failure(*, settings: Settings, run_id: str, failure_type: str) -> None:
    """Best-effort failure audit; don't replace the Airflow task's real error."""
    if not settings.warehouse_dsn:
        LOGGER.error("Failure audit skipped because warehouse configuration is absent")
        return
    try:
        record_failure(dsn=settings.warehouse_dsn, run_id=run_id, failure_type=failure_type)
    except Exception as exc:
        LOGGER.error("Could not write failure audit (%s)", type(exc).__name__)


def rebuild_silver_from_bronze(*, settings: Settings, confirm_truncate: bool) -> dict[str, int]:
    """Replay all committed raw manifests; truncate Silver only after explicit confirmation."""
    if not confirm_truncate:
        raise ValueError("Pass confirm_truncate=True to rebuild and replace Silver data")
    settings.require_s3()
    settings.require_warehouse()
    store = make_store(settings)
    replay_batches: list[tuple[dict[str, Any], list[dict[str, Any]], int]] = []
    manifests = store.list_raw_manifests()
    if not manifests:
        raise ValueError("No committed Bronze manifests were found; Silver was not changed")

    # Validate every raw manifest and stage its derived records before clearing Silver.
    for key in manifests:
        manifest = json.loads(store.read_bytes(key))
        run_id = manifest.get("run_id")
        if not run_id or not isinstance(manifest.get("raw_object_keys"), list):
            raise ValueError(f"Malformed Bronze manifest: {key}")
        raw_pages = [store.read_bytes(page_key) for page_key in manifest["raw_object_keys"]]
        result = transform_raw_pages(raw_pages)
        ingested_at = datetime.fromisoformat(manifest["ingested_at"])
        staged = store.write_transform_results(
            run_id=run_id,
            ingested_at=ingested_at,
            valid_records=result.valid_records,
            rejected_records=result.rejected_records,
        )
        stage_manifest = {
            "run_id": run_id,
            "manifest_key": staged.manifest_key,
            "watermark": manifest["extraction_watermark"],
            "ingested_at": ingested_at.isoformat(),
            "source_count": result.source_count,
            "valid_count": len(result.valid_records),
            "rejected_count": len(result.rejected_records),
        }
        replay_batches.append((stage_manifest, result.valid_records, result.source_count))

    clear_silver_for_rebuild(dsn=settings.warehouse_dsn)
    total_source = total_valid = total_rejected = 0
    for stage_manifest, valid_records, source_count in replay_batches:
        summary = load_silver(
            dsn=settings.warehouse_dsn,
            run_id=stage_manifest["run_id"],
            watermark=datetime.fromisoformat(stage_manifest["watermark"]),
            valid_records=valid_records,
            rejected_count=stage_manifest["rejected_count"],
            source_count=source_count,
            started_at=datetime.fromisoformat(stage_manifest["ingested_at"]),
        )
        reconcile_success(dsn=settings.warehouse_dsn, run_id=stage_manifest["run_id"])
        total_source += summary.source_count
        total_valid += summary.valid_count
        total_rejected += summary.rejected_count
    return {
        "manifest_count": len(replay_batches),
        "source_count": total_source,
        "valid_count": total_valid,
        "rejected_count": total_rejected,
    }
