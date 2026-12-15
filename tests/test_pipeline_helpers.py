from spotify_pipeline.config import Settings
from spotify_pipeline.pipeline import airflow_run_uuid, rebuild_silver_from_bronze
from pathlib import Path


def test_airflow_extraction_attempts_get_stable_distinct_run_ids():
    first = airflow_run_uuid("spotify", "scheduled__2026-12-15T10:00:00+00:00", 1)
    retry = airflow_run_uuid("spotify", "scheduled__2026-12-15T10:00:00+00:00", 2)
    assert first == airflow_run_uuid("spotify", "scheduled__2026-12-15T10:00:00+00:00", 1)
    assert first != retry


def test_rebuild_requires_explicit_truncate_confirmation():
    settings = Settings(
        spotify_client_id="",
        spotify_redirect_uri="http://127.0.0.1:8888/callback",
        spotify_token_file=Path("unused"),
        s3_bucket="private-test-bucket",
        aws_region="us-east-1",
        warehouse_dsn="postgresql://test",
        watermark_lookback_minutes=10,
        initial_lookback_hours=24,
        max_api_pages=200,
    )
    try:
        rebuild_silver_from_bronze(settings=settings, confirm_truncate=False)
    except ValueError as exc:
        assert "confirm_truncate" in str(exc)
    else:
        raise AssertionError("rebuild should require an explicit truncate confirmation")
