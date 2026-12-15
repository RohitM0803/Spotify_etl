"""Environment-based configuration for local and Airflow execution."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


def _int_env(name: str, default: int) -> int:
    value = os.getenv(name)
    if value is None:
        return default
    try:
        return int(value)
    except ValueError as exc:
        raise ValueError(f"{name} must be an integer") from exc


@dataclass(frozen=True)
class Settings:
    """Validated configuration; secrets are read only when explicitly needed."""

    spotify_client_id: str
    spotify_redirect_uri: str
    spotify_token_file: Path
    s3_bucket: str
    aws_region: str
    warehouse_dsn: str
    watermark_lookback_minutes: int
    initial_lookback_hours: int
    max_api_pages: int

    @classmethod
    def from_env(cls) -> "Settings":
        """Build settings from environment variables without reading a .env file."""
        lookback = _int_env("WATERMARK_LOOKBACK_MINUTES", 10)
        initial = _int_env("INITIAL_LOOKBACK_HOURS", 24)
        max_pages = _int_env("SPOTIFY_MAX_API_PAGES", 200)
        if lookback < 0 or initial < 1 or max_pages < 1:
            raise ValueError("Lookback values and page limit must be positive")
        return cls(
            spotify_client_id=os.getenv("SPOTIFY_CLIENT_ID", "").strip(),
            spotify_redirect_uri=os.getenv(
                "SPOTIFY_REDIRECT_URI", "http://127.0.0.1:8888/callback"
            ).strip(),
            spotify_token_file=Path(
                os.getenv("SPOTIFY_TOKEN_FILE", ".secrets/spotify_tokens.json")
            ),
            s3_bucket=os.getenv("S3_BUCKET", "").strip(),
            aws_region=os.getenv("AWS_REGION", "us-east-1").strip(),
            warehouse_dsn=os.getenv("WAREHOUSE_DATABASE_URL", "").strip(),
            watermark_lookback_minutes=lookback,
            initial_lookback_hours=initial,
            max_api_pages=max_pages,
        )

    def require_spotify(self) -> None:
        if not self.spotify_client_id:
            raise ValueError("Set SPOTIFY_CLIENT_ID in your local environment")

    def require_s3(self) -> None:
        if not self.s3_bucket:
            raise ValueError("Set S3_BUCKET in your local environment")

    def require_warehouse(self) -> None:
        if not self.warehouse_dsn:
            raise ValueError("Set WAREHOUSE_DATABASE_URL in your local environment")
