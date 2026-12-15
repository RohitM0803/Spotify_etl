"""Small local commands for first-time Spotify authorization."""

from __future__ import annotations

import argparse
import json
import logging
import sys

from dotenv import load_dotenv

from spotify_pipeline.auth import AuthenticationError, TokenStore, authorize
from spotify_pipeline.config import Settings
from spotify_pipeline.logging_config import configure_logging
from spotify_pipeline.pipeline import rebuild_silver_from_bronze


def main(argv: list[str] | None = None) -> int:
    """Run local setup commands without accepting secrets as CLI arguments."""
    load_dotenv()
    configure_logging()
    parser = argparse.ArgumentParser(prog="spotify-pipeline")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("auth", help="Authorize Spotify locally using OAuth PKCE")
    rebuild = commands.add_parser(
        "rebuild-silver",
        help="Rebuild Silver from committed Bronze manifests (truncates current Silver)",
    )
    rebuild.add_argument(
        "--confirm-truncate",
        action="store_true",
        help="Required confirmation before replacing the existing Silver tables",
    )
    args = parser.parse_args(argv)
    settings = Settings.from_env()
    if args.command == "auth":
        try:
            settings.require_spotify()
            authorize(
                client_id=settings.spotify_client_id,
                redirect_uri=settings.spotify_redirect_uri,
                store=TokenStore(settings.spotify_token_file),
            )
        except (AuthenticationError, ValueError) as exc:
            logging.getLogger(__name__).error("Authorization could not complete: %s", exc)
            return 1
        return 0
    if args.command == "rebuild-silver":
        try:
            summary = rebuild_silver_from_bronze(
                settings=settings, confirm_truncate=args.confirm_truncate
            )
        except Exception as exc:
            logging.getLogger(__name__).error(
                "Silver rebuild failed (%s); review PostgreSQL and S3 logs",
                type(exc).__name__,
            )
            return 1
        print(json.dumps(summary, sort_keys=True))
        return 0
    return 2


if __name__ == "__main__":
    sys.exit(main())
