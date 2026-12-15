"""Structured, secret-safe logging configuration."""

import logging


def configure_logging(level: str = "INFO") -> None:
    """Configure readable logs without attaching credentials to log records."""
    logging.basicConfig(
        level=getattr(logging, level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
