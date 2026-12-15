"""Immutable, date-partitioned S3 storage for raw and staged pipeline data."""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Iterable
from uuid import uuid4

from botocore.exceptions import ClientError

from spotify_pipeline.extraction import RawPage

LOGGER = logging.getLogger(__name__)


class BronzeWriteError(RuntimeError):
    """Raised when an immutable S3 object cannot be written or read."""


@dataclass(frozen=True)
class BronzeRun:
    run_id: str
    ingestion_date: str
    raw_keys: tuple[str, ...]
    manifest_key: str
    item_count: int


@dataclass(frozen=True)
class TransformObjects:
    valid_key: str
    rejects_key: str
    manifest_key: str


def new_run_id() -> str:
    """Return a globally unique identifier for one extraction run."""
    return str(uuid4())


class S3BronzeStore:
    """S3 object writer/reader that never overwrites an existing object key."""

    def __init__(self, *, client: Any, bucket: str) -> None:
        if not bucket.strip():
            raise ValueError("An existing private S3 bucket name is required")
        self.client = client
        self.bucket = bucket

    @staticmethod
    def _utc(when: datetime | None) -> datetime:
        value = when or datetime.now(timezone.utc)
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("Ingestion time must be timezone-aware")
        return value.astimezone(timezone.utc)

    def write_bytes(
        self,
        *,
        key: str,
        body: bytes,
        content_type: str,
        metadata: dict[str, str],
    ) -> None:
        """Write once with an S3 conditional request; collisions are failures."""
        try:
            self.client.put_object(
                Bucket=self.bucket,
                Key=key,
                Body=body,
                ContentType=content_type,
                Metadata=metadata,
                ServerSideEncryption="AES256",
                IfNoneMatch="*",
            )
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "unknown")
            if code in {"PreconditionFailed", "ConditionalRequestConflict", "412", "409"}:
                raise BronzeWriteError(f"Refusing to overwrite existing S3 object: {key}") from exc
            LOGGER.error("S3 object write failed for key %s (code %s)", key, code)
            raise BronzeWriteError(f"S3 write failed for object key {key}") from exc
        except Exception as exc:
            LOGGER.error("S3 object write failed for key %s", key)
            raise BronzeWriteError(f"S3 write failed for object key {key}") from exc

    def read_bytes(self, key: str) -> bytes:
        """Read one previously written object."""
        try:
            response = self.client.get_object(Bucket=self.bucket, Key=key)
            return response["Body"].read()
        except Exception as exc:
            LOGGER.error("S3 object read failed for key %s", key)
            raise BronzeWriteError(f"S3 read failed for object key {key}") from exc

    def list_raw_manifests(self, prefix: str = "bronze/") -> list[str]:
        """List committed raw manifests; incomplete page uploads are ignored."""
        keys: list[str] = []
        token: str | None = None
        try:
            while True:
                params: dict[str, str] = {"Bucket": self.bucket, "Prefix": prefix}
                if token:
                    params["ContinuationToken"] = token
                response = self.client.list_objects_v2(**params)
                keys.extend(
                    item["Key"] for item in response.get("Contents", [])
                    if item.get("Key", "").endswith("/manifest.json")
                )
                if not response.get("IsTruncated"):
                    break
                token = response.get("NextContinuationToken")
                if not token:
                    raise BronzeWriteError("S3 listing was truncated without a continuation token")
        except BronzeWriteError:
            raise
        except Exception as exc:
            LOGGER.error("S3 manifest listing failed for prefix %s", prefix)
            raise BronzeWriteError(f"S3 listing failed for prefix {prefix}") from exc
        return sorted(keys)

    def write_json(
        self,
        *,
        key: str,
        document: Any,
        metadata: dict[str, str],
    ) -> None:
        body = json.dumps(
            document, ensure_ascii=False, sort_keys=True, separators=(",", ":")
        ).encode("utf-8")
        self.write_bytes(
            key=key, body=body, content_type="application/json", metadata=metadata
        )

    def write_raw_run(
        self,
        *,
        pages: Iterable[RawPage],
        watermark: datetime,
        run_id: str | None = None,
        ingested_at: datetime | None = None,
    ) -> BronzeRun:
        """Store each original API response and publish a manifest last."""
        current = self._utc(ingested_at)
        if watermark.tzinfo is None or watermark.utcoffset() is None:
            raise ValueError("Extraction watermark must be timezone-aware")
        identifier = run_id or new_run_id()
        date_partition = current.date().isoformat()
        prefix = f"bronze/ingestion_date={date_partition}/run_id={identifier}"
        page_keys: list[str] = []
        item_count = 0
        for number, page in enumerate(pages, start=1):
            key = f"{prefix}/page-{number:05d}.json"
            self.write_bytes(
                key=key,
                body=page.body,
                content_type="application/json",
                metadata={"run_id": identifier, "page_number": str(number)},
            )
            page_keys.append(key)
            item_count += page.item_count
        if not page_keys:
            raise ValueError("Refusing to create a Bronze manifest for an empty extraction")
        manifest_key = f"{prefix}/manifest.json"
        manifest = {
            "run_id": identifier,
            "ingested_at": current.isoformat(),
            "ingestion_date": date_partition,
            "extraction_watermark": watermark.astimezone(timezone.utc).isoformat(),
            "page_count": len(page_keys),
            "item_count": item_count,
            "raw_object_keys": page_keys,
        }
        self.write_json(
            key=manifest_key,
            document=manifest,
            metadata={"run_id": identifier, "object_type": "manifest"},
        )
        LOGGER.info(
            "Wrote Bronze run %s with %d pages and %d events",
            identifier, len(page_keys), item_count,
        )
        return BronzeRun(
            run_id=identifier,
            ingestion_date=date_partition,
            raw_keys=tuple(page_keys),
            manifest_key=manifest_key,
            item_count=item_count,
        )

    def write_transform_results(
        self,
        *,
        run_id: str,
        ingested_at: datetime,
        valid_records: list[dict[str, Any]],
        rejected_records: list[dict[str, Any]],
    ) -> TransformObjects:
        """Write valid and rejected rows, with a manifest as the completion marker."""
        current = self._utc(ingested_at)
        attempt_id = new_run_id()
        prefix = (
            f"silver-stage/ingestion_date={current.date().isoformat()}"
            f"/run_id={run_id}/attempt_id={attempt_id}"
        )
        valid_key = f"{prefix}/valid.json"
        rejects_key = (
            f"rejects/ingestion_date={current.date().isoformat()}"
            f"/run_id={run_id}/attempt_id={attempt_id}/records.json"
        )
        metadata = {"run_id": run_id}
        self.write_json(key=valid_key, document=valid_records, metadata=metadata)
        self.write_json(key=rejects_key, document=rejected_records, metadata=metadata)
        manifest_key = f"{prefix}/manifest.json"
        self.write_json(
            key=manifest_key,
            document={
                "run_id": run_id,
                "attempt_id": attempt_id,
                "ingested_at": current.isoformat(),
                "valid_key": valid_key,
                "rejects_key": rejects_key,
                "valid_count": len(valid_records),
                "rejected_count": len(rejected_records),
            },
            metadata={"run_id": run_id, "object_type": "manifest"},
        )
        return TransformObjects(valid_key, rejects_key, manifest_key)
