import json
from datetime import datetime, timezone
from io import BytesIO

import pytest
from botocore.exceptions import ClientError

from spotify_pipeline.bronze import BronzeWriteError, S3BronzeStore
from spotify_pipeline.extraction import RawPage


class FakeS3:
    def __init__(self):
        self.objects = {}
        self.put_calls = []

    def put_object(self, **kwargs):
        self.put_calls.append(kwargs)
        key = kwargs["Key"]
        if key in self.objects:
            raise ClientError(
                {"Error": {"Code": "PreconditionFailed", "Message": "already exists"}},
                "PutObject",
            )
        self.objects[key] = kwargs["Body"]

    def get_object(self, *, Bucket, Key):
        return {"Body": BytesIO(self.objects[Key])}

    def list_objects_v2(self, **kwargs):
        contents = [{"Key": key} for key in self.objects if key.startswith(kwargs["Prefix"])]
        return {"Contents": contents, "IsTruncated": False}


def test_raw_responses_are_partitioned_preserved_and_manifested():
    client = FakeS3()
    store = S3BronzeStore(client=client, bucket="private-test-bucket")
    page = RawPage(body=b'{"items":[{"track":{"id":"synthetic"}}]}', item_count=1)
    ingested = datetime(2026, 12, 15, 10, tzinfo=timezone.utc)
    watermark = datetime(2026, 12, 15, 9, tzinfo=timezone.utc)

    run = store.write_raw_run(
        pages=[page], watermark=watermark, run_id="run-123", ingested_at=ingested
    )

    assert run.raw_keys == (
        "bronze/ingestion_date=2026-12-15/run_id=run-123/page-00001.json",
    )
    assert store.read_bytes(run.raw_keys[0]) == page.body
    manifest = json.loads(store.read_bytes(run.manifest_key))
    assert manifest["item_count"] == 1
    assert manifest["raw_object_keys"] == list(run.raw_keys)
    assert all(call["IfNoneMatch"] == "*" for call in client.put_calls)
    assert all(call["ServerSideEncryption"] == "AES256" for call in client.put_calls)


def test_existing_object_is_never_overwritten():
    client = FakeS3()
    store = S3BronzeStore(client=client, bucket="private-test-bucket")
    kwargs = {
        "key": "bronze/object.json", "body": b"first", "content_type": "application/json",
        "metadata": {},
    }
    store.write_bytes(**kwargs)
    with pytest.raises(BronzeWriteError, match="Refusing to overwrite"):
        store.write_bytes(**{**kwargs, "body": b"second"})
    assert store.read_bytes("bronze/object.json") == b"first"


def test_raw_manifest_rejects_empty_run():
    store = S3BronzeStore(client=FakeS3(), bucket="private-test-bucket")
    with pytest.raises(ValueError, match="empty extraction"):
        store.write_raw_run(
            pages=[],
            watermark=datetime(2026, 1, 1, tzinfo=timezone.utc),
            run_id="empty",
            ingested_at=datetime(2026, 1, 2, tzinfo=timezone.utc),
        )


def test_s3_failure_is_reported_without_logging_response_body(caplog):
    class FailingS3(FakeS3):
        def put_object(self, **kwargs):
            raise ClientError(
                {"Error": {"Code": "AccessDenied", "Message": "credential-secret"}},
                "PutObject",
            )

    store = S3BronzeStore(client=FailingS3(), bucket="private-test-bucket")
    with pytest.raises(BronzeWriteError, match="S3 write failed"):
        store.write_bytes(
            key="bronze/object.json", body=b"{}", content_type="application/json", metadata={}
        )
    assert "credential-secret" not in caplog.text


def test_replay_listing_returns_only_committed_raw_manifests():
    client = FakeS3()
    client.objects = {
        "bronze/ingestion_date=2026-12-15/run_id=a/page-00001.json": b"{}",
        "bronze/ingestion_date=2026-12-15/run_id=a/manifest.json": b"{}",
        "bronze/ingestion_date=2026-12-15/run_id=b/manifest.json": b"{}",
    }
    store = S3BronzeStore(client=client, bucket="private-test-bucket")
    assert store.list_raw_manifests() == [
        "bronze/ingestion_date=2026-12-15/run_id=a/manifest.json",
        "bronze/ingestion_date=2026-12-15/run_id=b/manifest.json",
    ]
