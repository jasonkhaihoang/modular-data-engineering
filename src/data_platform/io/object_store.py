"""S3-compatible object store adapter for small non-table artefacts.

Spark/Delta table I/O stays in `DeltaStore`/`DeltaTable`; this adapter handles
small objects such as streaming health status and checkpoint-offset probes.
"""

from __future__ import annotations

from typing import Protocol
from urllib.parse import urlparse

from data_platform.io.storage import S3Config


class ObjectStore(Protocol):
    def put_text(self, uri: str, text: str, *, content_type: str = "application/json") -> None: ...

    def get_text(self, uri: str) -> str | None: ...

    def exists(self, uri: str) -> bool: ...

    def has_entries(self, uri: str) -> bool: ...

    def list_texts(self, uri: str, *, suffix: str | None = ".json") -> dict[str, str]: ...


def _bucket_key(uri: str) -> tuple[str, str]:
    parsed = urlparse(str(uri))
    if parsed.scheme not in ("s3", "s3a"):
        raise ValueError(f"not an s3:// or s3a:// URI: {uri!r}")
    bucket = parsed.netloc
    if not bucket:
        raise ValueError(f"S3 URI needs a bucket: {uri!r}")
    return bucket, parsed.path.lstrip("/")


class S3ObjectStore:
    def __init__(self, config: S3Config):
        import boto3
        from botocore.config import Config

        self._config = config
        self._client = boto3.client(
            "s3",
            endpoint_url=config.endpoint,
            aws_access_key_id=config.access_key_id,
            aws_secret_access_key=config.secret_access_key,
            region_name=config.region,
            config=Config(
                connect_timeout=5,
                read_timeout=10,
                retries={"max_attempts": 3, "mode": "standard"},
                s3={"addressing_style": "path" if config.path_style_access else "virtual"}
            ),
        )

    @classmethod
    def from_env(cls) -> "S3ObjectStore":
        config = S3Config.load()
        if config is None:
            raise RuntimeError("S3_ENDPOINT_URL is required for remote object store access")
        return cls(config)

    def put_text(
        self, uri: str, text: str, *, content_type: str = "application/json"
    ) -> None:
        bucket, key = _bucket_key(uri)
        self._client.put_object(
            Bucket=bucket,
            Key=key,
            Body=text.encode("utf-8"),
            ContentType=content_type,
        )

    def get_text(self, uri: str) -> str | None:
        from botocore.exceptions import ClientError

        bucket, key = _bucket_key(uri)
        try:
            response = self._client.get_object(Bucket=bucket, Key=key)
        except ClientError as exc:
            code = str(exc.response.get("Error", {}).get("Code", ""))
            if code in {"NoSuchKey", "404", "NotFound"}:
                return None
            raise
        return response["Body"].read().decode("utf-8")

    def exists(self, uri: str) -> bool:
        from botocore.exceptions import ClientError

        bucket, key = _bucket_key(uri)
        try:
            self._client.head_object(Bucket=bucket, Key=key)
        except ClientError as exc:
            code = str(exc.response.get("Error", {}).get("Code", ""))
            if code in {"404", "NotFound", "NoSuchKey"}:
                return False
            raise
        return True

    def has_entries(self, uri: str) -> bool:
        bucket, key = _bucket_key(uri)
        prefix = bucket_key_prefix(key)
        response = self._client.list_objects_v2(Bucket=bucket, Prefix=prefix, MaxKeys=1)
        return bool(response.get("KeyCount", 0))

    def list_texts(self, uri: str, *, suffix: str | None = ".json") -> dict[str, str]:
        bucket, key = _bucket_key(uri)
        prefix = bucket_key_prefix(key)
        paginator = self._client.get_paginator("list_objects_v2")
        texts: dict[str, str] = {}
        for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
            for item in page.get("Contents", []):
                item_key = item["Key"]
                if item_key.endswith("/"):
                    continue
                if suffix is not None and not item_key.endswith(suffix):
                    continue
                name = item_key.rsplit("/", 1)[-1]
                response = self._client.get_object(Bucket=bucket, Key=item_key)
                texts[name] = response["Body"].read().decode("utf-8")
        return texts


def bucket_key_prefix(key: str) -> str:
    return key.rstrip("/") + "/" if key else ""
