"""S3-compatible lake storage configuration (pure calculation; no I/O)."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from typing import Mapping
from urllib.parse import urlparse

S3_ENDPOINT_URL = "S3_ENDPOINT_URL"
S3_UC_ENDPOINT_URL = "S3_UC_ENDPOINT_URL"
S3_ACCESS_KEY_ID = "S3_ACCESS_KEY_ID"
S3_SECRET_ACCESS_KEY = "S3_SECRET_ACCESS_KEY"
S3_REGION = "S3_REGION"
S3_PATH_STYLE_ACCESS = "S3_PATH_STYLE_ACCESS"
S3_STS_ENDPOINT = "S3_STS_ENDPOINT"
S3_STS_ROLE_ARN = "S3_STS_ROLE_ARN"


def is_remote_path(path: str | Path) -> bool:
    return isinstance(path, str) and "://" in path


def join_path(root: str | Path, *parts: str) -> str | Path:
    if is_remote_path(root):
        return "/".join([str(root).rstrip("/"), *[str(part).strip("/") for part in parts]])
    return Path(root).joinpath(*parts)


def uc_location(path: str | Path) -> str:
    """Return the s3:// location UC stores, or a file:// URI for a local path."""
    if is_remote_path(path):
        text = str(path)
        if text.startswith("s3a://"):
            return "s3://" + text.removeprefix("s3a://")
        return text
    return Path(path).resolve().as_uri()


def _endpoint(value: str, *, name: str, allow_path: bool = False) -> str:
    text = value.strip().rstrip("/")
    parsed = urlparse(text)
    if parsed.scheme not in ("http", "https") or not parsed.hostname:
        raise ValueError(f"{name} must be an http(s)://host[:port] endpoint")
    if parsed.username or parsed.password or parsed.query or parsed.fragment:
        raise ValueError(f"{name} must not contain user info, query or fragment")
    if not allow_path and parsed.path not in ("", "/"):
        raise ValueError(f"{name} must not contain a path")
    return text


def _bool(value: str | bool) -> bool:
    if isinstance(value, bool):
        return value
    return value.strip().lower() in ("1", "true", "yes", "on")


@dataclass(frozen=True)
class S3Config:
    endpoint: str
    access_key_id: str
    secret_access_key: str
    region: str = "us-east-1"
    path_style_access: bool = True
    uc_endpoint: str | None = None
    sts_endpoint: str | None = None
    sts_role_arn: str | None = None

    @classmethod
    def load(cls, env: Mapping[str, str] | None = None) -> "S3Config | None":
        env = os.environ if env is None else env
        endpoint = env.get(S3_ENDPOINT_URL, "").strip()
        if not endpoint:
            return None
        access_key = env.get(S3_ACCESS_KEY_ID, "").strip()
        secret_key = env.get(S3_SECRET_ACCESS_KEY, "").strip()
        if not access_key or not secret_key:
            raise ValueError(f"{S3_ACCESS_KEY_ID} and {S3_SECRET_ACCESS_KEY} are required when {S3_ENDPOINT_URL} is set")
        uc_endpoint = env.get(S3_UC_ENDPOINT_URL, "").strip() or None
        sts_endpoint = env.get(S3_STS_ENDPOINT, "").strip() or None
        role_arn = env.get(S3_STS_ROLE_ARN, "").strip() or None
        if bool(sts_endpoint) != bool(role_arn):
            raise ValueError(f"{S3_STS_ENDPOINT} and {S3_STS_ROLE_ARN} must be set together")
        if role_arn and not role_arn.startswith("arn:"):
            raise ValueError(f"{S3_STS_ROLE_ARN} must start with arn:")
        return cls(
            endpoint=_endpoint(endpoint, name=S3_ENDPOINT_URL),
            access_key_id=access_key,
            secret_access_key=secret_key,
            region=env.get(S3_REGION, "").strip() or "us-east-1",
            path_style_access=_bool(env.get(S3_PATH_STYLE_ACCESS, "true")),
            uc_endpoint=_endpoint(uc_endpoint, name=S3_UC_ENDPOINT_URL) if uc_endpoint else None,
            sts_endpoint=_endpoint(sts_endpoint, name=S3_STS_ENDPOINT) if sts_endpoint else None,
            sts_role_arn=role_arn,
        )

    @property
    def endpoint_for_uc(self) -> str:
        return self.uc_endpoint or self.endpoint

    def spark_conf(self) -> dict[str, str]:
        values = {
            "endpoint": self.endpoint,
            "access.key": self.access_key_id,
            "secret.key": self.secret_access_key,
            "path.style.access": str(self.path_style_access).lower(),
            "connection.ssl.enabled": str(self.endpoint.startswith("https://")).lower(),
            "impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
        }
        conf: dict[str, str] = {}
        for scheme in ("s3a", "s3"):
            for key, value in values.items():
                conf[f"spark.hadoop.fs.{scheme}.{key}"] = value
        return conf

    def uc_credential_payload(self) -> dict[str, str]:
        payload = {
            "access_key_id": self.access_key_id,
            "secret_access_key": self.secret_access_key,
        }
        if self.sts_role_arn:
            payload["role_arn"] = self.sts_role_arn
            payload["sts_endpoint"] = self.sts_endpoint or self.endpoint_for_uc
        return payload

    def uc_external_location_payload(self, url: str, credential_name: str) -> dict:
        return {
            "name": self.uc_location_name(url),
            "url": url.rstrip("/"),
            "credential_name": credential_name,
            "endpoint": self.endpoint_for_uc,
            "path_style_access": self.path_style_access,
        }

    @staticmethod
    def uc_location_name(url: str) -> str:
        parsed = urlparse(url)
        bucket = parsed.netloc or "lake"
        return f"silo_{bucket}" if bucket != "lake" else "silo_lake"
