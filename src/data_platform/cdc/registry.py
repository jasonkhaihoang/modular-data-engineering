"""Confluent-compatible Schema Registry client (Apicurio ccompat API).

Apicurio Registry exposes the Confluent Schema Registry API under
``/apis/ccompat/v7`` (Apicurio 2.x/3.x), so the same client works against
Apicurio locally and Confluent Schema Registry in a managed environment.
"""

from __future__ import annotations

import json
import os
import urllib.error
import urllib.request

from data_platform.cdc.schema import canonical_schema, compatibility_errors

DEFAULT_REGISTRY_URL = "http://localhost:8088/apis/ccompat/v7"


class SchemaRegistryError(RuntimeError):
    """Schema Registry request failed or is unavailable."""


class IncompatibleSchema(SchemaRegistryError):
    """Schema evolution would break backward compatibility with the registered schema."""


class SchemaRegistryClient:
    def __init__(self, base_url: str | None = None, timeout: int = 15):
        self.base_url = (
            base_url or os.environ.get("SCHEMA_REGISTRY_URL", DEFAULT_REGISTRY_URL)
        ).rstrip("/")
        self.timeout = timeout

    def _req(self, method: str, path: str, body: dict | None = None):
        data = json.dumps(body).encode() if body is not None else None
        request = urllib.request.Request(
            f"{self.base_url}{path}",
            data=data,
            method=method,
            headers={"Content-Type": "application/vnd.schemaregistry.v1+json"},
        )
        try:
            with urllib.request.urlopen(request, timeout=self.timeout) as response:
                raw = response.read().decode()
                return json.loads(raw) if raw else {}
        except urllib.error.HTTPError as exc:
            detail = exc.read().decode(errors="replace")
            raise SchemaRegistryError(f"{method} {path} -> HTTP {exc.code}: {detail}") from None
        except (urllib.error.URLError, OSError) as exc:
            raise SchemaRegistryError(f"schema registry unreachable at {self.base_url}: {exc}") from None

    def is_up(self) -> bool:
        try:
            self._req("GET", "/subjects")
            return True
        except SchemaRegistryError:
            return False

    def subjects(self) -> list[str]:
        return list(self._req("GET", "/subjects") or [])

    def latest(self, subject: str) -> dict | None:
        """Latest registered schema (parsed) or None when the subject is new."""
        try:
            payload = self._req("GET", f"/subjects/{subject}/versions/latest")
        except SchemaRegistryError as exc:
            if "HTTP 404" in str(exc):
                return None
            raise
        return json.loads(payload["schema"])

    def register(self, subject: str, schema: dict, *, enforce_backward: bool = True) -> int:
        """Register an Avro schema (idempotent) and return its global id.

        Enforces backward compatibility before posting: an incompatible
        evolution raises ``IncompatibleSchema`` and is never registered.
        """
        existing = self.latest(subject)
        if existing is not None:
            errors = compatibility_errors(existing, schema)
            if errors:
                raise IncompatibleSchema(
                    f"{subject}: incompatible schema evolution {errors}"
                )
            if canonical_schema(existing) == canonical_schema(schema):
                payload = self._req("GET", f"/subjects/{subject}/versions/latest")
                return int(payload["id"])
        body = {"schema": json.dumps(schema), "schemaType": "AVRO"}
        payload = self._req("POST", f"/subjects/{subject}/versions", body)
        if "id" in payload:
            return int(payload["id"])
        latest = self._req("GET", f"/subjects/{subject}/versions/latest")
        return int(latest["id"])

    def check_compatibility(self, subject: str, schema: dict) -> bool:
        """Ask the registry whether ``schema`` is compatible with the latest version."""
        payload = self._req(
            "POST",
            f"/compatibility/subjects/{subject}/versions/latest",
            {"schema": json.dumps(schema), "schemaType": "AVRO"},
        )
        return bool(payload.get("is_compatible", False))
