"""Shared helpers for the thin BI prototype provisioners (platform, AC-29)."""

from __future__ import annotations

import json
import urllib.error
import urllib.request
from dataclasses import dataclass
from typing import Any


class BiClientError(RuntimeError):
    """Raised when a prototype BI tool API rejects a request."""

    def __init__(self, message: str, *, status: int | None = None, body: Any = None) -> None:
        super().__init__(message)
        self.status = status
        self.body = body


@dataclass(frozen=True)
class ProvisionResult:
    tool: str
    dashboard_id: str
    dashboard_url: str
    charts: tuple[str, ...] = ()
    created: tuple[str, ...] = ()


def request_json(
    url: str,
    *,
    method: str = "GET",
    body: Any = None,
    headers: dict[str, str] | None = None,
    timeout: float = 60.0,
    expected: tuple[int, ...] = (200, 201, 202, 204),
) -> Any:
    """Small dependency-free JSON HTTP helper with clear errors."""
    data = None
    request_headers = {"Accept": "application/json"}
    if headers:
        request_headers.update(headers)
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        request_headers.setdefault("Content-Type", "application/json")
    request = urllib.request.Request(url, data=data, method=method, headers=request_headers)
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            status = response.status
            raw = response.read()
    except urllib.error.HTTPError as exc:
        raw = exc.read()
        text = raw.decode("utf-8", "replace")
        try:
            parsed = json.loads(text)
        except json.JSONDecodeError:
            parsed = text
        message = parsed.get("message") if isinstance(parsed, dict) else None
        raise BiClientError(
            f"HTTP {exc.code} {method} {url}: {message or text[:500]}",
            status=exc.code,
            body=parsed,
        ) from None
    except urllib.error.URLError as exc:
        raise BiClientError(f"unreachable {url}: {exc.reason}") from None
    if status not in expected:
        raise BiClientError(f"HTTP {status} {method} {url}: {raw[:500]!r}", status=status)
    if not raw:
        return {}
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        return raw.decode("utf-8", "replace")
