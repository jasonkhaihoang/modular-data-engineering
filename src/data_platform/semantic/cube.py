"""Cube semantic-layer runtime client (FR-19, AC-28).

The platform talks to the shared local Cube deployment over its three public
APIs:

- REST / GraphQL on the Cube API port (``4000``);
- SQL (Postgres wire protocol) on the Cube SQL port (``15432``).

Every query pushes down to the read-only Trino catalogs generated into the
domain-prefixed Cube model (``<domain>_<env>.gold.<table>``); Cube keeps no
cache or pre-aggregations, so results reflect the current gold/RT tables.

The client is dependency-free (stdlib HTTP + a minimal Postgres v3 wire client)
so service-backed behavior tests and local tooling need no extra packages.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
import socket
import struct
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from typing import Any

DEFAULT_CUBE_URL = "http://localhost:4000"
DEFAULT_CUBE_SQL_HOST = "localhost"
DEFAULT_CUBE_SQL_PORT = 15432
DEFAULT_CUBE_SQL_USER = "cube"
DEFAULT_CUBE_SQL_PASSWORD = "cube"
# Local-dev placeholder matching docker-compose.yml (CUBEJS_API_SECRET). No
# external identity provider: Entra ID token propagation stays M5 (ADR 0009).
DEFAULT_CUBE_API_SECRET = "local_cube_dev_secret"

GRAPHQL_PATH = "/cubejs-api/graphql"
META_PATH = "/cubejs-api/v1/meta"
LOAD_PATH = "/cubejs-api/v1/load"
SQL_PREVIEW_PATH = "/cubejs-api/v1/sql"

_BOOL_OIDS = frozenset({16})
_INT_OIDS = frozenset({20, 21, 23, 26})
_FLOAT_OIDS = frozenset({700, 701, 1700})


class CubeError(RuntimeError):
    """Base error for Cube runtime failures."""


class CubeQueryError(CubeError):
    """Raised when Cube rejects a query or the pushdown database errors."""


@dataclass(frozen=True)
class CubeSQLConfig:
    host: str = DEFAULT_CUBE_SQL_HOST
    port: int = DEFAULT_CUBE_SQL_PORT
    user: str = DEFAULT_CUBE_SQL_USER
    password: str = DEFAULT_CUBE_SQL_PASSWORD


@dataclass(frozen=True)
class CubeConfig:
    url: str = DEFAULT_CUBE_URL
    sql: CubeSQLConfig = CubeSQLConfig()


def cube_url(url: str | None = None) -> str:
    return (url or os.environ.get("CUBE_API_URL") or DEFAULT_CUBE_URL).rstrip("/")


def cube_sql_config() -> CubeSQLConfig:
    return CubeSQLConfig(
        host=os.environ.get("CUBE_SQL_HOST", DEFAULT_CUBE_SQL_HOST),
        port=int(os.environ.get("CUBE_SQL_PORT", str(DEFAULT_CUBE_SQL_PORT))),
        user=os.environ.get("CUBE_SQL_USER", DEFAULT_CUBE_SQL_USER),
        password=os.environ.get("CUBE_SQL_PASSWORD", DEFAULT_CUBE_SQL_PASSWORD),
    )


def cube_config_from_env() -> CubeConfig:
    return CubeConfig(url=cube_url(), sql=cube_sql_config())


def _b64url(raw: bytes) -> bytes:
    return base64.urlsafe_b64encode(raw).rstrip(b"=")


def cube_token(
    secret: str | None = None, *, ttl_seconds: int = 3600, now: int | None = None
) -> str:
    """Mint a local HS256 API token for Cube REST/GraphQL (no external IdP)."""
    key = (secret or os.environ.get("CUBE_API_SECRET") or DEFAULT_CUBE_API_SECRET).encode()
    issued = int(time.time() if now is None else now)
    header = _b64url(json.dumps({"alg": "HS256", "typ": "JWT"}, separators=(",", ":")).encode())
    payload = _b64url(
        json.dumps(
            {"iat": issued, "exp": issued + ttl_seconds}, separators=(",", ":")
        ).encode()
    )
    signature = _b64url(hmac.new(key, header + b"." + payload, hashlib.sha256).digest())
    return (header + b"." + payload + b"." + signature).decode()


def cube_available(url: str | None = None, timeout: float = 2.0) -> bool:
    """True when the Cube API liveness endpoint responds 200."""
    try:
        with urllib.request.urlopen(cube_url(url) + "/livez", timeout=timeout) as response:
            return response.status == 200
    except Exception:
        return False


def cube_ready(url: str | None = None, timeout: float = 5.0) -> bool:
    """True when Cube is live and its Trino connection check passes."""
    try:
        with urllib.request.urlopen(cube_url(url) + "/readyz", timeout=timeout) as response:
            return response.status == 200
    except Exception:
        return False


def _decode_value(oid: int, raw: bytes) -> Any:
    text = raw.decode("utf-8")
    if oid in _BOOL_OIDS:
        return text == "t"
    if oid in _INT_OIDS:
        return int(text)
    if oid in _FLOAT_OIDS:
        return float(text)
    return text


class _PgWireError(CubeQueryError):
    """Postgres wire ErrorResponse with Cube/Trino message details."""


class _PgWireConnection:
    """Minimal PostgreSQL v3 simple-query client for Cube SQL API."""

    def __init__(self, config: CubeSQLConfig, timeout: float = 30.0) -> None:
        self._config = config
        self._timeout = timeout
        self._socket: socket.socket | None = None
        self._columns: list[str] = []
        self._oids: list[int] = []

    def __enter__(self) -> "_PgWireConnection":
        self.connect()
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.close()

    def connect(self) -> None:
        self._socket = socket.create_connection(
            (self._config.host, self._config.port), timeout=self._timeout
        )
        params = {
            "user": self._config.user,
            "database": "postgres",
            "client_encoding": "UTF8",
            "application_name": "data-platform-semantic",
        }
        payload = struct.pack("!I", 196608)
        for key, value in params.items():
            payload += key.encode() + b"\0" + value.encode() + b"\0"
        payload += b"\0"
        self._socket.sendall(struct.pack("!I", len(payload) + 4) + payload)
        self._authenticate()

    def close(self) -> None:
        if self._socket is not None:
            try:
                self._socket.close()
            finally:
                self._socket = None

    # --- wire helpers ---------------------------------------------------------

    def _recv_exact(self, size: int) -> bytes:
        assert self._socket is not None
        buffer = b""
        while len(buffer) < size:
            chunk = self._socket.recv(size - len(buffer))
            if not chunk:
                raise CubeQueryError("Cube SQL connection closed unexpectedly")
            buffer += chunk
        return buffer

    def _read_message(self) -> tuple[bytes, bytes]:
        header = self._recv_exact(5)
        kind = header[:1]
        length = struct.unpack("!I", header[1:])[0]
        return kind, self._recv_exact(length - 4)

    def _send(self, kind: bytes, body: bytes) -> None:
        assert self._socket is not None
        if isinstance(kind, str):
            kind = kind.encode()
        self._socket.sendall(kind + struct.pack("!I", len(body) + 4) + body)

    def _authenticate(self) -> None:
        while True:
            kind, body = self._read_message()
            if kind == b"R":
                code = struct.unpack("!I", body[:4])[0]
                if code == 0:
                    continue
                if code == 3:
                    self._send("p", self._config.password.encode() + b"\0")
                    continue
                if code == 5:
                    salt = body[4:8]
                    inner = hashlib.md5(
                        (self._config.password + self._config.user).encode()
                    ).hexdigest().encode()
                    outer = b"md5" + hashlib.md5(inner + salt).hexdigest().encode() + b"\0"
                    self._send("p", outer)
                    continue
                raise CubeQueryError(f"Cube SQL authentication method {code} is not supported")
            if kind == b"E":
                raise self._parse_error(body)
            if kind == b"Z":
                return
            # ParameterStatus/Notice/BackendKeyData are informational.

    @staticmethod
    def _cstring(body: bytes, offset: int) -> tuple[str, int]:
        end = body.index(b"\0", offset)
        return body[offset:end].decode("utf-8"), end + 1

    @classmethod
    def _parse_error(cls, body: bytes) -> _PgWireError:
        fields: dict[str, str] = {}
        offset = 0
        while offset < len(body) and body[offset : offset + 1] != b"\0":
            code = body[offset : offset + 1].decode("ascii", "replace")
            value, offset = cls._cstring(body, offset + 1)
            fields[code] = value
        message = fields.get("M") or fields.get("S") or "Cube SQL error"
        return _PgWireError(message)

    def _parse_row_description(self, body: bytes) -> tuple[list[str], list[int]]:
        count = struct.unpack("!H", body[:2])[0]
        offset = 2
        names: list[str] = []
        oids: list[int] = []
        for _ in range(count):
            name, offset = self._cstring(body, offset)
            offset += 4  # table oid
            offset += 2  # column attribute number
            type_oid = struct.unpack("!I", body[offset : offset + 4])[0]
            offset += 4
            offset += 2  # type size
            offset += 4  # type modifier
            offset += 2  # format code
            names.append(name)
            oids.append(type_oid)
        return names, oids

    def decode_data_row(self, body: bytes) -> list[Any]:
        count = struct.unpack("!H", body[:2])[0]
        offset = 2
        values: list[Any] = []
        for index in range(count):
            length = struct.unpack("!i", body[offset : offset + 4])[0]
            offset += 4
            if length == -1:
                values.append(None)
                continue
            raw = body[offset : offset + length]
            offset += length
            oid = self._oids[index] if index < len(self._oids) else 25
            values.append(_decode_value(oid, raw))
        return values

    # --- query ----------------------------------------------------------------

    def query(self, sql: str) -> list[dict[str, Any]]:
        self._columns = []
        self._oids = []
        self._send("Q", sql.encode("utf-8") + b"\0")
        rows: list[dict[str, Any]] = []
        while True:
            kind, body = self._read_message()
            if kind == b"T":
                self._columns, self._oids = self._parse_row_description(body)
            elif kind == b"D":
                values = self.decode_data_row(body)
                rows.append(dict(zip(self._columns, values)))
            elif kind == b"E":
                raise self._parse_error(body)
            elif kind == b"Z":
                return rows
            elif kind in (b"C", b"I", b"N", b"S", b"1", b"2", b"3", b"t", b"n"):
                continue
            else:
                raise CubeQueryError(
                    f"unexpected Cube SQL message type {kind!r} ({body[:60]!r})"
                )


class CubeClient:
    """Client for one shared Cube deployment (REST, GraphQL and SQL APIs)."""

    def __init__(
        self,
        url: str | None = None,
        *,
        sql: CubeSQLConfig | None = None,
        api_secret: str | None = None,
        token: str | None = None,
        timeout: float = 30.0,
    ) -> None:
        self.url = cube_url(url)
        self.sql_config = sql or cube_sql_config()
        self._api_secret = (
            api_secret
            if api_secret is not None
            else os.environ.get("CUBE_API_SECRET") or DEFAULT_CUBE_API_SECRET
        )
        self._token = token or os.environ.get("CUBE_TOKEN")
        self.timeout = timeout

    # --- HTTP / REST / GraphQL ------------------------------------------------

    def _headers(self) -> dict[str, str]:
        authorization = (
            self._token if self._token and self._token.startswith("Bearer ")
            else f"Bearer {self._token}" if self._token
            else f"Bearer {cube_token(self._api_secret)}"
        )
        return {
            "Authorization": authorization,
            "Content-Type": "application/json",
            "Accept": "application/json",
        }

    def _request(
        self,
        method: str,
        path: str,
        *,
        query: dict[str, str] | None = None,
        body: dict[str, Any] | None = None,
    ) -> Any:
        url = self.url + path
        if query:
            url += "?" + urllib.parse.urlencode(query)
        data = json.dumps(body).encode() if body is not None else None
        request = urllib.request.Request(url, data=data, method=method, headers=self._headers())
        try:
            with urllib.request.urlopen(request, timeout=self.timeout) as response:
                raw = response.read()
        except urllib.error.HTTPError as exc:
            detail = exc.read().decode("utf-8", "replace")
            raise CubeQueryError(f"Cube HTTP {exc.code} {path}: {detail}") from None
        except urllib.error.URLError as exc:
            raise CubeError(f"Cube API unreachable at {self.url}: {exc.reason}") from None
        if not raw:
            return {}
        try:
            return json.loads(raw)
        except json.JSONDecodeError as exc:
            raise CubeQueryError(f"Cube {path} returned non-JSON: {raw[:200]!r}") from exc

    def livez(self) -> bool:
        return cube_available(self.url, timeout=self.timeout)

    def readyz(self) -> bool:
        return cube_ready(self.url, timeout=self.timeout)

    def meta(self) -> dict[str, Any]:
        return self._request("GET", META_PATH)

    def load(self, query: dict[str, Any]) -> list[dict[str, Any]]:
        """Run a Cube REST query (`POST /cubejs-api/v1/load`)."""
        payload = self._request("POST", LOAD_PATH, body={"query": query})
        if isinstance(payload, dict) and "error" in payload:
            raise CubeQueryError(str(payload["error"]))
        data = payload.get("data") if isinstance(payload, dict) else None
        if not isinstance(data, list):
            raise CubeQueryError(f"Cube load returned no data rows: {payload!r}")
        return data

    def sql_preview(self, query: dict[str, Any]) -> dict[str, Any]:
        """Return Cube's generated pushdown SQL/pre-aggregation metadata."""
        payload = self._request(
            "GET", SQL_PREVIEW_PATH, query={"query": json.dumps(query, separators=(",", ":"))}
        )
        if not isinstance(payload, dict) or "sql" not in payload:
            raise CubeQueryError(f"Cube SQL preview returned unexpected payload: {payload!r}")
        return payload

    def graphql(
        self, query: str, variables: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        """Run a Cube GraphQL query and return its `data` mapping."""
        body: dict[str, Any] = {"query": query}
        if variables:
            body["variables"] = variables
        payload = self._request("POST", GRAPHQL_PATH, body=body)
        if isinstance(payload, dict) and payload.get("errors"):
            raise CubeQueryError(f"Cube GraphQL error: {payload['errors']}")
        data = payload.get("data") if isinstance(payload, dict) else None
        if not isinstance(data, dict):
            raise CubeQueryError(f"Cube GraphQL returned no data: {payload!r}")
        return data

    # --- SQL API (Postgres wire) ---------------------------------------------

    def sql(self, query: str) -> list[dict[str, Any]]:
        """Run one SQL query through Cube's Postgres wire API."""
        with _PgWireConnection(self.sql_config, timeout=self.timeout) as connection:
            return connection.query(query)

    @staticmethod
    def preview_sql(preview: dict[str, Any]) -> str:
        """Extract the first SQL string from a `/cubejs-api/v1/sql` response."""
        sql = preview.get("sql", {}).get("sql") or []
        if not sql:
            raise CubeQueryError(f"Cube SQL preview returned no SQL: {preview!r}")
        return str(sql[0])


def cube_meta_members(meta: dict[str, Any]) -> dict[str, dict[str, Any]]:
    """Index `/cubejs-api/v1/meta` entries by cube/view name."""
    cubes = meta.get("cubes") if isinstance(meta, dict) else None
    if not isinstance(cubes, list):
        raise CubeQueryError(f"Cube meta returned no cubes list: {meta!r}")
    return {
        entry["name"]: entry
        for entry in cubes
        if isinstance(entry, dict) and entry.get("name")
    }
