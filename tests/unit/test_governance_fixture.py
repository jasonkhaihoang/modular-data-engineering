"""AC-26/AC-33: governance fixture is pinned Silo (MinIO-compatible), not RustFS."""

from __future__ import annotations

from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
COMPOSE = REPO / "docker-compose.yml"
SILO_IMAGE = (
    "docker.io/pgsty/silo:RELEASE.2026-12-26T00-00-00Z"
    "@sha256:4689ceceda2aa0fd266c3c25036442a5c3af47abff78598a29c6df567c0942b8"
)


@pytest.mark.tc("TC-88")
def test_governance_compose_pins_silo_and_removes_rustfs():
    text = COMPOSE.read_text()
    governance = (REPO / "docker-compose.governance.yml").read_text()
    assert SILO_IMAGE in text
    assert "rustfs" not in text.lower()
    assert "rustfs" not in governance.lower()
    assert "MINIO_ROOT_USER: ${S3_ACCESS_KEY_ID:-siloadmin}" in text
    assert "MINIO_ROOT_PASSWORD: ${S3_SECRET_ACCESS_KEY:-siloadmin}" in text
    assert "silo" in text and "healthcheck" in text
    assert "s3 mb s3://lake" in text


@pytest.mark.tc("TC-88")
def test_ci_and_docs_record_silo_fixture_and_archived_minio_ce():
    files = [
        REPO / ".github/workflows/ci.yml",
        REPO / "docs/design/master/architecture.md",
        REPO / "docs/adr/0006-minio-object-storage.md",
        REPO / "docs/roadmap/roadmap.md",
        REPO / "docs/verification/m5/README.md",
        REPO / "docs/functional/platform/serving/README.md",
    ]
    for path in files:
        text = path.read_text().lower()
        assert "rustfs" not in text, path
    docs = "\n".join(path.read_text() for path in files[1:])
    assert "archived/unavailable" in docs
    assert "Silo" in docs
    assert "MinIO" in docs
