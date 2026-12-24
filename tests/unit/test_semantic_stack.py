"""M4 stack wiring and runbook checks (TC-75, AC-30).

Offline/static checks only: the live stack health and dashboard provisioning
are covered by ``tests/behavior/service/test_semantic_stack.py``. These checks
prove the local Compose wiring starts Cube/Superset/Grafana, the offline
semantic suite needs no services, and the runbook documents the local flow.
"""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml

REPO = Path(__file__).resolve().parents[2]
RUNBOOK = REPO / "docs" / "runbooks" / "m4-semantic-stack.md"


@pytest.mark.tc("TC-75")
def test_semantic_stack_wiring_starts_cube_superset_and_grafana():
    """TC-75, AC-30: semantic-up starts UC/Trino/Cube/Superset/provisioning/Grafana."""
    compose = yaml.safe_load((REPO / "docker-compose.yml").read_text())
    services = compose["services"]
    for name in ("unitycatalog", "trino", "cube", "superset", "superset-provision", "grafana"):
        assert name in services, name
    assert "metabase" not in services
    assert services["superset"]["depends_on"]["cube"]["condition"] == "service_healthy"
    assert (
        services["superset-provision"]["depends_on"]["superset"]["condition"]
        == "service_healthy"
    )
    assert services["grafana"]["depends_on"]["cube"]["condition"] == "service_healthy"
    assert services["grafana"]["image"] == "grafana/grafana:11.6.0"
    assert services["grafana"]["healthcheck"]["test"]
    assert services["superset"]["healthcheck"]["test"]

    makefile = (REPO / "Makefile").read_text()
    semantic_up_line = makefile.split("semantic-up:", 1)[1].splitlines()[1]
    for service in ("unitycatalog", "trino", "cube", "superset", "superset-provision", "grafana"):
        assert service in semantic_up_line, service
    assert "semantic-up: semantic-models bi-grafana-dashboards" in makefile
    assert "scripts/worktree-compose.sh stop cube superset grafana" in makefile
    assert "bi-grafana-dashboards:" in makefile
    assert "bi-governed-provision:" in makefile
    assert "bi-prototype-cleanup:" in makefile


@pytest.mark.tc("TC-75")
def test_offline_semantic_tests_do_not_require_services():
    """TC-75, AC-30: offline Ossie/generation tests carry no service marker."""
    offline_files = [
        REPO / "tests" / "contract" / "test_semantic_models.py",
        REPO / "tests" / "unit" / "test_semantic_generation.py",
        REPO / "tests" / "unit" / "test_semantic_runtime.py",
    ]
    for path in offline_files:
        text = path.read_text()
        assert "pytest.mark.service" not in text, path
        assert "pytestmark = pytest.mark.service" not in text, path
    makefile = (REPO / "Makefile").read_text()
    semantic_test = makefile.split("semantic-test:", 1)[1].splitlines()[1]
    for expected in (
        "tests/contract/test_semantic_models.py",
        "tests/unit/test_semantic_generation.py",
        "tests/unit/test_semantic_runtime.py",
    ):
        assert expected in semantic_test, expected


@pytest.mark.tc("TC-75")
def test_ci_and_makefile_exercise_all_semantic_service_tests():
    """TC-75, AC-30: CI starts Cube/Superset/provisioner/Grafana; make target runs all semantic service tests."""
    workflow = yaml.safe_load((REPO / ".github" / "workflows" / "ci.yml").read_text())
    steps = workflow["jobs"]["test-behavior"]["steps"]
    runs = "\n".join(str(step.get("run", "")) for step in steps)

    assert "make semantic-models ENV=dev" in runs
    assert "make run-finance SCALE=small" in runs
    assert "make bi-grafana-dashboards" in runs
    assert (
        "make streaming-rt DOMAIN=shipping PRODUCT=gold_port_performance_rt" in runs
    )
    assert (
        "make streaming-rt DOMAIN=finance PRODUCT=gold_document_late_presentation_ops_rt"
        in runs
    )
    semantic_starts = [
        str(step.get("run", ""))
        for step in steps
        if "docker compose up -d" in str(step.get("run", ""))
        and "cube" in str(step.get("run", ""))
    ]
    assert semantic_starts, "CI test-behavior has no semantic stack start step"
    for service in ("cube", "superset", "superset-provision", "grafana"):
        assert service in semantic_starts[0], service
    assert "http://localhost:18088/health" in runs
    assert "http://localhost:3000/api/health" in runs
    assert "Wait for Superset provisioning" in [str(step.get("name", "")) for step in steps]
    provision_wait = next(
        str(step.get("run", ""))
        for step in steps
        if step.get("name") == "Wait for Superset provisioning"
    )
    assert "superset-provision" in provision_wait
    assert "State.ExitCode" in provision_wait

    makefile = (REPO / "Makefile").read_text()
    target_lines = makefile.split("semantic-service-test:", 1)[1].splitlines()[1:]
    target: list[str] = []
    for line in target_lines:
        if not line.startswith(("\t", " ")):
            break
        target.append(line)
    target_text = "\n".join(target)
    for path in (
        "tests/behavior/service/test_cube_semantic.py",
        "tests/behavior/service/test_superset_governed_dashboards.py",
        "tests/behavior/service/test_grafana_rt_dashboards.py",
        "tests/behavior/service/test_semantic_stack.py",
    ):
        assert path in target_text, path


@pytest.mark.tc("TC-75")
def test_m4_runbook_covers_generation_stack_dashboards_and_m5_limits():
    """TC-75, AC-30: runbook covers generation, startup, provisioning, gate and M5 limits."""
    assert RUNBOOK.is_file()
    text = RUNBOOK.read_text()
    for heading in (
        "## 1. Prerequisites",
        "## 2. Generate models and dashboard definitions",
        "## 3. Start the stack and provision dashboards",
        "## 4. Verify the semantic path",
        "## 5. Visual-gate reproduction and cleanup",
        "## 6. Stop / clean up",
        "## 7. Known M5 limits (not faked locally)",
    ):
        assert heading in text, heading
    for command in (
        "make semantic-models",
        "make bi-grafana-dashboards",
        "make semantic-up",
        "make bi-governed-provision",
        "make bi-prototype-up",
        "make bi-prototype-provision",
        "make bi-prototype-cleanup",
        "make semantic-down",
    ):
        assert command in text, command
    for endpoint in ("localhost:8082", "localhost:8081", "localhost:4000", "localhost:15432", "localhost:18088", "localhost:3000"):
        assert endpoint in text, endpoint
    for limit in ("Entra ID", "OIDC", "MinIO", "credential vending"):
        assert limit in text, limit
    for dashboard in (
        "shipping-rt-operations",
        "finance-rt-operations",
        "shipping_line_responsible",
    ):
        assert dashboard in text, dashboard

    architecture = (REPO / "docs" / "design" / "master" / "architecture.md").read_text()
    assert "runbooks/m4-semantic-stack.md" in architecture
    repo_map = (REPO / "docs" / "REPO_MAP.md").read_text()
    assert "runbooks/m4-semantic-stack.md" in repo_map
