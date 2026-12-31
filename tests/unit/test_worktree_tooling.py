"""Retro item 3: worktree bootstrap and Compose isolation tooling."""

from __future__ import annotations

import os
import shutil
import subprocess
from pathlib import Path

import yaml

REPO = Path(__file__).resolve().parents[2]
SETUP_SCRIPT = REPO / "scripts" / "worktree-setup.sh"
COMPOSE_SCRIPT = REPO / "scripts" / "worktree-compose.sh"
OVERRIDE_FILE = REPO / "docker-compose.worktree.yml"


def _executable(path: Path, body: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(body)
    path.chmod(path.stat().st_mode | 0o111)


def _git(repo: Path, *args: str) -> subprocess.CompletedProcess:
    return subprocess.run(
        ["git", *args],
        cwd=repo,
        check=True,
        capture_output=True,
        text=True,
    )


def _git_worktree(tmp_path: Path) -> tuple[Path, Path]:
    main = tmp_path / "main"
    main.mkdir()
    (main / "scripts").mkdir()
    for script in (SETUP_SCRIPT, COMPOSE_SCRIPT):
        shutil.copy2(script, main / "scripts" / script.name)
    (main / "src" / "data_platform").mkdir(parents=True)
    (main / "src" / "data_platform" / "__init__.py").write_text("")
    _git(main, "init", "-q")
    _git(main, "config", "user.email", "test@example.com")
    _git(main, "config", "user.name", "Test User")
    _git(main, "add", "scripts", "src")
    _git(main, "commit", "-q", "-m", "initial")
    _executable(main / ".venv" / "bin" / "python", "#!/bin/sh\nexit 0\n")
    worktree = tmp_path / "wt"
    _git(main, "worktree", "add", "-q", "-b", "feature", str(worktree))
    return main, worktree


def test_worktree_scripts_are_executable_and_syntax_valid():
    for script in (
        SETUP_SCRIPT,
        COMPOSE_SCRIPT,
        REPO / "scripts" / "start_cube.sh",
        REPO / "scripts" / "bi_prototype.sh",
    ):
        assert os.access(script, os.X_OK), script
        subprocess.run(["bash", "-n", str(script)], check=True)


def test_worktree_setup_links_main_venv_and_documents_python_path(tmp_path):
    main, worktree = _git_worktree(tmp_path)
    result = subprocess.run(
        [str(worktree / "scripts" / "worktree-setup.sh")],
        cwd=worktree,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr
    assert (worktree / ".venv").is_symlink()
    assert (worktree / ".venv").resolve() == (main / ".venv").resolve()
    assert "worktree ready" in result.stdout
    assert "PYTHONPATH" in result.stdout
    assert "mde-wt-wt" in result.stdout


def test_worktree_compose_isolates_project_and_refuses_second_stack(tmp_path):
    _, worktree = _git_worktree(tmp_path)
    fake_bin = tmp_path / "bin"
    _executable(
        fake_bin / "docker",
        """#!/bin/sh
if [ "$1" = "ps" ]; then
  echo "modular-data-engineering|trino"
  exit 0
fi
if [ "$1" = "compose" ]; then
  echo "fake-compose $*"
  exit 0
fi
exit 0
""",
    )
    env = {
        **os.environ,
        "PATH": f"{fake_bin}:{os.environ['PATH']}",
    }

    project = subprocess.run(
        [str(worktree / "scripts" / "worktree-compose.sh"), "--project-name"],
        cwd=worktree,
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    assert project.stdout.strip() == "mde-wt-wt"

    refused = subprocess.run(
        [str(worktree / "scripts" / "worktree-compose.sh"), "up", "-d", "unitycatalog"],
        cwd=worktree,
        env=env,
        capture_output=True,
        text=True,
    )
    assert refused.returncode != 0
    assert "refusing to start a second Compose stack" in refused.stderr
    assert "modular-data-engineering" in refused.stderr

    override = subprocess.run(
        [str(worktree / "scripts" / "worktree-compose.sh"), "up", "-d", "unitycatalog"],
        cwd=worktree,
        env={**env, "ALLOW_CONCURRENT_STACKS": "1"},
        capture_output=True,
        text=True,
    )
    assert override.returncode == 0, override.stderr
    assert "fake-compose compose up -d unitycatalog" in override.stdout

    stopped = subprocess.run(
        [str(worktree / "scripts" / "worktree-compose.sh"), "down"],
        cwd=worktree,
        env=env,
        capture_output=True,
        text=True,
    )
    assert stopped.returncode == 0, stopped.stderr


def _load_override() -> dict:
    class Loader(yaml.SafeLoader):
        pass

    def construct_override(loader: yaml.Loader, node: yaml.Node) -> list:
        return loader.construct_sequence(node, deep=True)

    Loader.add_constructor("!override", construct_override)
    return yaml.load(OVERRIDE_FILE.read_text(), Loader=Loader)


def test_worktree_compose_override_replaces_ports_with_isolated_defaults():
    services = _load_override()["services"]
    expected = {
        "unitycatalog": ["${WORKTREE_UC_PORT:-18082}:8080"],
        "trino": ["${WORKTREE_TRINO_PORT:-18081}:8080"],
        "cube": [
            "${WORKTREE_CUBE_PORT:-14000}:4000",
            "${WORKTREE_CUBE_SQL_PORT:-15433}:15432",
        ],
        "superset": ["${WORKTREE_SUPERSET_PORT:-28088}:8088"],
        "grafana": ["${WORKTREE_GRAFANA_PORT:-13000}:3000"],
        "spark-thriftserver": ["${WORKTREE_THRIFT_PORT:-11000}:10000"],
        "spark-thriftserver-finance": ["${WORKTREE_THRIFT_FINANCE_PORT:-11001}:10000"],
        "kafka": ["${WORKTREE_KAFKA_PORT:-19092}:9092"],
        "apicurio": ["${WORKTREE_APICURIO_PORT:-18084}:8080"],
        "debezium": ["${WORKTREE_DEBEZIUM_PORT:-18083}:8083"],
        "oltp-shipping": ["${WORKTREE_OLTP_SHIPPING_PORT:-15434}:5432"],
        "oltp-finance": ["${WORKTREE_OLTP_FINANCE_PORT:-15435}:5432"],
        "airflow-webserver": ["${WORKTREE_AIRFLOW_PORT:-18080}:8080"],
    }
    for service, ports in expected.items():
        assert service in services, service
        assert services[service]["ports"] == ports, service
    assert "19092" in services["kafka"]["environment"]["KAFKA_ADVERTISED_LISTENERS"]


def test_makefile_and_scripts_route_compose_through_worktree_wrapper():
    makefile = (REPO / "Makefile").read_text()
    assert "scripts/worktree-compose.sh --profile streaming up -d" in makefile
    assert "scripts/worktree-compose.sh up -d unitycatalog trino cube" in makefile
    assert "scripts/worktree-compose.sh stop cube superset grafana" in makefile
    assert "worktree-compose.sh" in (REPO / "scripts" / "start_cube.sh").read_text()
    assert "worktree-compose.sh" in (REPO / "scripts" / "bi_prototype.sh").read_text()
    plans = (REPO / "docs" / "design" / "standard" / "plans.md").read_text()
    assert "scripts/worktree-setup.sh" in plans
    assert "scripts/worktree-compose.sh" in plans
    assert "ALLOW_CONCURRENT_STACKS" in plans
    skill = (REPO / ".agents" / "skills" / "implement-spec" / "SKILL.md").read_text()
    assert "scripts/worktree-setup.sh" in skill
    assert "scripts/worktree-compose.sh" in skill
