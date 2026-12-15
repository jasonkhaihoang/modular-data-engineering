import json

from shipping_mart.generate.cli import main
from shipping_mart.generate.generator import generate_all


def test_deterministic_same_seed():
    a = generate_all(7, "tiny")
    b = generate_all(7, "tiny")
    a.pop("_manifest")
    b.pop("_manifest")
    assert a == b


def test_different_seeds_differ():
    a = generate_all(7, "tiny")
    b = generate_all(8, "tiny")
    assert a["vessels"] != b["vessels"]


def test_faults_injected():
    data = generate_all(7, "tiny")
    manifest = data.pop("_manifest")
    assert manifest["null_key"] > 0
    assert manifest["invalid_locode"] > 0
    assert any(r["port"] == "XXXXX" for r in data["container_events"])
    assert any(r["teu"] <= 0 for r in data["container_events"])
    assert any(r["event_time"] == "not-a-timestamp" for r in data["container_events"])


def test_cli_writes_parquet_and_manifest(tmp_path):
    counts = main(["--seed", "7", "--scale", "tiny", "--raw-dir", str(tmp_path)])
    assert set(counts) == {"vessels", "voyages", "container_events", "cppi"}
    assert all(c > 0 for c in counts.values())
    manifest = json.loads((tmp_path / "dirty_manifest.json").read_text())
    assert manifest["seed"] == 7
    assert manifest["null_key"] > 0
    for entity in counts:
        assert (tmp_path / entity).exists()
