"""AC-1, AC-9, TC-1, TC-2: shipping generator pure logic — determinism and injected faults."""
import pytest

from shipping.generate import FAULTS
from shipping.generate.generator import generate_all


@pytest.mark.tc("TC-1")
def test_deterministic_same_seed():
    """TC-1: same seed twice yields equal raw shipping frames."""
    assert generate_all(7, "tiny") == generate_all(7, "tiny")


@pytest.mark.tc("TC-1")
def test_different_seeds_differ():
    """TC-1: seed 8 differs from seed 7."""
    assert generate_all(7, "tiny")["vessels"] != generate_all(8, "tiny")["vessels"]


@pytest.mark.tc("TC-2")
def test_faults_injected():
    """TC-2: dirty-data manifest counts every injected fault; dirty rows present."""
    data = generate_all(7, "tiny")
    manifest = data["_manifest"]
    assert set(manifest) == set(FAULTS)
    for fault in FAULTS:
        assert manifest[fault] > 0, fault
    vessels = data["vessels"]
    assert len(vessels) > len({row["vessel_id"] for row in vessels})
    assert any(row["vessel_id"] is None for row in data["voyages"])
    events = data["container_events"]
    assert "XXXXX" in {row["port"] for row in events}
    assert any(row["teu"] is not None and row["teu"] <= 0 for row in events)
    assert any(row["event_time"] == "not-a-timestamp" for row in events)
    assert any(row["dep_actual"] > row["arr_actual"] for row in data["voyages"])
