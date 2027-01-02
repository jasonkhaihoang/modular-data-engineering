"""TC-95, TC-101: streaming checkpoint offsets on local disk and in an object store."""

from __future__ import annotations

import json

import pytest

from data_platform.streaming.checkpoint import StreamCheckpoint, rewind_idle_offset

REMOTE = "s3a://lake/finance/_streaming/checkpoints/queue-rt"


class DictObjectStore:
    def __init__(self):
        self.texts: dict[str, str] = {}

    def put_text(self, uri, text, *, content_type="application/json"):
        self.texts[uri] = text

    def has_entries(self, uri):
        return any(key.startswith(f"{uri}/") for key in self.texts)

    def list_texts(self, uri, *, suffix=".json"):
        return {
            key.rsplit("/", 1)[-1]: text
            for key, text in self.texts.items()
            if key.startswith(f"{uri}/") and (suffix is None or key.endswith(suffix))
        }


def _offset_text(version: int) -> str:
    return "v1\n{}\n" + json.dumps({"reservoirVersion": version, "index": -100}) + "\n"


@pytest.mark.tc("TC-95")
def test_idle_offset_rewinds_only_one_past_latest():
    rewound = rewind_idle_offset(_offset_text(8), 7)
    assert rewound is not None
    lines = rewound.splitlines()
    assert lines[:2] == ["v1", "{}"]
    assert json.loads(lines[-1]) == {"reservoirVersion": 7, "index": -100}
    for version in (6, 7):
        assert rewind_idle_offset(_offset_text(version), 7) is None
    for text in ("", "v1\nnot-json\n", "v1\n-\n", "v1\n[]\n"):
        assert rewind_idle_offset(text, 7) is None


@pytest.mark.tc("TC-95")
def test_idle_offset_rejects_source_history_reset():
    with pytest.raises(ValueError, match="recreated"):
        rewind_idle_offset(_offset_text(9), 7)


@pytest.fixture(params=["local", "remote"])
def checkpoint(request, tmp_path):
    """An empty checkpoint and a function that adds a raw offset file to it."""
    if request.param == "remote":
        store = DictObjectStore()
        return StreamCheckpoint(REMOTE, store), lambda name, text: store.put_text(
            f"{REMOTE}/offsets/{name}", text
        )

    def add(name, text):
        (tmp_path / "offsets").mkdir(exist_ok=True)
        (tmp_path / "offsets" / name).write_text(text)

    return StreamCheckpoint(tmp_path), add


@pytest.mark.tc("TC-101")
def test_latest_offset_is_the_highest_batch_and_can_be_replaced(checkpoint):
    saved, add = checkpoint
    assert not saved.has_offsets()
    assert saved.latest_offset() is None
    for name in ("9", "10", "notes.tmp"):
        add(name, f"batch {name}")
    assert saved.has_offsets()
    assert saved.latest_offset() == ("10", "batch 10")
    saved.replace_offset("10", "rewound")
    assert saved.latest_offset() == ("10", "rewound")


@pytest.mark.tc("TC-101")
def test_local_binary_checksum_files_are_never_read(tmp_path):
    (tmp_path / "offsets").mkdir()
    (tmp_path / "offsets" / "0").write_text("old")
    (tmp_path / "offsets" / ".0.crc").write_bytes(b"crc\x00\xd0\x11")
    assert StreamCheckpoint(tmp_path).latest_offset() == ("0", "old")


@pytest.mark.tc("TC-101")
def test_remote_checkpoint_requires_an_object_store():
    with pytest.raises(ValueError, match="object store is required"):
        StreamCheckpoint(REMOTE)
