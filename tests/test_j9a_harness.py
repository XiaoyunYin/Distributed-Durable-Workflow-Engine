from __future__ import annotations

import json
import random
import sys
import zipfile
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import j9a_packet  # noqa: E402


def test_j9a_packet_round_trip_and_no_duplicate_extract(tmp_path: Path) -> None:
    source = tmp_path / "input"
    files = source / "evidence"
    files.mkdir(parents=True)
    (files / "status.json").write_text('{"status":"PASS"}', encoding="utf-8")
    (files / "job.json").write_text("witness", encoding="utf-8")
    packet = tmp_path / "result.zip"
    j9a_packet.pack(source, packet)
    target = tmp_path / "output"
    j9a_packet.unpack(packet, target)
    assert (target / "evidence" / "job.json").read_text(encoding="utf-8") == "witness"
    with pytest.raises(FileExistsError):
        j9a_packet.unpack(packet, target)


def test_j9a_over_budget_retains_prior_witness(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(j9a_packet, "CAP", 32 << 10)
    source = tmp_path / "input"
    files = source / "evidence"
    files.mkdir(parents=True)
    (files / "status.json").write_text('{"status":"PASS"}', encoding="utf-8")
    (files / "a.json").write_text("witness", encoding="utf-8")
    (files / "z.bin").write_bytes(random.Random(41).randbytes(64 << 10))
    packet = tmp_path / "result.zip"
    with pytest.raises(ValueError, match="compressed evidence cap"):
        j9a_packet.pack(source, packet)
    assert packet.stat().st_size <= j9a_packet.CAP
    with zipfile.ZipFile(packet) as artifact:
        assert json.loads(artifact.read("evidence/status.json"))["status"] == "INVALID"
        assert artifact.read("evidence/a.json") == b"witness"
        assert "evidence/z.bin" not in artifact.namelist()


@pytest.mark.parametrize("name", ("../outside", "C:outside", r"evidence\..\outside"))
def test_j9a_packet_refuses_path_escape(tmp_path: Path, name: str) -> None:
    artifact = tmp_path / "invalid.zip"
    with zipfile.ZipFile(artifact, "w") as packet:
        packet.writestr(name, "data")
    with pytest.raises(ValueError, match="unsafe"):
        j9a_packet.unpack(artifact, tmp_path / "out")
    assert not (tmp_path / "outside").exists()
