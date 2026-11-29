"""Check GitHub line anchors and rendered Markdown heading anchors."""

from __future__ import annotations

import runpy
from pathlib import Path

import pytest

CHECKER = Path(__file__).resolve().parents[1] / "scripts" / "check-public-links.py"


@pytest.mark.parametrize(
    ("link", "problem"),
    [
        ("source.py#L3", ""),
        ("source.py#L1-L3", ""),
        ("source.py#L0", "out of range"),
        ("source.py#L4", "out of range"),
        ("source.py#L2-L4", "out of range"),
        ("source.py#L3-L1", "out of range"),
        ("protocol.md#section", ""),
        ("protocol.md#L1-L3", "missing heading"),
        ("protocol.md?plain=1#L1-L3", ""),
        ("protocol.md?plain=1#L3-L4", "out of range"),
        ("empty.py#L1", "out of range"),
    ],
)
def test_public_links_validate_line_and_heading_anchors(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    link: str,
    problem: str,
) -> None:
    readme = tmp_path / "README.md"
    readme.write_text(f"[Reference]({link})\n", encoding="utf-8")
    (tmp_path / "source.py").write_bytes(b"one\r\ntwo\r\nthree")
    (tmp_path / "protocol.md").write_bytes(b"## Section\n\ntext\n")
    (tmp_path / "empty.py").touch()
    main = runpy.run_path(str(CHECKER))["main"]
    monkeypatch.setitem(main.__globals__, "__file__", str(tmp_path / "scripts" / CHECKER.name))
    monkeypatch.setitem(main.__globals__, "markdown_files", lambda _root: [readme])
    assert main() == bool(problem)
    assert (problem or "PASS") in capsys.readouterr().out
