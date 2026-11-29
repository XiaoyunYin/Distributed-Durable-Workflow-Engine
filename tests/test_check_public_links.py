"""Verify that public links in Markdown prose resolve to their intended targets."""

from __future__ import annotations

from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "check-public-links.py"
SPEC = spec_from_file_location("check_public_links", SCRIPT)
assert SPEC is not None and SPEC.loader is not None
checker = module_from_spec(SPEC)
SPEC.loader.exec_module(checker)


@pytest.mark.parametrize(
    ("markdown", "targets"),
    [
        (
            "Before [one](1.md)\n\n```powershell\n"
            '[long](Read-Host "Exact run ID")\n'
            "```\n\nAfter [two](2.md)",
            ["1.md", "2.md"],
        ),
        (
            "~~~text\n```\n~ ~\n[hidden](bad.md)\n"
            "~~~ still code\n[hidden](bad.md)\n~~~~\n[next](ok.md)",
            ["ok.md"],
        ),
        (
            "  ````text\n```\n[hidden](bad.md)\n   `````\n[next](ok.md)",
            ["ok.md"],
        ),
        ("[before](ok.md)\n```text\n[hidden](bad.md)", ["ok.md"]),
        ("> ```text\n> [hidden](bad.md)\n> ```\n> [quoted](ok.md)", ["ok.md"]),
        ("> ```text\n> [hidden](bad.md)\n\n[unquoted](ok.md)", ["ok.md"]),
        ("1. ```text\n   [hidden](bad.md)\n   ```\n\n[after](ok.md)", ["ok.md"]),
        ("`[hidden](bad.md)` and [`[label]`](ok.md)", ["ok.md"]),
        ("``one ` [hidden](bad.md)\n two`` and [next](ok.md)", ["ok.md"]),
        (r"\`literal [next](ok.md)", ["ok.md"]),
        (r"\\`[hidden](bad.md)` then [next](ok.md)", ["ok.md"]),
        ("`unmatched\n\n[next](ok.md) `unmatched", ["ok.md"]),
    ],
)
def test_links_in_prose_skip_code(markdown: str, targets: list[str]) -> None:
    assert list(checker.link_targets(markdown)) == targets


def test_checker_reports_only_real_broken_links(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    start = tmp_path / "start.md"
    target = tmp_path / "target.md"
    start.write_text(
        "```powershell\n[long](Read-Host run)\n```\n"
        "`[inline](ignore.md)`\n"
        "`[Inline range](source.py#L4)`\n"
        "[`Good`](target.md#real-code)\n"
        "[Bad fragment](target.md#fake)\n"
        "[Valid range](source.py#L1-L2)\n"
        "[Bad range](source.py#L1-L3)\n"
        "[Broken](missing.md)\n",
        encoding="utf-8",
    )
    target.write_text("```md\n# Fake\n```\n\n# Real `code`\n", encoding="utf-8")
    (tmp_path / "source.py").write_bytes(b"one\ntwo\n")
    monkeypatch.setattr(checker, "__file__", str(tmp_path / "scripts" / SCRIPT.name))
    monkeypatch.setattr(checker, "markdown_files", lambda _: [start, target])

    assert checker.main() == 1
    errors = capsys.readouterr().out
    assert "missing heading #fake" in errors
    assert "line anchor #L1-L3 out of range" in errors
    assert "missing local target: missing.md" in errors
    assert "Read-Host" not in errors
    assert "ignore.md" not in errors
    assert "#L4" not in errors
    assert "#real-code" not in errors
    assert "#L1-L2" not in errors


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
    monkeypatch.setattr(checker, "__file__", str(tmp_path / "scripts" / SCRIPT.name))
    monkeypatch.setattr(checker, "markdown_files", lambda _: [readme])

    assert checker.main() == bool(problem)
    assert (problem or "PASS") in capsys.readouterr().out
