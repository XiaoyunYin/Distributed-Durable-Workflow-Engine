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
def test_links_in_prose_skip_code(markdown, targets):
    assert list(checker.link_targets(markdown)) == targets


def test_checker_reports_only_real_broken_links(tmp_path, monkeypatch, capsys):
    start = tmp_path / "start.md"
    target = tmp_path / "target.md"
    start.write_text(
        "```powershell\n[long](Read-Host run)\n```\n"
        "`[inline](ignore.md)`\n"
        "[`Good`](target.md#real-code)\n"
        "[Bad fragment](target.md#fake)\n"
        "[Broken](missing.md)\n",
        encoding="utf-8",
    )
    target.write_text("```md\n# Fake\n```\n\n# Real `code`\n", encoding="utf-8")
    monkeypatch.setattr(checker, "__file__", str(tmp_path / "scripts" / SCRIPT.name))
    monkeypatch.setattr(checker, "markdown_files", lambda _: [start, target])

    assert checker.main() == 1
    errors = capsys.readouterr().out
    assert "missing heading #fake" in errors
    assert "missing local target: missing.md" in errors
    assert "Read-Host" not in errors
    assert "ignore.md" not in errors
    assert "#real-code" not in errors
