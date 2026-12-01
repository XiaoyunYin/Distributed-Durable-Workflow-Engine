#!/usr/bin/env python3
"""Check repository-local Markdown links without requiring network access."""

from __future__ import annotations

import re
import subprocess
import sys
from collections.abc import Iterator
from pathlib import Path
from urllib.parse import parse_qs, unquote, urlsplit

LINK_RE = re.compile(r"(?<!!)\[[^\]]*\]\((<[^>]+>|[^)]+)\)")
HEADING_RE = re.compile(r"^#{1,6}\s+(.+?)\s*#*\s*$")
LINE_ANCHOR_RE = re.compile(r"L([0-9]+)(?:-L([0-9]+))?")
REMOTE_SCHEMES = {"http", "https", "mailto", "tel", "data"}

FENCE_RE = re.compile(r"^([ \t]*)(`{3,}|~{3,})(.*)$")
LIST_ITEM_RE = re.compile(r"^[ \t]*(?:[-+*]|[0-9]{1,9}[.)])[ \t]+")
QUOTE_RE = re.compile(r"^(?: {0,3}>[ \t]?)+")
BACKTICKS_RE = re.compile(r"(\\*)`+")
PARAGRAPH_BREAK_RE = re.compile(r"\n[ \t]*(?:\n|$)")


def prose_lines(contents: str) -> Iterator[str]:
    """Replace fenced blocks with blank lines so spans cannot cross them."""
    fence: tuple[str, int, int] | None = None
    for line in contents.expandtabs(4).splitlines():
        quote = QUOTE_RE.match(line)
        body = line[quote.end() :] if quote else line
        depth = quote[0].count(">") if quote else 0
        match = FENCE_RE.fullmatch(body)
        if fence is not None:
            marker, fence_depth, indent = fence
            body_indent = len(body) - len(body.lstrip())
            if depth < fence_depth or (indent and body.strip() and body_indent < indent):
                fence = None
            else:
                if (
                    depth == fence_depth
                    and match
                    and len(match[1]) <= indent + 3
                    and match[2].startswith(marker)
                    and not match[3].strip()
                ):
                    fence = None
                yield ""
                continue
        item = LIST_ITEM_RE.match(body)
        if item:
            match = FENCE_RE.fullmatch(body[item.end() :])
        if match and (match[2][0] == "~" or "`" not in match[3]):
            indent = item.end() if item else len(match[1]) if len(match[1]) > 3 else 0
            fence = (match[2], depth, indent)
            yield ""
        else:
            yield line


def mask_inline_code(prose: str) -> str:
    """Mask code spans while keeping surrounding link syntax, including code in labels."""
    runs = [
        (match.end(1), match.end(), len(match[1]) % 2) for match in BACKTICKS_RE.finditer(prose)
    ]
    next_end: dict[int, int] = {}
    closings = []
    for start, end, escaped in reversed(runs):
        closings.append(next_end.get(end - start - escaped))
        next_end[end - start] = end

    parts = []
    cursor = 0
    for (start, _, escaped), close in zip(runs, reversed(closings), strict=True):
        if start < cursor or close is None:
            continue
        start += escaped
        parts.append(prose[cursor:start])
        parts.append(" " * (close - start))
        cursor = close
    parts.append(prose[cursor:])
    return "".join(parts)


def link_targets(contents: str) -> Iterator[str]:
    for paragraph in PARAGRAPH_BREAK_RE.split("\n".join(prose_lines(contents))):
        for match in LINK_RE.finditer(mask_inline_code(paragraph)):
            yield match[1].strip()


def github_slug(text: str) -> str:
    text = re.sub(r"`([^`]*)`", r"\1", text).lower()
    text = re.sub(r"<[^>]+>", "", text)
    text = re.sub(r"[^\w\- ]", "", text, flags=re.UNICODE)
    return re.sub(r"\s+", "-", text.strip())


def heading_ids(path: Path) -> set[str]:
    seen: dict[str, int] = {}
    ids: set[str] = set()
    for line in prose_lines(path.read_text(encoding="utf-8")):
        match = HEADING_RE.match(line)
        if not match:
            continue
        base = github_slug(match.group(1))
        count = seen.get(base, 0)
        ids.add(base if count == 0 else f"{base}-{count}")
        seen[base] = count + 1
    return ids


def markdown_files(root: Path) -> list[Path]:
    result = subprocess.run(
        [
            "git",
            "ls-files",
            "--cached",
            "--others",
            "--deduplicate",
            "--exclude-standard",
            "--",
            "*.md",
        ],
        cwd=root,
        check=True,
        capture_output=True,
        text=True,
    )
    return [root / line for line in result.stdout.splitlines() if line.endswith(".md")]


def main() -> int:
    root = Path(__file__).resolve().parents[1]
    try:
        files = markdown_files(root)
    except (OSError, subprocess.CalledProcessError) as exc:
        print(f"cannot enumerate Markdown files with git: {exc}", file=sys.stderr)
        return 2

    errors: list[str] = []
    checked = 0
    slug_cache: dict[Path, set[str]] = {}
    line_counts: dict[Path, int] = {}
    for source in files:
        if not source.is_file():
            continue
        try:
            contents = source.read_text(encoding="utf-8")
        except UnicodeDecodeError as exc:
            errors.append(f"{source.relative_to(root)}: not UTF-8: {exc}")
            continue
        for target in link_targets(contents):
            if target.startswith("<") and target.endswith(">"):
                target = target[1:-1]
            parsed = urlsplit(target)
            if parsed.scheme.lower() in REMOTE_SCHEMES or target.startswith("//"):
                continue
            checked += 1
            relative = unquote(parsed.path)
            destination = (source.parent / relative).resolve() if relative else source.resolve()
            try:
                destination.relative_to(root)
            except ValueError:
                errors.append(f"{source.relative_to(root)}: link escapes repository: {target}")
                continue
            if not destination.exists():
                errors.append(f"{source.relative_to(root)}: missing local target: {target}")
                continue
            if parsed.fragment and destination.is_file():
                fragment = unquote(parsed.fragment)
                anchor = LINE_ANCHOR_RE.fullmatch(fragment)
                plain = "1" in parse_qs(parsed.query).get("plain", [])
                if anchor and (destination.suffix.lower() != ".md" or plain):
                    if destination not in line_counts:
                        line_counts[destination] = len(destination.read_bytes().splitlines())
                    try:
                        first = int(anchor[1])
                        last = int(anchor[2] or anchor[1])
                    except ValueError:
                        first, last = 0, 0
                    if not 1 <= first <= last <= line_counts[destination]:
                        errors.append(
                            f"{source.relative_to(root)}: line anchor #{fragment} out of range in "
                            f"{destination.relative_to(root)}"
                        )
                    continue
                if destination not in slug_cache:
                    slug_cache[destination] = heading_ids(destination)
                ids = slug_cache[destination]
                if fragment not in ids:
                    errors.append(
                        f"{source.relative_to(root)}: missing heading #{fragment} in "
                        f"{destination.relative_to(root)}"
                    )

    if errors:
        print("Public Markdown link check FAILED:")
        print("\n".join(f"- {error}" for error in errors))
        return 1
    print(
        "Public Markdown link check PASS: "
        f"{checked} local links across {len(files)} Markdown files."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
