"""Credential scanning shared by J4 host diagnostics and worker startup."""

from __future__ import annotations

import base64
import json
import re
from collections.abc import Iterable, Mapping
from typing import Any
from urllib.parse import quote

REDACTED = "<redacted>"
TAIL_BYTES = 4096
PRIVATE_KEY = re.compile(
    r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----.*?(?:-----END [A-Z0-9 ]*PRIVATE KEY-----|\Z)",
    re.DOTALL,
)
ASSIGNMENT = re.compile(
    r"(?i)\b(?:authorization|password|passwd|token|client[-_]secret|api[-_]key)"
    r"\s*[:=]\s*(?:bearer\s+|basic\s+)?(?:\"[^\"]*\"|'[^']*'|[^\s,;]+)"
)
SECRET_ENV_KEY = re.compile(r"TOKEN|SECRET|PASSWORD|PASSWD|KEY|CREDENTIAL|AUTH|DSN|COOKIE|SESSION")
PUBLIC_ENV_KEYS = {"PATH", "KUBECONFIG", "GITHUB_REPOSITORY", "GITHUB_RUN_ID", "GITHUB_SHA"}
# Match explicit path syntax on both the Linux runner and Windows.
FILESYSTEM_PATH = re.compile(r"^(?:[A-Za-z]:|[\\/]|\.{1,2}[\\/]|~[\\/])")

CREDENTIAL_PATTERN = re.compile(
    rb"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----|SCRAM-SHA-256\$\d+:"
    rb"|eyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}"
)


def secret_environment(env: Mapping[str, str]) -> Iterable[tuple[str, str]]:
    for name, value in env.items():
        key = name.upper()
        if not value or key in PUBLIC_ENV_KEYS:
            continue
        if (
            key in {"GH_TOKEN", "GITHUB_TOKEN"}
            or SECRET_ENV_KEY.search(key)
            or (len(value) >= 16 and not FILESYSTEM_PATH.match(value))
        ):
            yield key, value


class Scan:
    def __init__(self, values: Iterable[str] = ()) -> None:
        self.values = tuple(values)
        private: set[str] = set()
        for value in self.values:
            if value:
                private.update((value, base64.b64encode(value.encode()).decode()))
                private.add(quote(value, safe=""))
                private.add(json.dumps(value)[1:-1])
                private.update(line for line in value.splitlines() if line.strip())
        tokens = sorted(private, key=lambda value: (-len(value), value))
        self.echoes = (
            re.compile(
                "|".join(
                    re.escape(token)
                    if len(token) >= 8
                    else r"(?<![\w-])" + re.escape(token) + r"(?![\w-])"
                    for token in tokens
                )
            )
            if tokens
            else None
        )

    def text(self, value: str) -> str:
        value = PRIVATE_KEY.sub(REDACTED, value)
        if self.echoes:
            value = self.echoes.sub(REDACTED, value)
        value = ASSIGNMENT.sub(REDACTED, value)
        return "".join(
            REDACTED + ("\n" if line.endswith("\n") else "")
            if CREDENTIAL_PATTERN.search(line.encode())
            else line
            for line in value.splitlines(keepends=True)
        )

    def tail(
        self, value: str | bytes | None, *, limit: int = TAIL_BYTES, lines: int | None = None
    ) -> str:
        if isinstance(value, bytes):
            value = value.decode("utf-8", errors="replace")
        safe = self.text(value or "")
        if lines is not None:
            safe = "".join(safe.splitlines(keepends=True)[-lines:])
        return safe.encode()[-limit:].decode("utf-8", errors="ignore")

    def json(self, value: Any) -> Any:
        if isinstance(value, str):
            return self.text(value)
        if isinstance(value, list):
            return [self.json(item) for item in value]
        if isinstance(value, dict):
            return {key: self.json(item) for key, item in value.items()}
        return value
