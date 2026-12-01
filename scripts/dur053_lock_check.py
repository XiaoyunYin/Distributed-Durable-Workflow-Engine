#!/usr/bin/env python3
"""Verify that every externally pulled K3 image digest exists in its registry."""

from __future__ import annotations

import argparse
import hashlib
import io
import json
import re
import sys
import tarfile
import time
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qsl, urlencode, urlparse
from urllib.request import Request, urlopen

ACCEPT = ", ".join(
    (
        "application/vnd.oci.image.index.v1+json",
        "application/vnd.docker.distribution.manifest.list.v2+json",
        "application/vnd.oci.image.manifest.v1+json",
        "application/vnd.docker.distribution.manifest.v2+json",
    )
)
DIGEST = re.compile(r"sha256:[0-9a-f]{64}\Z")
ROOT = Path(__file__).resolve().parents[1]
MAX_ATTEMPTS = 3
BACKOFF_SECONDS = 1.0
# 618 is the status the release-asset CDN returns for an expired signed redirect.
TRANSIENT_STATUSES = frozenset({429, 618})


class FetchError(RuntimeError):
    """A fetch that failed after retries; records how many attempts were made."""

    def __init__(self, message: str, attempts: int):
        super().__init__(message)
        self.attempts = attempts


def is_transient(error: BaseException) -> bool:
    """Return whether a fetch error is worth re-requesting the original URL."""
    if isinstance(error, HTTPError):
        return error.code in TRANSIENT_STATUSES or error.code >= 500
    return isinstance(error, (URLError, TimeoutError))


def fetch_with_retry[T](
    fetch: Callable[[], T],
    sleep: Callable[[float], object] = time.sleep,
    attempts: int = MAX_ATTEMPTS,
) -> tuple[T, int]:
    """Run `fetch` (which re-requests the original URL), retrying transient errors only."""
    for attempt in range(1, attempts + 1):
        try:
            return fetch(), attempt
        except (HTTPError, URLError, TimeoutError) as error:
            if not is_transient(error) or attempt == attempts:
                raise FetchError(str(error), attempt) from error
            sleep(BACKOFF_SECONDS * 2 ** (attempt - 1))
    raise AssertionError("unreachable: attempts must be positive")  # pragma: no cover


def manifest_parts(reference: str) -> tuple[str, str, str]:
    """Return registry host, repository path and digest from a pinned image."""
    if "@" not in reference:
        raise ValueError(f"image is not digest pinned: {reference}")
    name, digest = reference.rsplit("@", 1)
    if not DIGEST.fullmatch(digest):
        raise ValueError(f"invalid image digest: {reference}")
    first, separator, rest = name.partition("/")
    if not separator:
        registry, repository = "docker.io", first
    elif "." in first or ":" in first or first == "localhost":
        registry, repository = first, rest
    else:
        registry, repository = "docker.io", name
    path, slash, leaf = repository.rpartition("/")
    leaf = leaf.split(":", 1)[0]
    repository = f"{path}{slash}{leaf}"
    if registry == "docker.io":
        registry = "registry-1.docker.io"
    return registry, repository, digest


class RegistryClient:
    """Minimal anonymous Docker Registry v2 client with injectable HTTP opener."""

    def __init__(
        self,
        opener: Callable[..., object] = urlopen,
        sleep: Callable[[float], object] = time.sleep,
    ):
        self.opener = opener
        self.sleep = sleep
        self.tokens: dict[tuple[str, str], str] = {}

    def _open(self, request: Request) -> object:
        return self.opener(request, timeout=20)  # type: ignore[call-arg]

    def _token(self, host: str, challenge: str, repository: str = "") -> str:
        match = re.match(r"Bearer\s+(.+)", challenge, re.IGNORECASE)
        if not match:
            raise ValueError(f"unsupported registry authentication challenge from {host}")
        values = dict(re.findall(r'(\w+)="([^"]*)"', match.group(1)))
        realm = values.get("realm")
        if not realm or urlparse(realm).scheme != "https":
            raise ValueError(f"invalid registry token realm from {host}")
        query = dict(parse_qsl(urlparse(realm).query))
        for key in ("service", "scope"):
            if values.get(key):
                query[key] = values[key]
        token_url = realm.split("?", 1)[0] + "?" + urlencode(query)

        def fetch() -> bytes:
            response = self._open(Request(token_url, headers={"Accept": "application/json"}))
            return response.read()  # type: ignore[attr-defined,no-any-return]

        try:
            body, _ = fetch_with_retry(fetch, self.sleep)
        except FetchError as error:
            raise FetchError(
                f"registry token request failed for {host}/{repository} "
                f"after {error.attempts} attempt(s): {error}",
                error.attempts,
            ) from error
        data = json.loads(body)
        token = data.get("token") or data.get("access_token")
        if not isinstance(token, str) or not token:
            raise ValueError(f"registry returned no anonymous pull token for {host}")
        return token

    def _head_once(self, url: str, headers: dict[str, str]) -> tuple[int, dict[str, str]]:
        """Send one manifest HEAD; transient errors propagate, other HTTP statuses return."""
        try:
            response = self._open(Request(url, method="HEAD", headers=headers))
        except HTTPError as error:
            if is_transient(error):
                raise
            return error.code, dict(error.headers.items())
        return response.status, dict(response.headers.items())  # type: ignore[attr-defined]

    def _head_with_retry(
        self, registry: str, repository: str, url: str, headers: dict[str, str]
    ) -> tuple[int, dict[str, str]]:
        try:
            result, _ = fetch_with_retry(lambda: self._head_once(url, headers), self.sleep)
        except FetchError as error:
            raise FetchError(
                f"registry manifest request failed for {registry}/{repository} "
                f"after {error.attempts} attempt(s): {error}",
                error.attempts,
            ) from error
        return result

    def head(self, registry: str, repository: str, reference: str) -> tuple[int, dict[str, str]]:
        url = f"https://{registry}/v2/{repository}/manifests/{reference}"
        headers = {"Accept": ACCEPT}
        token_key = (registry, repository)
        token = self.tokens.get(token_key)
        if token:
            headers["Authorization"] = f"Bearer {token}"
        status, response_headers = self._head_with_retry(registry, repository, url, headers)
        challenge = {key.lower(): value for key, value in response_headers.items()}.get(
            "www-authenticate"
        )
        if status == 401 and challenge:
            token = self._token(registry, challenge, repository)
            self.tokens[token_key] = token
            headers["Authorization"] = f"Bearer {token}"
            status, response_headers = self._head_with_retry(registry, repository, url, headers)
        return status, response_headers


def locked_references(lock: dict[str, object]) -> list[tuple[str, str]]:
    images = lock.get("images")
    if not isinstance(images, dict):
        raise ValueError("lock has no images object")
    result = [(str(name), str(reference)) for name, reference in images.items()]
    node = lock.get("node")
    if not isinstance(node, str):
        raise ValueError("lock has no kind node image")
    result.append(("kind node", node))
    return result


def verify(lock: dict[str, object], client: RegistryClient) -> list[dict[str, object]]:
    results = []
    for name, image in locked_references(lock):
        host, repository, digest = manifest_parts(image)
        status, headers = client.head(host, repository, digest)
        results.append(
            {
                "name": name,
                "reference": image,
                "registry": host,
                "repository": repository,
                "digest": digest,
                "http_status": status,
                "registry_digest_header": headers.get("Docker-Content-Digest")
                or headers.get("docker-content-digest"),
                "ok": status == 200,
            }
        )
    return results


def verify_archives(
    lock: dict[str, Any],
    opener: Callable[..., Any] = urlopen,
    sleep: Callable[[float], object] = time.sleep,
) -> list[dict[str, Any]]:
    """Verify executable/chart bytes and their declared tar members before use.

    Each archive is fetched with a bounded retry of transient errors only; every
    attempt re-requests the original URL, so a fresh signed redirect is issued.
    A fetch failure becomes a failing row naming the archive instead of aborting.
    """
    results = []
    for name, item in {**lock["tools"], **lock.get("artifacts", {})}.items():
        member = item["member"]
        row: dict[str, Any] = dict(name=name, url=item["url"], sha256=item["sha256"], member=member)

        def fetch(url: str = item["url"]) -> bytes:
            with opener(url, timeout=60) as response:
                return response.read()  # type: ignore[no-any-return]

        try:
            data, row["attempts"] = fetch_with_retry(fetch, sleep)
        except FetchError as error:
            row.update(ok=False, attempts=error.attempts, error=f"fetch failed: {error}")
            results.append(row)
            continue
        ok = hashlib.sha256(data).hexdigest() == item["sha256"]
        if not ok:
            row["error"] = "sha256 mismatch"
        elif member:
            with tarfile.open(fileobj=io.BytesIO(data), mode="r:gz") as archive:
                matches = [m for m in archive.getmembers() if m.name == member and m.isfile()]
                ok = len(matches) == 1
            if not ok:
                row["error"] = "tar member missing or ambiguous"
        row["ok"] = ok
        results.append(row)
    return results


def write_report(output: Path | None, report: Mapping[str, object]) -> str:
    rendered = json.dumps(report, indent=2) + "\n"
    if output:
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(rendered, encoding="utf-8", newline="\n")
    return rendered


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lock", type=Path, default=ROOT / "deploy/k8s/tools.lock.json")
    parser.add_argument("--output", type=Path, help="optional JSON report destination")
    args = parser.parse_args()
    try:
        lock = json.loads(args.lock.read_text(encoding="utf-8"))
        results = verify(lock, RegistryClient()) + verify_archives(lock)
    except Exception as error:  # any failure must still leave a FAIL report for CI artifacts
        failure: dict[str, object] = {
            "status": "FAIL",
            "error": str(error) or type(error).__name__,
        }
        if isinstance(error, FetchError):
            failure["attempts"] = error.attempts
        print(json.dumps(failure, indent=2), file=sys.stderr)
        write_report(args.output, failure)
        return 1
    report = {
        "status": "PASS" if all(row["ok"] for row in results) else "FAIL",
        "results": results,
    }
    print(write_report(args.output, report), end="")
    return 0 if report["status"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
