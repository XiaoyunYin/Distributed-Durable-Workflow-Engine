from __future__ import annotations

import hashlib
import io
import json
import sys
import tarfile
import unittest
from pathlib import Path
from unittest.mock import Mock
from urllib.error import HTTPError, URLError

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import dur053_lock_check as lock_check  # noqa: E402


class RegistryLockCheckTests(unittest.TestCase):
    def test_existing_digest_passes(self) -> None:
        response = Mock(status=200, headers={"Docker-Content-Digest": "sha256:" + "a" * 64})
        client = lock_check.RegistryClient(opener=Mock(return_value=response))
        results = lock_check.verify(
            {
                "images": {
                    "ghcr.io/example/image:v1": "ghcr.io/example/image:v1@sha256:" + "a" * 64
                },
                "node": "kindest/node:v1@sha256:" + "b" * 64,
            },
            client,
        )
        self.assertTrue(all(row["ok"] for row in results), "good digest was rejected")

    def test_nonexistent_digest_fails(self) -> None:
        opener = Mock(
            side_effect=HTTPError(
                "https://ghcr.io/v2/example/image/manifests/sha256:" + "f" * 64,
                404,
                "manifest unknown",
                {},
                None,
            )
        )
        results = lock_check.verify(
            {
                "images": {
                    "ghcr.io/example/image:v1": "ghcr.io/example/image:v1@sha256:" + "f" * 64
                },
                "node": "kindest/node:v1@sha256:" + "b" * 64,
            },
            lock_check.RegistryClient(opener=opener),
        )
        self.assertFalse(results[0]["ok"], "nonexistent digest was accepted")
        self.assertEqual(results[0]["http_status"], 404)


def _archive() -> tuple[bytes, dict[str, str]]:
    data = io.BytesIO()
    with tarfile.open(fileobj=data, mode="w:gz") as archive:
        info = tarfile.TarInfo("linux-amd64/helm")
        info.size = 3
        archive.addfile(info, io.BytesIO(b"bin"))
    blob = data.getvalue()
    return blob, dict(
        url="https://example.test/helm.tgz",
        sha256=hashlib.sha256(blob).hexdigest(),
        member="linux-amd64/helm",
    )


def _http_error(code: int, url: str = "https://example.test/helm.tgz") -> HTTPError:
    return HTTPError(url, code, f"status {code}", {}, None)  # type: ignore[arg-type]


class _Opener:
    """Fake opener that raises or returns each scripted outcome in turn."""

    def __init__(self, *outcomes: object):
        self.outcomes = list(outcomes)
        self.urls: list[str] = []

    def __call__(self, url: str, timeout: int = 0) -> io.BytesIO:
        self.urls.append(url)
        outcome = self.outcomes.pop(0)
        if isinstance(outcome, BaseException):
            raise outcome
        assert isinstance(outcome, bytes)
        return io.BytesIO(outcome)


def test_archive_618_then_success_passes_with_two_attempts() -> None:
    blob, item = _archive()
    opener = _Opener(_http_error(618), blob)
    sleeps: list[float] = []
    rows = lock_check.verify_archives({"tools": {"helm": item}}, opener, sleeps.append)
    assert rows[0]["ok"] is True
    assert rows[0]["attempts"] == 2
    assert opener.urls == [item["url"]] * 2, "retry must re-request the original URL"
    assert len(sleeps) == 1


@pytest.mark.parametrize(
    "transient",
    [_http_error(429), _http_error(503), URLError("reset"), TimeoutError("slow")],
)
def test_archive_other_transients_are_retried(transient: BaseException) -> None:
    blob, item = _archive()
    rows = lock_check.verify_archives(
        {"tools": {"helm": item}}, _Opener(transient, blob), lambda _s: None
    )
    assert rows[0]["ok"] is True and rows[0]["attempts"] == 2


def test_archive_repeated_618_fails_after_bound_and_main_writes_report(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _blob, item = _archive()
    opener = _Opener(*[_http_error(618) for _ in range(lock_check.MAX_ATTEMPTS)])
    rows = lock_check.verify_archives({"tools": {"helm": item}}, opener, lambda _s: None)
    assert rows[0]["ok"] is False
    assert rows[0]["attempts"] == lock_check.MAX_ATTEMPTS
    assert rows[0]["name"] == "helm" and rows[0]["url"] == item["url"]
    assert "618" in rows[0]["error"]
    lock_path = tmp_path / "lock.json"
    lock_path.write_text(json.dumps({"images": {}, "node": "n", "tools": {"helm": item}}))
    output = tmp_path / "out" / "report.json"
    monkeypatch.setattr(lock_check, "verify", lambda _lock, _client: [])
    monkeypatch.setattr(lock_check, "verify_archives", lambda _lock: rows)
    monkeypatch.setattr(
        sys, "argv", ["dur053_lock_check.py", "--lock", str(lock_path), "--output", str(output)]
    )
    assert lock_check.main() == 1
    report = json.loads(output.read_text(encoding="utf-8"))
    assert report["status"] == "FAIL"
    failing = [row for row in report["results"] if not row["ok"]]
    assert failing[0]["name"] == "helm" and failing[0]["url"] == item["url"]
    capsys.readouterr()


@pytest.mark.parametrize("code", [401, 403, 404])
def test_archive_permanent_error_fails_immediately(code: int) -> None:
    _blob, item = _archive()
    opener = _Opener(_http_error(code))
    sleeps: list[float] = []
    rows = lock_check.verify_archives({"tools": {"helm": item}}, opener, sleeps.append)
    assert rows[0]["ok"] is False and rows[0]["attempts"] == 1
    assert len(opener.urls) == 1 and not sleeps


def test_archive_digest_mismatch_after_retry_still_fails() -> None:
    blob, item = _archive()
    item["sha256"] = "0" * 64
    rows = lock_check.verify_archives(
        {"tools": {"helm": item}}, _Opener(_http_error(618), blob), lambda _s: None
    )
    assert rows[0]["ok"] is False and rows[0]["attempts"] == 2
    assert rows[0]["error"] == "sha256 mismatch"


def test_token_503_then_success_passes() -> None:
    challenge = 'Bearer realm="https://auth.example.test/token",service="reg",scope="pull"'
    digest = "sha256:" + "a" * 64
    token_response = Mock(read=Mock(return_value=b'{"token": "tok"}'))
    ok = Mock(status=200, headers={"Docker-Content-Digest": digest})
    unauthorized = HTTPError(
        "https://reg.example.test/v2/x/manifests/" + digest,
        401,
        "unauthorized",
        {"www-authenticate": challenge},  # type: ignore[arg-type]
        None,
    )
    calls: list[str] = []
    outcomes = iter([unauthorized, _http_error(503), token_response, ok])

    def opener(request: object, timeout: int = 0) -> object:
        calls.append(request.full_url)  # type: ignore[attr-defined]
        outcome = next(outcomes)
        if isinstance(outcome, BaseException):
            raise outcome
        return outcome

    client = lock_check.RegistryClient(opener=opener, sleep=lambda _s: None)
    status, _headers = client.head("reg.example.test", "x", digest)
    assert status == 200
    assert len([url for url in calls if url.startswith("https://auth.example.test/")]) == 2


def test_token_repeated_failure_names_registry_and_repository() -> None:
    challenge = 'Bearer realm="https://auth.example.test/token",service="reg"'
    digest = "sha256:" + "a" * 64
    unauthorized = HTTPError(
        "https://reg.example.test/v2/x/manifests/" + digest,
        401,
        "unauthorized",
        {"www-authenticate": challenge},  # type: ignore[arg-type]
        None,
    )
    outcomes = iter([unauthorized] + [_http_error(503)] * lock_check.MAX_ATTEMPTS)

    def opener(request: object, timeout: int = 0) -> object:
        raise next(outcomes)

    client = lock_check.RegistryClient(opener=opener, sleep=lambda _s: None)
    with pytest.raises(lock_check.FetchError, match=r"reg\.example\.test/x") as caught:
        client.head("reg.example.test", "x", digest)
    assert caught.value.attempts == lock_check.MAX_ATTEMPTS


if __name__ == "__main__":
    unittest.main()
