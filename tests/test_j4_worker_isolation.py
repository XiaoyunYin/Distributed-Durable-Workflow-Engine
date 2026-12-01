"""Exercise the startup-only worker and caller probes without a cluster."""

import json
import socket
import sys
import time
from contextlib import contextmanager
from ipaddress import IPv4Address
from types import SimpleNamespace

import pytest
from workers.recorded_activity import ProviderConfig
from workers.recorded_probe import PORTS
from workers.recorded_wire import MAX_IPC

from deploy.j4 import isolation, worker

STUB = IPv4Address("10.0.0.8")
BOOT = {"boot_id": "shared", "monotonic_ns": 100}


@pytest.fixture
def setup(monkeypatch, tmp_path):
    now = time.monotonic_ns()
    initial = now
    targets = {name: (f"10.0.1.{i}", port) for i, (name, port) in enumerate(PORTS.items(), 1)}
    proof_path = tmp_path / "egress.json"
    proof_path.write_text('{"effective": []}', encoding="utf-8")
    monkeypatch.setattr(worker, "EGRESS_PROOF", proof_path)
    monkeypatch.setattr(worker, "require_nft_snapshot", lambda *_: None)
    for module in (worker, isolation):
        monkeypatch.setattr(module, "probe_targets", lambda _: targets)
        monkeypatch.setattr(module, "inventory", lambda role: {"role": role})
        monkeypatch.setattr(module, "clock_sample", lambda: BOOT)

    def advance(seconds):
        nonlocal now
        now += round(seconds * 1e9)

    fake_time = SimpleNamespace(monotonic_ns=lambda: now, sleep=advance)
    monkeypatch.setattr(isolation, "time", fake_time)
    monkeypatch.setattr(worker, "time", fake_time)
    monkeypatch.setattr(isolation, "connects", lambda _: False)
    monkeypatch.setattr(isolation, "udp_reachable", lambda _: False)
    monkeypatch.setattr(isolation, "verify_caller", lambda _: None)

    children = []

    @contextmanager
    def caller(stub, deadline):
        children.append(deadline)
        assert stub == STUB
        parent, child = socket.socketpair()
        with parent, child, monkeypatch.context() as patch:
            patch.setattr(sys, "argv", ["probe", str(child.detach()), str(stub), str(deadline)])
            with pytest.raises(SystemExit) as status:
                isolation.main()
            yield (
                parent,
                SimpleNamespace(returncode=status.value.code, wait=lambda **_: status.value.code),
            )

    monkeypatch.setattr(isolation, "startup_caller", caller)
    return SimpleNamespace(
        config=ProviderConfig(STUB, "j4-c0-1"),
        advance=advance,
        targets=targets,
        children=children,
        initial=initial,
        now=lambda: now,
    )


def test_refused_then_ready_records_attempts_in_isolation_verified(monkeypatch, tmp_path, setup):
    contacts = []

    def probe(target):
        assert target == setup.targets["stub"]
        contacts.append(target)
        setup.advance(0.05)
        if len(contacts) == 1:
            raise ConnectionRefusedError("stub refused")
        return BOOT

    monkeypatch.setattr(isolation, "stub_ready", probe)
    monkeypatch.setattr(worker.ProviderConfig, "validate_worker", lambda: None)
    monkeypatch.setattr(worker.ProviderConfig, "load", lambda: setup.config)
    monkeypatch.setattr(worker, "recorded_provider_modes", lambda: (True, False))
    monkeypatch.setattr(worker, "CASE_ROOT", tmp_path)
    (tmp_path / "case.json").write_text('{"arm":"C0","workflow_id":"fixture"}', encoding="utf-8")
    journal = []
    monkeypatch.setattr(worker, "append", lambda path, row: journal.append((path.name, row)))
    monkeypatch.setattr(worker, "run", lambda **_: None)
    worker.run_worker()

    [(name, record)] = journal
    assert name == "worker.jsonl" and record["hook"] == "isolation_verified"
    assert record["fields"]["attempts"] == [
        {"started_ns": setup.initial, "duration_ns": 50_000_000, "reason": "connection_refused"},
        {"started_ns": setup.initial + 550_000_000, "duration_ns": 50_000_000, "reason": "ready"},
    ]
    assert record["fields"]["caller"]["stub"] == BOOT
    assert all(record["fields"]["caller"]["denied"].values())
    assert setup.children == [setup.initial + isolation.ISOLATION_NS]


def test_always_refused_reports_timed_attempts_exit_and_scanned_stderr(monkeypatch, setup):
    def refuse(_):
        raise ConnectionRefusedError("stub refused: abc password=sample-secret")

    monkeypatch.setenv("API_KEY", "abc")
    monkeypatch.setattr(isolation, "stub_ready", refuse)
    with pytest.raises(RuntimeError, match="non_zero_exit, exit_code=1") as failure:
        worker.verify_provider(setup.config)
    text = str(failure.value)
    assert "ConnectionRefusedError" in text
    assert "could not reach the stub before the deadline" in text
    assert "abc" not in text and "sample-secret" not in text and "<redacted>" in text
    _, _, fields = text.partition("attempts=")
    attempts, _, stderr = fields.partition(", stderr_tail=")
    records = json.loads(attempts)
    assert len(records) == 26
    assert [row["started_ns"] - setup.initial for row in records] == [
        i * 500_000_000 for i in range(26)
    ]
    assert all(row["reason"] == "connection_refused" for row in records)
    assert len(json.loads(stderr).encode()) <= isolation.STDERR_BYTES
    assert setup.now() == setup.children[0] - isolation.CALLER_DENIAL_RESERVE_NS


def test_parent_reaches_forbidden_target_fails_before_launch(monkeypatch, setup):
    contacts = []

    def connects(target):
        contacts.append(target)
        return True

    monkeypatch.setattr(isolation, "connects", connects)
    with pytest.raises(RuntimeError, match="worker parent reached forbidden J4 target: stub"):
        worker.verify_provider(setup.config)
    assert contacts == [setup.targets["stub"]]
    assert setup.children == []


def test_caller_reaches_wrong_target_fails_without_retry(monkeypatch, setup):
    contacts = []
    positive = []

    def probe(target):
        positive.append(target)
        return BOOT

    def connects(target):
        contacts.append(target)
        # The same address must be denied to the parent before the caller is started.
        return bool(setup.children) and target == setup.targets["wrong_port"]

    monkeypatch.setattr(isolation, "stub_ready", probe)
    monkeypatch.setattr(isolation, "connects", connects)
    with pytest.raises(
        RuntimeError, match="provider caller reached forbidden J4 target: wrong_port"
    ):
        worker.verify_provider(setup.config)
    assert positive == [setup.targets["stub"]]
    assert len(setup.children) == 1
    assert contacts[-1] == setup.targets["wrong_port"]


def test_wrong_stub_response_is_a_hard_failure(monkeypatch, setup):
    calls = []

    def probe(target):
        calls.append(target)
        raise ValueError("stub positive probe did not return its clock")

    monkeypatch.setattr(isolation, "stub_ready", probe)
    with pytest.raises(RuntimeError, match="invalid_response"):
        worker.verify_provider(setup.config)
    assert calls == [setup.targets["stub"]]


def test_mismatched_stub_boot_identity_is_still_rejected(monkeypatch, setup):
    monkeypatch.setattr(isolation, "stub_ready", lambda _: BOOT | {"boot_id": "foreign"})
    with pytest.raises(RuntimeError, match="crossed boot identities"):
        worker.verify_provider(setup.config)


@pytest.mark.parametrize(
    ("raw", "code", "reason"),
    [
        (b"", 0, "no_proof_line"),
        (b"x" * (MAX_IPC + 1), 0, "oversize"),
        (b'{"proof":null,"stderr":""}\n', 7, "non_zero_exit"),
    ],
)
def test_probe_ipc_errors_are_distinct(monkeypatch, raw, code, reason):
    @contextmanager
    def caller(*_):
        parent, child = socket.socketpair()
        with parent, child:
            child.sendall(raw)
            child.close()
            yield parent, SimpleNamespace(returncode=code, wait=lambda **_: code)

    monkeypatch.setattr(isolation, "startup_caller", caller)
    deadline = time.monotonic_ns() + 1_000_000_000
    with pytest.raises(RuntimeError, match=f"{reason}, exit_code={code}"):
        isolation.read_proof(STUB, deadline)


def test_completed_attempt_is_retained_when_caller_exits_without_a_proof(monkeypatch):
    began = time.monotonic_ns()
    attempt = {"started_ns": began, "duration_ns": 16_000_000, "reason": "connection_refused"}

    @contextmanager
    def caller(*_):
        parent, child = socket.socketpair()
        with parent, child:
            child.sendall(json.dumps({"attempt": attempt}).encode() + b"\n")
            child.close()
            yield parent, SimpleNamespace(returncode=9, wait=lambda **_: 9)

    monkeypatch.setattr(isolation, "startup_caller", caller)
    with pytest.raises(RuntimeError, match="no_proof_line, exit_code=9") as failure:
        isolation.read_proof(STUB, began + 1_000_000_000)
    assert f"attempts={json.dumps([attempt], separators=(',', ':'))}" in str(failure.value)
