from __future__ import annotations

import socket
from contextlib import contextmanager, nullcontext
from ipaddress import IPv4Address
from pathlib import Path
from threading import Thread
from types import SimpleNamespace
from typing import Any

import pytest
from workers import __main__ as worker
from workers import recorded_activity, recorded_caller, recorded_retry, recorded_wire
from workers.recorded_activity import RESILIENCE_MODE, ProviderConfig, RecordedActivity
from workers.recorded_wire import ACTIVITY, EXPECTED_HASH, MODE, ProviderReply

FIXTURE = {"model": "recorded-llm-v1", "prompt": "Return fixture alpha."}
IDLE_CALLER = (None, SimpleNamespace(poll=lambda: None))


@pytest.mark.parametrize(
    ("activity", "resilience", "match"),
    [("true", "0", MODE), ("1", "true", RESILIENCE_MODE), ("0", "1", "requires")],
)
def test_worker_rejects_invalid_j4_modes_before_listener_start(
    monkeypatch: pytest.MonkeyPatch, activity: str, resilience: str, match: str
) -> None:
    monkeypatch.setenv(MODE, activity)
    monkeypatch.setenv(RESILIENCE_MODE, resilience)

    def listener(*_args):
        pytest.fail("worker opened a listener with an invalid J4 mode")

    monkeypatch.setattr(worker, "ThreadingHTTPServer", listener)
    with pytest.raises(ValueError, match=match):
        worker.run()


@pytest.fixture
def b2_worker(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    boot_file = tmp_path / "boot"
    boot_file.write_text("boot", encoding="ascii")
    monkeypatch.setattr(recorded_retry, "BOOT_ID", boot_file)
    monkeypatch.setattr(
        ProviderConfig, "load", lambda: ProviderConfig(IPv4Address("127.0.0.1"), "B1-run1")
    )
    # Tests that do not exercise the caller process get an idle, live caller.
    monkeypatch.setattr(recorded_retry, "ready_caller", lambda _: nullcontext(IDLE_CALLER))


def complete(exchange, trace):
    return recorded_retry.complete_resilient(
        FIXTURE,
        workflow_id="workflow",
        node_id=ACTIVITY,
        attempt=2,
        iteration=0,
        claim_token="private-claim",
        exchange=exchange,
        trace=trace,
    )


def test_recovered_worker_reads_schedule_and_uses_only_new_permits(
    b2_worker: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    exchanges = []
    sends = []
    waited = []
    trace = []
    scope = {"boot_id": "boot", "outcome_ns": 2_000_000_000, "eligible_ns": 4_302_000_000}
    result = {
        "completion": "fixture alpha",
        "request_sha256": EXPECTED_HASH,
        "provider_call_id": "c3",
    }

    def exchange(action: str, body: dict[str, Any]):
        assert body["boot_id"] == "boot" and body["attempt_number"] == 2
        assert body["claim_token"] == "private-claim"
        exchanges.append((action, body))
        if len(exchanges) == 1:
            assert action == "reserve" and "request_id" not in body
            return scope
        if action == "reserve":
            sequence = 2 if len(exchanges) == 2 else 3
            issued = 4_302_000_000 if sequence == 2 else 8_900_000_000
            return {
                **scope,
                "permit": {
                    "call_id": f"c{sequence}",
                    "sequence": sequence,
                    "attempt": 2,
                    "issued_ns": issued,
                    "deadline_ns": issued + 2_000_000_000,
                },
            }
        if body["call_id"] == "c2":
            assert body["kind"] == "rate_limited" and body["retry_after_seconds"] == 1
            return {**scope, "eligible_ns": 8_900_000_000}
        assert body["kind"] == "success"
        return {**scope, "terminal_state": "SUCCEEDED", "payload": result}

    def send(_config, call, _value, deadline_ns, observe, *, caller):
        sends.append(call.call_id)
        observe({"event": "send", "at_ns": deadline_ns - 1_999_000_000})
        if call.ordinal == 2:
            return ProviderReply(429, deadline_ns - 1_800_000_000, retry_after="1")
        return ProviderReply(200, deadline_ns - 1_700_000_000, result)

    monkeypatch.setattr(recorded_retry, "call_provider", send)
    monkeypatch.setattr(recorded_retry, "wait_until", waited.append)
    assert complete(exchange, trace.append) == ("SUCCEEDED", result)
    assert sends == ["c2", "c3"]
    assert waited == [4_302_000_000, 8_900_000_000]
    assert [event["event"] for event in trace] == [
        "schedule_read",
        "reserved",
        "send",
        "reply",
        "outcome_committed",
        "reserved",
        "send",
        "reply",
        "outcome_committed",
    ]
    assert "private-claim" not in str(trace)


def test_terminal_schedule_replays_without_starting_another_send(
    b2_worker: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    def no_send(*_args):
        pytest.fail("durable exhaustion started another send")

    monkeypatch.setattr(recorded_retry, "call_provider", no_send)
    calls = []
    payload = {"reason": "PROVIDER_BUDGET_EXHAUSTED"}

    def exchange(action, body):
        calls.append((action, body))
        return {
            "boot_id": "boot",
            "outcome_ns": 90,
            "eligible_ns": 900,
            "terminal_state": "FAILED_FINAL",
            "payload": payload,
        }

    assert complete(exchange, lambda _: None) == ("FAILED_FINAL", payload)
    assert len(calls) == 1 and calls[0][0] == "reserve"


def test_go_worker_boot_mismatch_fails_before_send(b2_worker: None) -> None:
    with pytest.raises(RuntimeError, match="boot identity mismatch"):
        complete(lambda *_: {"boot_id": "wrong-host"}, lambda _: None)


@pytest.fixture
def portable_caller(b2_worker: None, monkeypatch: pytest.MonkeyPatch):
    # Run the real worker and child IPC endpoints over a socketpair. Substitute
    # only the Linux process boundary, the child's identity and inventory checks
    # and its external HTTP transport. The fake clock advances by the child's
    # startup cost so the registered 250 ms bound is judged against it.
    state = SimpleNamespace(
        now_ns=1_000_000_000,
        events=[],
        startup_delay_ns=630_000_000,
        ready=True,
        launches=0,
    )

    def inventory(role):
        assert role == "caller"
        state.now_ns += state.startup_delay_ns
        state.events.append("inventory")

    def request_once(_host, call, body, deadline_ns, emit):
        assert body == recorded_wire.canonical_request(FIXTURE)
        state.events.append("send")
        state.now_ns += 1_000_000
        assert state.now_ns < deadline_ns
        emit({"event": "send", "before_ns": state.now_ns, "at_ns": state.now_ns})
        return ProviderReply(
            200,
            state.now_ns,
            {
                "completion": "fixture alpha",
                "request_sha256": EXPECTED_HASH,
                "provider_call_id": call.call_id,
            },
        )

    @contextmanager
    def launch(config, *, await_permit=False):
        state.launches += 1
        state.events.append(("launch", await_permit))
        parent, child = socket.socketpair()
        with parent, child:
            fd = child.detach()
            flags = ["--await-permit"] if await_permit else []
            argv = ["recorded_caller", str(fd), str(config.stub_ipv4), *flags]
            monkeypatch.setattr(recorded_caller, "sys", SimpleNamespace(argv=argv))

            def run():
                if state.ready:
                    recorded_caller.main()
                else:
                    with socket.socket(fileno=fd) as ipc:
                        ipc.sendall(b"wrong\n")

            thread = Thread(target=run, daemon=True)
            thread.start()

            def wait(timeout=5.0):
                thread.join(min(timeout, 5.0))
                assert not thread.is_alive(), "fixture caller failed to exit"
                return 0

            def disconnect():
                # Make the waiting child exit via EOF, as a killed or crashed
                # child would, before the worker can write a permit.
                parent.shutdown(socket.SHUT_WR)
                wait()

            state.disconnect = disconnect
            try:
                yield (
                    parent,
                    SimpleNamespace(poll=lambda: None if thread.is_alive() else 0, wait=wait),
                )
            finally:
                if thread.is_alive():
                    parent.shutdown(socket.SHUT_WR)
                wait()

    clock = SimpleNamespace(monotonic_ns=lambda: state.now_ns)
    for module in (recorded_retry, recorded_activity, recorded_wire):
        monkeypatch.setattr(module, "time", clock)
    monkeypatch.setattr(recorded_retry, "ready_caller", recorded_activity.ready_caller)
    monkeypatch.setattr(recorded_retry, "wait_until", lambda _: state.events.append("eligible"))
    monkeypatch.setattr(recorded_caller, "verify_caller", lambda _: state.events.append("identity"))
    monkeypatch.setattr(recorded_caller, "inventory", inventory)
    monkeypatch.setattr(recorded_caller, "request_once", request_once)
    monkeypatch.setattr(recorded_activity, "isolated_caller", launch)
    return state


def reservation_exchange(state):
    reservations = []
    actions = []
    scope = {"boot_id": "boot", "outcome_ns": 0, "eligible_ns": 1_000_000_000}

    def exchange(action, body):
        actions.append(action)
        if action == "outcome":
            assert body["call_id"] == reservations[-1]["call_id"] and body["kind"] == "success"
            return {**scope, "terminal_state": "SUCCEEDED", "payload": {}}
        if "request_id" not in body:
            state.events.append("schedule_read")
            return scope
        state.events.append("reserve")
        permit = {
            "call_id": f"c{len(reservations) + 1}",
            "sequence": len(reservations) + 1,
            "attempt": 2,
            "issued_ns": state.now_ns,
            "deadline_ns": state.now_ns + 2_000_000_000,
        }
        reservations.append(permit)
        return {**scope, "permit": permit}

    return exchange, reservations, actions


def test_slow_caller_is_ready_before_reservation_and_sends_after_commit(portable_caller) -> None:
    state = portable_caller
    exchange, reservations, actions = reservation_exchange(state)
    traces = []

    def trace(event):
        traces.append(event)
        if event["event"] == "reserved":
            state.events.append("reserved")

    assert complete(exchange, trace) == ("SUCCEEDED", {})
    read = next(event for event in traces if event["event"] == "schedule_read")
    reserved = next(event for event in traces if event["event"] == "reserved")
    send = next(event for event in traces if event["event"] == "send")
    issued = reservations[0]["issued_ns"]
    # The 630 ms child start is paid before the restart readiness witness and
    # the issuance, so neither the send bound nor the retry window includes it.
    assert send["at_ns"] <= issued + 250_000_000, "caller startup consumed the send bound"
    assert read["at_ns"] <= issued <= reserved["at_ns"] <= send["before_ns"] <= send["at_ns"]
    assert send["before_ns"] - read["at_ns"] == 1_000_000
    assert state.events == [
        ("launch", True),
        "identity",
        "inventory",
        "schedule_read",
        "eligible",
        "reserve",
        "reserved",
        "send",
    ]
    assert actions == ["reserve", "reserve", "outcome"]
    assert state.launches == 1  # A terminal outcome starts no further caller.


def test_unready_caller_prevents_schedule_read_and_reservation(portable_caller) -> None:
    state = portable_caller
    state.ready = False
    exchange, reservations, actions = reservation_exchange(state)
    with pytest.raises(RuntimeError, match="did not become ready"):
        complete(exchange, lambda _: None)
    assert actions == []
    assert reservations == []
    assert "send" not in state.events


def test_caller_death_before_reservation_prevents_reserve(
    portable_caller, monkeypatch: pytest.MonkeyPatch
) -> None:
    state = portable_caller
    exchange, reservations, actions = reservation_exchange(state)
    monkeypatch.setattr(recorded_retry, "wait_until", lambda _: state.disconnect())
    with pytest.raises(RuntimeError, match="exited before reservation"):
        complete(exchange, lambda _: None)
    assert actions == ["reserve"]  # Only the non-issuing schedule read.
    assert reservations == []
    assert "send" not in state.events


def test_caller_death_after_commit_leaves_reservation_without_send_or_outcome(
    portable_caller,
) -> None:
    state = portable_caller
    exchange, reservations, actions = reservation_exchange(state)
    traces = []

    def trace(event):
        traces.append(event["event"])
        if event["event"] == "reserved":
            assert reservations[0]["call_id"] == event["call_id"]
            state.disconnect()

    with pytest.raises(RuntimeError, match="exited before permit delivery"):
        complete(exchange, trace)
    # The reservation stays committed and charged with no outcome. The worker
    # raises, so its claim expires and the replacement claim treats the
    # reservation as ambiguous at its original deadline.
    assert actions == ["reserve", "reserve"]
    assert len(reservations) == 1
    assert reservations[0]["deadline_ns"] == reservations[0]["issued_ns"] + 2_000_000_000
    assert traces == ["schedule_read", "reserved"]
    assert "send" not in state.events


def test_terminal_first_read_kills_the_idle_caller_unsent(portable_caller) -> None:
    state = portable_caller
    actions = []
    payload = {"reason": "PROVIDER_BUDGET_EXHAUSTED"}

    def exchange(action, body):
        actions.append((action, "request_id" in body))
        state.events.append("schedule_read")
        return {
            "boot_id": "boot",
            "outcome_ns": 90,
            "eligible_ns": 900,
            "terminal_state": "FAILED_FINAL",
            "payload": payload,
        }

    assert complete(exchange, lambda _: None) == ("FAILED_FINAL", payload)
    assert actions == [("reserve", False)]
    assert state.events == [("launch", True), "identity", "inventory", "schedule_read"]


def test_core_caller_keeps_one_shot_ipc_without_resilience_handshake(portable_caller) -> None:
    traces = []
    result, payload = RecordedActivity().complete(
        FIXTURE,
        workflow_id="workflow",
        node_id=ACTIVITY,
        iteration=0,
        attempt=1,
        trace=traces.append,
    )
    assert result == "SUCCEEDED"
    assert portable_caller.events == [("launch", False), "identity", "inventory", "send"]
    assert [event["event"] for event in traces] == ["send", "reply"]
    assert traces[0]["call_id"] == payload["provider_call_id"]
