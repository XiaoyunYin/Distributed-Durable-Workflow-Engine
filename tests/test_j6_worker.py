from __future__ import annotations

import io
import json
import threading
import urllib.error
import urllib.request
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from kafka import TopicPartition
from kafka.errors import KafkaTimeoutError
from kafka.record.default_records import DefaultRecordBatchBuilder
from workers import j6
from workers.control import Claim, ControlError
from workers.lifecycle import WorkerLifecycle
from workers.registry import default_registry
from workers.runner import ActivityRunner, ActivityTask

NOTICE = {
    "event_id": "event-1",
    "event_type": "attempt.redispatch",
    "lane": 0,
    "slot": 0,
    "transport": "pg",
    "relay_attempt": 2,
    "relay_owner": "relay",
    "delivery_id": "delivery",
}
ATTEMPT = {"workflow_id": "wf", "node_id": "pure.echo", "attempt_number": 3, "iteration": 0}


def fixture(tmp_path: Path, *, disposition: str = j6.CLAIMED) -> tuple[j6.Slot, list[str]]:
    steps: list[str] = []

    def post(path, body):
        assert path == "/v1/j6/claim-delivery"
        assert body["relay_attempt"] == 2 and body["worker_id"] == "worker"
        assert body["claim_request_id"].startswith("worker:")
        steps.append("durable")
        return {
            **ATTEMPT,
            "worker_id": "worker",
            "disposition": disposition,
            "task": {
                **ATTEMPT,
                "activity_name": "pure.echo",
                "activity_version": "v1",
                "input": {},
            },
            "claim": {
                "attempt_number": 3,
                "effect_class": "PURE_ACTIVITY",
                "claim_token": "token",
                "heartbeat_deadline": "now",
            },
        }

    def permit(binding):
        assert binding["attempt_number"] == 3
        assert binding["event_id"] == NOTICE["event_id"] and binding["relay_attempt"] == 2
        if disposition == j6.CLAIMED:
            assert binding["claim_request_id"].startswith("worker:")
            assert len(binding["claim_token_sha256"]) == 64
        else:
            assert "claim_request_id" not in binding
        steps.append("independent_permit")
        return {"permit_id": "observed", "binding": binding.copy()}

    def execute(task, *, claimed):
        assert isinstance(task, ActivityTask) and isinstance(claimed, Claim)
        assert task.workflow_id == "wf" and claimed.claim_token == "token"
        steps.append("executed")

    slot = j6.Slot(
        0,
        "worker",
        SimpleNamespace(_post=post),
        SimpleNamespace(run_task=execute),
        permit,
        j6.KillAtAck(None),
        j6.Ledger(tmp_path / "delivery.jsonl", "pod"),
        WorkerLifecycle(),
    )
    return slot, steps


def ledger(slot):
    return [json.loads(row) for row in slot.ledger.path.read_text().splitlines()]


def test_ack_waits_for_claim_and_bound_permit(tmp_path):
    slot, steps = fixture(tmp_path)

    def ack(_permit):
        steps.append("ack_committed")
        return True

    slot.deliver(NOTICE, ack)
    assert steps == ["durable", "independent_permit", "ack_committed", "executed"], (
        "J6 acknowledgment order"
    )
    rows = ledger(slot)
    assert [row["stage"] for row in rows] == [
        "admitted",
        "claim_committed",
        "disposition",
        "permit",
        "ack_issue",
        "ack_complete",
        "execute_start",
        "execute_end",
    ]
    assert all(row["delivery_id"] == "delivery" for row in rows)
    assert rows[-1]["permit_id"] == "observed"
    assert "token" not in {row.get("claim_token") for row in rows}


@pytest.mark.parametrize("failure", ["missing", "wrong_try", "wrong_attempt", "wrong_offset"])
def test_permit_failure_leaves_delivery_unacknowledged(tmp_path, failure):
    slot, steps = fixture(tmp_path)
    original = slot.permit

    def permit(binding):
        response = original(binding)
        if failure == "missing":
            response["permit_id"] = ""
        else:
            field = {
                "wrong_try": "relay_attempt",
                "wrong_attempt": "attempt_number",
                "wrong_offset": "offset",
            }[failure]
            response["binding"][field] = 7
        return response

    slot.permit = permit
    ack = Mock(return_value=True)
    with pytest.raises(j6.DeliveryError, match="J6 witness permit"):
        slot.deliver(NOTICE, ack)
    ack.assert_not_called()
    assert "executed" not in steps
    # A permit whose content mismatches the binding is not a transient refusal.
    assert steps.count("independent_permit") == 1, "J6 retried a mismatched permit"
    assert "permit_failed" not in [row["stage"] for row in ledger(slot)]


def refusal(status, body=b"worker identity is unproved\n"):
    url = "http://witness/v1/j6/permit"
    return urllib.error.HTTPError(url, status, "refused", {}, io.BytesIO(body))


def refusing(slot, steps, failures):
    """Fail the first permit calls with `failures`, then use the fixture's witness."""
    original, calls = slot.permit, []

    def permit(binding, **kwargs):
        calls.append(kwargs)
        if len(calls) <= len(failures):
            steps.append("refused")
            raise failures[len(calls) - 1]
        return original(binding)

    slot.permit = permit
    return calls


j6_row_meta = {"stage", "time_ns", "monotonic_ns"}


def test_transient_refusal_keeps_the_committed_claim(tmp_path):
    slot, steps = fixture(tmp_path)
    calls = refusing(slot, steps, [refusal(409), refusal(503, b"permit journal unavailable\n")])
    ack = Mock(return_value=True)
    slot.deliver(NOTICE, ack)
    ack.assert_called_once()
    assert steps == ["durable", "refused", "refused", "independent_permit", "executed"], (
        "J6 dropped or repeated a committed claim on a transient permit refusal"
    )
    assert calls[0] == {}, "J6 first permit request must keep the registered timeout"
    assert all(0 < c["timeout"] <= j6.PERMIT_TIMEOUT for c in calls[1:])
    rows = ledger(slot)
    assert [row["stage"] for row in rows] == [
        "admitted",
        "claim_committed",
        "disposition",
        "permit_failed",
        "permit_failed",
        "permit",
        "ack_issue",
        "ack_complete",
        "execute_start",
        "execute_end",
    ]
    failed = [row for row in rows if row["stage"] == "permit_failed"]
    assert [(r["permit_try"], r["status"], r["reason"]) for r in failed] == [
        (1, 409, "worker identity is unproved"),
        (2, 503, "permit journal unavailable"),
    ]
    disposition = rows[2]
    for row in failed:
        assert {k: row[k] for k in disposition if k not in j6_row_meta} == {
            k: disposition[k] for k in disposition if k not in j6_row_meta
        }, "J6 retried a different binding"
        assert row["monotonic_ns"] + j6.PERMIT_RETRY_NS < rows[0]["monotonic_ns"] + (
            j6.DELIVERY_BOUND_NS
        )
    deadline = rows[0]["monotonic_ns"] + j6.DELIVERY_BOUND_NS
    for call, row in zip(calls[1:], failed, strict=True):
        assert call["timeout"] < (deadline - row["monotonic_ns"]) / 1e9, (
            "J6 permit retry timeout exceeds the delivery bound"
        )


def test_transport_error_is_retried_as_status_zero(tmp_path):
    slot, steps = fixture(tmp_path)
    refusing(slot, steps, [urllib.error.URLError(ConnectionRefusedError(111, "refused"))])
    ack = Mock(return_value=True)
    slot.deliver(NOTICE, ack)
    ack.assert_called_once()
    [failed] = [row for row in ledger(slot) if row["stage"] == "permit_failed"]
    assert failed["status"] == 0 and failed["reason"].startswith("URLError:")


@pytest.mark.parametrize("failure", ["refused", "transport"])
def test_persistent_refusal_exhausts_the_bound_without_ack(tmp_path, monkeypatch, failure):
    monkeypatch.setattr(j6, "DELIVERY_BOUND_NS", 200_000_000)
    slot, steps = fixture(tmp_path)
    error = refusal(409) if failure == "refused" else TimeoutError("timed out")
    calls = refusing(slot, steps, [error] * 1000)
    ack = Mock(return_value=True)
    with pytest.raises(OSError):
        slot.deliver(NOTICE, ack)
    ack.assert_not_called()
    assert "executed" not in steps and "independent_permit" not in steps
    rows = ledger(slot)
    failed = [row for row in rows if row["stage"] == "permit_failed"]
    assert 2 <= len(failed) == len(calls) < 1000
    assert [r["permit_try"] for r in failed] == list(range(1, len(failed) + 1))
    deadline = rows[0]["monotonic_ns"] + j6.DELIVERY_BOUND_NS
    # Every retry started inside the bound; only the last failure may end past it.
    assert all(r["monotonic_ns"] + j6.PERMIT_RETRY_NS < deadline for r in failed[:-1])
    assert rows[-1]["stage"] == "permit_failed"


@pytest.mark.parametrize("status", [400, 401, 500])
def test_non_transient_refusal_is_not_retried(tmp_path, status):
    slot, steps = fixture(tmp_path)
    calls = refusing(slot, steps, [refusal(status, b"invalid J6 permit binding\n")] * 3)
    ack = Mock(return_value=True)
    with pytest.raises(urllib.error.HTTPError):
        slot.deliver(NOTICE, ack)
    ack.assert_not_called()
    assert len(calls) == 1 and "executed" not in steps
    [failed] = [row for row in ledger(slot) if row["stage"] == "permit_failed"]
    assert (failed["permit_try"], failed["status"]) == (1, status)


@pytest.mark.parametrize("disposition", sorted(j6.DUPLICATES))
def test_duplicate_permit_refusal_is_recorded_not_retried(tmp_path, disposition):
    slot, steps = fixture(tmp_path, disposition=disposition)
    calls = refusing(slot, steps, [refusal(409)] * 3)
    ack = Mock(return_value=True)
    with pytest.raises(urllib.error.HTTPError):
        slot.deliver(NOTICE, ack)
    ack.assert_not_called()
    assert len(calls) == 1
    assert [r["permit_try"] for r in ledger(slot) if r["stage"] == "permit_failed"] == [1]


def test_abort_stops_the_permit_retry(tmp_path):
    slot, steps = fixture(tmp_path)
    slot.lifecycle.abort.set()
    calls = refusing(slot, steps, [refusal(503)] * 3)
    ack = Mock(return_value=True)
    with pytest.raises(urllib.error.HTTPError):
        slot.deliver(NOTICE, ack)
    ack.assert_not_called()
    assert len(calls) == 1


def test_permit_failure_reason_is_bounded():
    status, reason = j6.permit_failure(refusal(409, b"x" * 5000))
    assert status == 409 and len(reason) == j6.PERMIT_REASON_CHARS


def test_claim_failure_leaves_delivery_unacknowledged(tmp_path):
    slot, _ = fixture(tmp_path)
    slot.control._post = Mock(side_effect=ControlError(503, "unavailable", "test"))
    ack = Mock()
    slot.permit = Mock()
    with pytest.raises(ControlError):
        slot.deliver(NOTICE, ack)
    slot.permit.assert_not_called()
    ack.assert_not_called()


def test_claim_bound_to_the_attempt(tmp_path):
    slot, _ = fixture(tmp_path)
    original = slot.control._post

    def post(path, body):
        response = original(path, body)
        response["claim"]["attempt_number"] += 1
        return response

    slot.control._post = post
    ack = Mock()
    with pytest.raises(j6.DeliveryError, match="J6 claim does not match"):
        slot.deliver(NOTICE, ack)
    ack.assert_not_called()


@pytest.mark.parametrize("disposition", sorted(j6.DUPLICATES))
def test_duplicate_acknowledges_without_execution_or_kill(tmp_path, disposition):
    slot, steps = fixture(tmp_path, disposition=disposition)
    ack = Mock(return_value=True)
    arm = tmp_path / "armed"
    arm.touch()
    slot.kill = j6.KillAtAck(arm, Mock())
    slot.deliver(NOTICE, ack)
    ack.assert_called_once()
    assert steps == ["durable", "independent_permit"], "J6 duplicate must not execute"
    assert arm.exists(), "J6 duplicate consumed kill hook"
    assert ledger(slot)[1]["disposition"] == disposition


def test_unknown_disposition_leaves_delivery_unacknowledged(tmp_path):
    slot, _ = fixture(tmp_path, disposition="UNRESOLVED")
    ack = Mock()
    with pytest.raises(j6.DeliveryError, match="J6 delivery has no durable disposition"):
        slot.deliver(NOTICE, ack)
    ack.assert_not_called()


def test_unconfirmed_publication_blocks_execution(tmp_path):
    slot, steps = fixture(tmp_path)
    ack = Mock(return_value=False)
    slot.deliver(NOTICE, ack)
    ack.assert_called_once()
    assert "executed" not in steps, "J6 executed before confirmed publication"
    assert ledger(slot)[-1]["stage"] == "ack_unresolved"


def test_publication_confirmation_is_bound_to_the_same_try(tmp_path):
    slot, _ = fixture(tmp_path)
    post = Mock(side_effect=[{"status": "pending"}, {"status": "failed"}])
    slot.control._post = post
    assert not slot.wait_for_publication(NOTICE), "J6 pending publication released execution"
    assert post.call_count == 2
    assert all(call.args == ("/v1/j6/publication-status", NOTICE) for call in post.call_args_list)
    post.side_effect = [{"status": "pending"}, {"status": "published"}]
    assert slot.wait_for_publication(NOTICE)


def test_kill_hook_after_permit_before_ack(tmp_path):
    slot, steps = fixture(tmp_path)
    arm = tmp_path / "armed"
    arm.touch()
    exits = Mock()
    slot.kill = j6.KillAtAck(arm, exits)
    ack = Mock(return_value=True)
    with pytest.raises(j6.DeliveryError, match="kill hook returned"):
        slot.deliver(NOTICE, ack)
    assert steps == ["durable", "independent_permit"]
    assert ledger(slot)[-1]["stage"] == "kill_at_ack", "J6 kill hook missed the pre-ack boundary"
    ack.assert_not_called()
    exits.assert_called_once_with(86)
    assert not arm.exists()
    slot.deliver(NOTICE, ack)
    ack.assert_called_once()
    exits.assert_called_once()


def test_j6_worker_switches_unset_equivalence(monkeypatch, tmp_path):
    for name in (
        "RUNTIME_J6_TASK_TRANSPORT",
        "RUNTIME_J6_CLAIM_BEFORE_ACK",
        "RUNTIME_J6_KILL_AT_ACK_FILE",
    ):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("RUNTIME_J6_CONFIG", str(tmp_path / "absent"))
    assert j6.Config.from_environment() is None, "unset J6 must keep the legacy worker"
    monkeypatch.setenv("RUNTIME_J6_CLAIM_BEFORE_ACK", "0")
    assert j6.Config.from_environment() is None
    exits = Mock()
    j6.KillAtAck(None, exits)(Mock(side_effect=AssertionError("unset J6 hook recorded an exit")))
    j6.KillAtAck(tmp_path / "absent", exits)(Mock())
    assert not exits.called, "unset J6 hook requested exit"


def test_j6_worker_rejects_mixed_mode(monkeypatch):
    monkeypatch.setenv("RUNTIME_J6_CLAIM_BEFORE_ACK", "0")
    monkeypatch.setenv("RUNTIME_J6_TASK_TRANSPORT", "pg")
    monkeypatch.delenv("RUNTIME_J6_CONFIG", raising=False)
    with pytest.raises(ValueError, match="requires claim-before-ack"):
        j6.Config.from_environment()


def test_claimed_activity_does_not_claim_again():
    control = Mock()
    runner = ActivityRunner(control, default_registry())
    task = ActivityTask("wf", "pure.echo", 0, "worker", "request", "pure.echo", "v1", {"x": 1})
    control.claim.return_value = Claim(3, "unexpected-second-token", "PURE_ACTIVITY", "deadline")
    control.aborted.return_value = False
    control.last_result_retry_count = 0
    control.result.return_value = {"disposition": "ACCEPTED"}
    runner.run_task(task, claimed=Claim(3, "token", "PURE_ACTIVITY", "deadline"))
    control.claim.assert_not_called()
    control.result.assert_called_once()


def test_kafka_static_durable_resume_and_one_offset_ack():
    source = j6.StaticKafka.__new__(j6.StaticKafka)
    source.consumer = Mock()
    source.positions = {}
    source.fresh_topic = False
    lane = TopicPartition(j6.TOPIC, 2)
    source.consumer.committed.side_effect = [5, 7, None]
    assert source.position(lane) == 5
    source.consumer.seek.assert_called_once_with(lane, 5)
    assert source.acknowledge(lane, 5, {"permit_id": "x"})
    source.consumer.commit.assert_called_once_with(
        {lane: j6.OffsetAndMetadata(6, "", -1)},
        timeout_ms=2000,
    )
    assert source.position(lane) == 6
    source.consumer.commit.side_effect = KafkaTimeoutError()
    with pytest.raises(KafkaTimeoutError):
        source.acknowledge(lane, 6, {"permit_id": "x"})
    assert source.position(lane) == 7, "J6 did not reread durable position after ambiguous commit"
    with pytest.raises(j6.DeliveryError, match="no durable resume position"):
        source.position(TopicPartition(j6.TOPIC, 3))
    source.consumer.poll.assert_not_called()


def test_kafka_fetch_is_single_lane_bounded(monkeypatch):
    source = j6.StaticKafka.__new__(j6.StaticKafka)
    source.client = Mock()
    source.client.cluster.leader_for_partition.return_value = 1
    source.client.ready.return_value = True
    future = source.client.send.return_value
    future.failed.return_value = False
    future.succeeded.return_value = True
    future.value.topics = [(j6.TOPIC, [(1, 0, 20, 20, [], b"raw")])]
    parse = Mock(return_value="one record")
    monkeypatch.setattr(j6, "first_record", parse)
    lane = TopicPartition(j6.TOPIC, 1)
    assert source.fetch(lane, 17) == "one record"
    broker, request = source.client.send.call_args.args
    assert broker == 1
    assert request.min_bytes == 1 and request.max_wait_time == 100
    assert request.max_bytes == 1 << 20
    assert request.topics == [(j6.TOPIC, [(1, 17, 1 << 20)])], "J6 fetch request exceeded one lane"
    parse.assert_called_once_with(b"raw", 17)


def test_j6_empty_fetch_requires_broker_reply_at_log_end():
    source = j6.StaticKafka.__new__(j6.StaticKafka)
    source.client = Mock()
    source.client.cluster.leader_for_partition.return_value = None
    lane = TopicPartition(j6.TOPIC, 1)
    assert source.fetch(lane, 17) is None and not source.empty_at_end
    source.client.cluster.leader_for_partition.return_value = 1
    source.client.ready.return_value = True
    future = source.client.send.return_value
    future.failed.return_value = False
    future.succeeded.return_value = True
    future.value.topics = [(j6.TOPIC, [(1, 0, 18, 18, [], b"")])]
    assert source.fetch(lane, 17) is None and not source.empty_at_end, (
        "J6 accepted a false empty read"
    )
    assert source.fetch(lane, 18) is None and source.empty_at_end


def test_kafka_rejects_offset_gap_and_discards_buffer():
    builder = DefaultRecordBatchBuilder(2, 0, False, -1, -1, -1, 1024)
    builder.append(0, 1, b"first", b"a", [])
    builder.append(1, 2, b"second", b"b", [])
    raw = bytearray(builder.build())
    raw[:8] = (4).to_bytes(8, "big")
    assert j6.first_record(raw, 4).key == b"first"
    assert j6.first_record(raw, 5).key == b"second"
    with pytest.raises(j6.DeliveryError, match="skipped the durable next offset"):
        j6.first_record(raw, 3)
    with pytest.raises(j6.DeliveryError, match="registered buffer"):
        j6.first_record(b"x" * ((1 << 20) + 1), 3)


def test_direct_slot_is_busy_through_confirmed_execution(tmp_path, monkeypatch):
    slot, _ = fixture(tmp_path)
    entered, finish, done = threading.Event(), threading.Event(), threading.Event()
    server = j6.ThreadingHTTPServer
    bound = []

    def capture(*args):
        result = server(*args)
        bound.append(result.server_address[1])
        return result

    def execute(*_args, **_kwargs):
        entered.set()
        finish.wait(3)
        done.set()

    monkeypatch.setattr(j6, "ThreadingHTTPServer", capture)
    slot.execution.run_task = execute
    slot.wait_for_publication = Mock(return_value=True)
    config = j6.Config(
        "pg",
        (0, 1),
        slot.ledger.path,
        "",
        "",
        None,
        address="127.0.0.1:0",
        delivery_token="token",
    )
    thread = j6.serve_direct(config, {0: slot}, slot.lifecycle)
    request = urllib.request.Request(
        f"http://127.0.0.1:{bound[0]}/j6/deliver",
        json.dumps(NOTICE).encode(),
        {"Authorization": "Bearer token", "Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(request, timeout=2) as response:
            assert json.load(response)["permit_id"] == "observed"
        assert entered.wait(2)
        with pytest.raises(urllib.error.HTTPError) as error:
            urllib.request.urlopen(request, timeout=2)
        assert error.value.code == 409, "J6 busy slot accepted a second delivery"
        slot.wait_for_publication.assert_called_once_with(NOTICE)
    finally:
        finish.set()
        slot.lifecycle.begin_drain()
        thread.join(2)
    assert done.wait(1)


def test_direct_probe_is_read_only_and_slot_scoped(tmp_path, monkeypatch):
    slot, _ = fixture(tmp_path)
    server = j6.ThreadingHTTPServer
    bound = []

    def capture(*args):
        instance = server(*args)
        bound.append(instance.server_address[1])
        return instance

    monkeypatch.setattr(j6, "ThreadingHTTPServer", capture)
    config = j6.Config(
        "pg",
        (0, 1),
        slot.ledger.path,
        "",
        "reader",
        None,
        address="127.0.0.1:0",
        delivery_token="relay",
    )
    thread = j6.serve_direct(config, {0: slot}, slot.lifecycle)

    def probe(lane, token):
        request = urllib.request.Request(
            f"http://127.0.0.1:{bound[0]}/j6/probe?lane={lane}",
            headers={"Authorization": f"Bearer {token}"},
        )
        with urllib.request.urlopen(request, timeout=2) as response:
            return json.load(response)

    try:
        assert probe(1, "reader") == {"slot": 0, "lane": 1, "worker_id": slot.worker}
        for lane, token, status in ((2, "reader", 400), (0, "relay", 401)):
            with pytest.raises(urllib.error.HTTPError) as error:
                probe(lane, token)
            assert error.value.code == status, "J6 direct probe accepted wrong scope"
        assert not slot.ledger.path.read_bytes()
    finally:
        slot.lifecycle.begin_drain()
        thread.join(2)
