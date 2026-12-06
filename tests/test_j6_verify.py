import copy
import hashlib
import json
import sys
import uuid
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import j6_verify as j6  # noqa: E402

ID = "dur053-fixture-0-000000"
EVENT = "00000000-0000-0000-0000-000000000001"
ATTEMPT = {"workflow_id": ID, "node_id": "pure.echo", "iteration": 0, "attempt_number": 1}
CREATED = "2026-12-02T00:00:01Z"
RESTART = "2026-12-02T00:00:02Z"
PROOF = "2026-12-02T00:00:03Z"
FINALIZED = "2026-12-02T00:00:04Z"
END = "2026-12-02T00:00:05Z"


def packets(arm):
    payload = {"run_id": "fixture", "sequence": 0}
    request = {
        "workflow_id": ID,
        "submission_key": ID,
        "definition_id": "fixture-pure",
        "definition_version": 1,
        "initial_node_id": "pure.echo",
        "initial_input": payload,
        "payload": payload,
    }
    sender = [
        {
            "workflow_id": ID,
            "key": ID,
            "request": request,
            "activity": "pure.echo",
            "sender_outcome": "accepted",
            "expected": payload,
        }
    ]
    wf = {
        k: request[k]
        for k in ("workflow_id", "submission_key", "definition_id", "definition_version")
    }
    wf.update(submission_payload_hash=j6.submission_hash(request), state="SUCCEEDED", revision=3)
    claim = dict(
        ATTEMPT,
        worker_id="worker:0",
        claim_request_id="request",
        claim_token_sha256="a" * 64,
        lower_bound=PROOF,
    )
    lane = j6.lane_for(EVENT)
    binding = dict(
        ATTEMPT,
        worker_id=claim["worker_id"],
        claim_request_id="request",
        claim_token_sha256="a" * 64,
        disposition="CLAIMED",
        delivery_id="delivery",
        transport=arm,
        event_id=EVENT,
        event_type="attempt.dispatch",
        lane=lane,
        slot=lane // 2,
    )
    if arm == "kafka":
        binding["offset"] = 0
    else:
        binding.update(
            relay_owner="relay",
            relay_attempt=1,
            delivery_id=str(uuid.uuid5(uuid.NAMESPACE_OID, f"j6/pg/{EVENT}/relay/1")),
        )
    permits = [
        {
            "permit_id": "permit",
            "pod_uid": "uid",
            "binding": binding,
            "proof": {
                "attempt": ATTEMPT,
                "claim": claim,
                "read_lower": PROOF,
                "read_upper": PROOF,
                "state": "CLAIMED",
                "current_attempt_number": 1,
            },
        }
    ]
    worker = [
        dict(binding, stage=stage, permit_id="permit", monotonic_ns=i)
        for i, stage in enumerate(
            (
                "admitted",
                "disposition",
                "permit",
                "ack_issue",
                "ack_complete",
                "execute_start",
                "execute_end",
            )
        )
    ]
    row = {
        "event_id": EVENT,
        "workflow_id": ID,
        "event_type": "attempt.dispatch",
        "topic": "durable-agent.tasks.v1",
        "publish_state": "PUBLISHED",
        "relay_attempts": 1,
        "payload": ATTEMPT,
        "created_at": CREATED,
        "published_at": FINALIZED,
        "aggregate_revision": 1,
    }
    tables = {
        "workflows": [wf],
        "claims": [claim],
        "attempts": [
            dict(
                ATTEMPT,
                has_claim=True,
                is_current=False,
                state="SUCCEEDED",
                result=payload,
                worker_request_id="request",
                worker_id="worker:0",
                claim_token_sha256="a" * 64,
            )
        ],
        "outbox": [row],
        "outbox_inventory": [{"event_id": EVENT}],
        "publications": [
            {
                "event_id": EVENT,
                "relay_attempt": 1,
                "relay_owner": "relay",
                "broker_acknowledged": True,
                "published_at": FINALIZED,
            }
        ],
        "history": [
            dict(ATTEMPT, revision=i, reason=reason, new_state=state)
            for i, (reason, state) in enumerate(
                (
                    ("ATTEMPT_CREATED", "WAITING_ACTIVITY"),
                    ("ATTEMPT_RESULT_RECORDED", "WAITING_ACTIVITY"),
                    ("RESULT_CONSUMED", "SUCCEEDED"),
                ),
                1,
            )
        ],
        "receipts": [dict(ATTEMPT, revision=2, result=payload)],
    }
    records = [dict(ATTEMPT, lane=lane, offset=0, event_id=EVENT, event_type="attempt.dispatch")]
    if arm == "pg":
        records = []

    def cut(label, when, close_tables, next_offset=0):
        vector = {
            "db_lower": when,
            "db_upper": when,
            "lanes": [
                {
                    "lane": i,
                    "earliest": 0,
                    "next": next_offset if i == lane and records else 0,
                    "end": int(i == lane and bool(records)),
                    "has_commit": bool(next_offset and i == lane and records),
                }
                for i in range(8)
            ],
        }
        return {
            "label": label,
            "before": copy.deepcopy(vector),
            "after": copy.deepcopy(vector),
            "records": copy.deepcopy(records),
            "snapshot": {
                "snapshot_id": "1:2:",
                "db_lower": when,
                "db_upper": when,
                "tables": close_tables,
            },
        }

    cut_tables = {
        "workflows": [dict(wf, state="WAITING_ACTIVITY", revision=1)],
        "claims": [],
        "attempts": [dict(ATTEMPT, is_current=True, state="DISPATCHABLE")],
        "outbox": [dict(row, publish_state="CLAIMED", published_at=None)],
        "outbox_inventory": [{"event_id": EVENT}],
        "publications": [],
        "history": [],
        "receipts": [],
    }
    return (
        sender,
        cut("restart", RESTART, cut_tables),
        cut("terminal", END, tables, 1),
        worker,
        permits,
    )


@pytest.mark.parametrize("arm", ["kafka", "pg"])
def test_restart_separates_outbox_and_broker_and_controls(arm):
    sender, restart, terminal, worker, permits = packets(arm)

    def verify(a, b):
        return j6.verify(arm, sender, a, b, worker, permits)

    result = verify(restart, terminal)
    assert result["status"] == "PASS"
    report = result["restart"]
    assert report["unpublished"]["task"] == 1
    assert report["published_unread"]["definite"] == int(arm == "kafka")
    assert report["backlog_union_definite"] == 1
    assert len(report["overlap_attempts"]) == int(arm == "kafka")
    controls = {r["control"]: r for r in j6.checker_controls(verify, restart, terminal)}
    assert controls["omit_accepted_id"] == {
        "control": "omit_accepted_id",
        "reason": "MISSING_ACCEPTED_ID",
        "identity": ID,
    }
    assert controls["omit_receipt"]["reason"] == "MISSING_RECEIPT"
    assert controls["duplicate_receipt"]["reason"] == "DUPLICATE_RECEIPT"
    assert "hide_unread" in controls if arm == "kafka" else "hide_unpublished" in controls


def test_missing_accepted_work_cannot_pass_empty_reconciliation():
    sender, _, _, _, _ = packets("pg")
    with pytest.raises(j6.EvidenceError, match="MISSING_ACCEPTED_ID") as failure:
        j6.reconcile_work(sender, {"workflows": []})
    assert failure.value.identity == ID
    assert failure.value.status == "INTEGRITY_FAILURE"


@pytest.mark.parametrize(
    ("arm", "change", "reason"),
    [
        ("kafka", "offset", "INVALID_OFFSET_RANGE"),
        ("kafka", "record", "MISSING_BROKER_RECORD"),
        ("pg", "no_permit", "MISSING_ACK_PERMIT"),
        ("pg", "early", "PREMATURE_FINALISATION"),
        ("pg", "forged", "PERMIT_CLAIM_BINDING"),
        ("pg", "ack_order", "DELIVERY_CAUSAL_ORDER"),
        ("pg", "result", "RECEIPT_BINDING"),
    ],
)
def test_invalid_or_violating_arm(arm, change, reason):
    sender, restart, terminal, worker, permits = packets(arm)
    if change == "offset":
        lane = j6.lane_for(EVENT)
        restart["after"]["lanes"][lane].update(next=1, has_commit=True)
    elif change == "record":
        restart["records"].clear()
    elif change == "no_permit":
        worker.clear()
    elif change == "early":
        terminal["snapshot"]["tables"]["publications"][0]["published_at"] = RESTART
    elif change == "forged":
        permits[0]["proof"]["claim"] = dict(permits[0]["proof"]["claim"], worker_id="bad")
    elif change == "ack_order":
        next(row for row in worker if row["stage"] == "ack_issue")["monotonic_ns"] = 1
    elif change == "result":
        terminal["snapshot"]["tables"]["receipts"][0]["result"] = "wrong"
    with pytest.raises(j6.EvidenceError, match=reason):
        j6.verify(arm, sender, restart, terminal, worker, permits)


def test_permit_binding_claim_must_match_the_durable_claim_row():
    # The permit's proof is compared with the claim row as a whole (R556), so a forged proof
    # is rejected there. This forges the binding's claim fields instead, which only the key
    # comparison against the claim row sees before the later delivery join.
    _, _, terminal, _, permits = packets("pg")
    permits[0]["binding"]["claim_request_id"] = "replayed-from-another-claim"
    tables = terminal["snapshot"]["tables"]
    with pytest.raises(j6.EvidenceError) as failure:
        j6.reconcile_delivery("pg", tables, [], permits, {}, set(), "terminal")
    assert "PERMIT_CLAIM_BINDING" in str(failure.value)


def test_kafka_crossing_retained_as_possible():
    sender, restart, terminal, worker, permits = packets("kafka")
    restart["before"]["lanes"][j6.lane_for(EVENT)]["end"] = 0
    result = j6.verify("kafka", sender, restart, terminal, worker, permits)["restart"]
    assert result["published_unread"]["definite"] == 0
    assert result["published_unread"]["possible"] == 1
    assert result["crossings"][0]["record"]["event_id"] == EVENT


def test_restart_offset_inventory_requires_the_exact_missing_notice():
    _, restart, _, _, _ = packets("kafka")
    restart["records"].clear()
    with pytest.raises(j6.EvidenceError, match="MISSING_BROKER_RECORD") as failure:
        j6.read_cut("kafka", restart)
    assert failure.value.identity == (j6.lane_for(EVENT), 0)


def test_unreadable_direct_ack_cannot_pass_the_transport_join():
    _, _, terminal, _, permits = packets("pg")
    with pytest.raises(j6.EvidenceError, match="MISSING_ACK_PERMIT"):
        j6.reconcile_delivery(
            "pg", terminal["snapshot"]["tables"], [], permits, {}, set(), "terminal"
        )


def test_relay_publications_follow_serial_task_batch_order():
    item = {
        "event_type": "attempt.dispatch",
        "relay_owner": "owner",
        "pass_id": "pass",
        "topic": "durable-agent.tasks.v1",
        "at": PROOF,
        "created_at": CREATED,
        "relay_attempt": 1,
        "event_id": EVENT,
        "batch_index": 0,
    }
    later = dict(item, event_id="00000000-0000-0000-0000-000000000002", batch_index=1)
    batch = [
        dict(item, stage="pass_start"),
        dict(item, stage="batch_member"),
        dict(later, stage="batch_member"),
        dict(item, stage="publish_start"),
        dict(item, stage="publish_end"),
        dict(item, stage="finalize_ack"),
        dict(later, stage="publish_start"),
    ]
    receipts = [{"broker_acknowledged": True, "event_id": EVENT, "relay_attempt": 1}]
    j6.check_relay_trace(batch, receipts)
    bad = copy.deepcopy(batch)
    bad[4], bad[6] = bad[6], bad[4]
    with pytest.raises(j6.EvidenceError, match="RELAY_SERIAL_ORDER"):
        j6.check_relay_trace(bad, receipts)
    bad = copy.deepcopy(batch)
    bad[1]["event_id"], bad[2]["event_id"] = bad[2]["event_id"], bad[1]["event_id"]
    with pytest.raises(j6.EvidenceError, match="RELAY_BATCH_ORDER"):
        j6.check_relay_trace(bad, receipts)
    with pytest.raises(j6.EvidenceError, match="MISSING_RELAY_FINALISATION"):
        j6.check_relay_trace(batch[:5], receipts)


def test_slot_occupancy_rejects_a_second_admission():
    sender, restart, terminal, worker, permits = packets("pg")
    worker = [dict(row, worker="pod") for row in worker]
    worker.insert(1, dict(worker[0], delivery_id="other"))
    with pytest.raises(j6.EvidenceError, match="SLOT_OCCUPANCY"):
        j6.verify("pg", sender, restart, terminal, worker, permits)


def sender_fixture(activity="pure.echo"):
    workload = "a" * 32
    at = 1_800_000_000_000_000_000
    schedule = {
        "workload_id": workload,
        "execution_id": "j6-kafka",
        "origin_ns": at,
        "arm": "pure",
        "rate": "1",
        "count": 1,
        "cap": 16,
        "seed": 0,
        "namespace": "j6",
        "stop_ns": at + 10**9,
        "request_timeout": "10s",
        "dispatch_journal": "j2.dispatch-journal.v1",
    }
    schedule_bytes = json.dumps(schedule).encode()
    identity = f"dur053-{workload}-0-000000"
    payload = {"run_id": workload, "sequence": 0}
    request = {
        "submission_key": identity,
        "workflow_id": identity,
        "namespace": "j6",
        "actor_id": "dur053-loadgen",
        "definition_version": 1,
        "definition_id": f"dur053-{workload}-pure.echo",
        "initial_node_id": "pure.echo",
        "payload": payload,
        "initial_input": payload,
    }
    request_bytes = json.dumps(request, sort_keys=True, separators=(",", ":")).encode()
    line = lambda row: json.dumps(row, separators=(",", ":")).encode() + b"\n"  # noqa: E731
    plan = {
        "sequence": 0,
        "key": identity,
        "workflow_id": identity,
        "outcome": "NOT_SENT",
        "scheduled_ns": 0,
        "scheduled_at": "2027-01-15T08:00:00Z",
        "request": request,
        "activity": activity,
        "expected": payload,
    }
    result = [
        line(
            {
                "event": "plan",
                "schema": "j2.dispatch-journal.v1",
                "execution_id": "j6-kafka",
                "schedule_sha256": hashlib.sha256(schedule_bytes).hexdigest(),
                "origin_ns": at,
                "plan": {
                    "arm": "pure",
                    "concurrency": 16,
                    "schema": "dur053.arrivals.v1",
                    "status": "IN_PROGRESS",
                    "offered": 1,
                    "run_id": workload,
                    "namespace": "j6",
                    "seed": 0,
                    "rate": 1,
                    "rows": [plan],
                },
            }
        ),
        line(
            {
                "event": "intent",
                "sequence": 0,
                "key": identity,
                "workflow_id": identity,
                "at_ns": 0,
                "cutoff_ns": 10**9,
                "prepared_ns": -3 * 10**9,
                "request_sha256": hashlib.sha256(request_bytes).hexdigest(),
            }
        ),
    ]
    result.append(
        line(
            {
                "event": "precommit",
                "count": 1,
                "sha256": hashlib.sha256(b"".join(result)).hexdigest(),
            }
        )
    )

    def flush(batch, stamp):
        return {
            "event": "flush",
            "batch": batch,
            "sync_entry_ns": stamp,
            "sync_return_ns": stamp,
            "lock_acquired_ns": None,
            "directory_sync_return_ns": stamp,
        }

    result += [
        line(flush(0, -3 * 10**9)),
        line(
            {
                "event": "outcome",
                "sequence": 0,
                "key": identity,
                "batch": 1,
                "dispatch_intent_ns": 0,
                "transport_entry_ns": 1,
                "request_written_ns": 2,
                "completed_ns": 3,
                "refusal_ns": None,
                "in_flight_at_release": 1,
                "write_callbacks": 1,
                "status": 200,
                "outcome": "accepted",
                "error": "",
                "acknowledged_workflow_id": identity,
            }
        ),
        line(flush(1, 4)),
    ]
    result.append(
        line(
            {
                "event": "closed",
                "count": 1,
                "sha256": hashlib.sha256(b"".join(result[3:])).hexdigest(),
            }
        )
    )
    return b"".join(result), schedule_bytes


def test_sender_replays_the_sealed_plan_and_matches_schedule():
    journal, schedule = sender_fixture()
    assert j6.sender_rows(journal, schedule)[0]["sender_outcome"] == "accepted"
    with pytest.raises(j6.EvidenceError, match="SENDER_PLAN"):
        j6.sender_rows(journal, schedule + b" ")
    with pytest.raises(j6.EvidenceError, match="SENDER_SEALS"):
        j6.sender_rows(journal.replace(b'"status":200', b'"status":201'), schedule)


def test_sender_rejects_a_resealed_non_pure_plan():
    journal, schedule = sender_fixture("other")
    with pytest.raises(j6.EvidenceError, match="SENDER_PURE_WORKLOAD"):
        j6.sender_rows(journal, schedule)


def test_durable_claim_hash_must_match_the_immutable_witness():
    sender, restart, terminal, worker, permits = packets("pg")
    terminal["snapshot"]["tables"]["attempts"][0]["claim_token_sha256"] = "b" * 64
    with pytest.raises(j6.EvidenceError, match="DURABLE_CLAIM_BINDING"):
        j6.verify("pg", sender, restart, terminal, worker, permits)


def test_claim_commit_uses_the_first_positive_independent_read():
    _, _, terminal, _, permits = packets("pg")
    rows = [{"kind": "cut", "data": terminal}, {"kind": "permit", "data": permits[0]}]
    report = j6.claim_brackets(rows, terminal)
    assert report[0]["first_positive_upper_ns"] == j6.stamp(PROOF)
    rows[1]["data"]["proof"]["read_upper"] = CREATED
    with pytest.raises(j6.EvidenceError, match="CLAIM_COMMIT_BRACKET"):
        j6.claim_brackets(rows, terminal)


def test_claimed_permit_lower_bound_compares_instants():
    sender, restart, terminal, worker, permits = packets("pg")
    claims = terminal["snapshot"]["tables"]["claims"]
    permits[0]["proof"]["claim"] = copy.deepcopy(permits[0]["proof"]["claim"])
    permits[0]["proof"]["claim"]["lower_bound"] = "2026-12-02T00:00:02Z"
    claims[0]["lower_bound"] = "2026-12-02T00:00:02+00:00"

    result = j6.verify("pg", sender, restart, terminal, worker, permits)
    assert result["status"] == "PASS"

    sender, restart, terminal, worker, permits = packets("pg")
    permits[0]["proof"]["claim"] = copy.deepcopy(permits[0]["proof"]["claim"])
    permits[0]["proof"]["claim"]["lower_bound"] = CREATED
    with pytest.raises(j6.EvidenceError, match="PERMIT_CLAIM_BINDING"):
        j6.verify("pg", sender, restart, terminal, worker, permits)


@pytest.mark.parametrize(
    ("left", "right"),
    [
        ("2026-12-05T21:09:07.46145Z", "2026-12-05T21:09:07.46145+00:00"),
        ("2026-12-05T21:09:07.46145Z", "2026-12-05T21:09:07.461450+00:00"),
        ("2026-12-05T21:09:07Z", "2026-12-05T21:09:07.000000+00:00"),
        ("2026-12-05T21:09:07.461450123Z", "2026-12-05T23:09:07.461450123+02:00"),
    ],
)
@pytest.mark.parametrize("field", sorted(j6.TIME_FIELDS))
def test_same_row_treats_every_timestamp_spelling_of_one_instant_as_equal(field, left, right):
    base = {"workflow_id": ID, "iteration": 0}
    assert j6.same_row(dict(base, **{field: left}), dict(base, **{field: right}))
    assert j6.canonical({field: left}) == j6.canonical({field: right})


@pytest.mark.parametrize(
    "other",
    ["2026-12-05T21:09:07.461451+00:00", "2026-12-05T21:09:07.46145+00:01", "2026-12-05T21:09:08Z"],
)
def test_same_row_rejects_a_different_instant(other):
    left = {"lower_bound": "2026-12-05T21:09:07.46145Z", "worker_id": "w"}
    assert not j6.same_row(left, dict(left, lower_bound=other))


@pytest.mark.parametrize(
    ("field", "other"),
    [
        ("worker_id", "w2"),
        ("event_id", EVENT.replace("1", "A").upper()),
        ("iteration", "0"),
        ("iteration", False),
        ("claim_token_sha256", "A" * 64),
    ],
)
def test_same_row_keeps_every_other_field_exact(field, other):
    row = {
        "worker_id": "w",
        "event_id": EVENT,
        "iteration": 0,
        "claim_token_sha256": "a" * 64,
        "lower_bound": "2026-12-05T21:09:07Z",
    }
    twin = dict(row, lower_bound="2026-12-05T21:09:07+00:00")
    assert j6.same_row(row, twin)
    assert not j6.same_row(row, dict(twin, **{field: other}))


def test_same_row_distinguishes_null_from_missing_and_a_stamp_from_null():
    row = {"published_at": None, "event_id": EVENT}
    assert j6.same_row(row, dict(row))
    assert not j6.same_row(row, {"event_id": EVENT})
    assert not j6.same_row(row, dict(row, published_at="2026-12-05T21:09:07Z"))
    assert not j6.same_row(dict(row, published_at="2026-12-05T21:09:07Z"), row)


def test_same_row_with_fields_ignores_the_others_but_not_a_missing_one():
    left = {"created_at": "2026-12-05T21:09:07Z", "published_at": None, "x": 1}
    right = {"created_at": "2026-12-05T21:09:07+00:00", "published_at": "2026-12-06T00:00:00Z"}
    assert j6.same_row(left, right, ("created_at",))
    with pytest.raises(KeyError):
        j6.same_row(left, right, ("x",))


def test_claim_witness_history_accepts_the_two_serializations_of_one_claim():
    _, _, terminal, _, permits = packets("pg")
    durable = terminal["snapshot"]["tables"]["claims"]
    durable[0] = dict(durable[0], lower_bound="2026-12-02T00:00:03+00:00")
    permits[0]["proof"]["claim"] = dict(permits[0]["proof"]["claim"], lower_bound=PROOF)
    rows = [{"kind": "cut", "data": terminal}, {"kind": "permit", "data": permits[0]}]
    assert j6.claim_brackets(rows, terminal)[0]["lower_bound"] == "2026-12-02T00:00:03+00:00"
    snapshot = copy.deepcopy(terminal["snapshot"])
    snapshot["tables"]["claims"][0]["lower_bound"] = "2026-12-02T00:00:03.000+00:00"
    rows.append({"kind": "snapshot", "data": {"value": snapshot, **bracket_of(snapshot)}})
    rows.append(
        {"kind": "claims", "data": {"value": [permits[0]["proof"]["claim"]]} | bracket_of(snapshot)}
    )
    assert len(j6.claim_brackets(rows, terminal)) == 1


@pytest.mark.parametrize(
    "change",
    [
        {"lower_bound": "2026-12-02T00:00:02Z"},
        {"worker_id": "other"},
        {"claim_token_sha256": "b" * 64},
    ],
)
def test_claim_witness_history_rejects_a_real_difference_in_a_mixed_serialization(change):
    _, _, terminal, _, permits = packets("pg")
    terminal["snapshot"]["tables"]["claims"][0] = dict(
        terminal["snapshot"]["tables"]["claims"][0], lower_bound="2026-12-02T00:00:03+00:00"
    )
    claim = dict(permits[0]["proof"]["claim"], lower_bound=PROOF)
    permits[0]["proof"]["claim"] = dict(claim, **change)
    rows = [{"kind": "cut", "data": terminal}, {"kind": "permit", "data": permits[0]}]
    with pytest.raises(j6.EvidenceError, match="CLAIM_WITNESS_HISTORY"):
        j6.claim_brackets(rows, terminal)


def bracket_of(snapshot):
    return {"db_lower": snapshot["db_lower"], "db_upper": snapshot["db_upper"]}


def test_restart_lineage_and_finalisation_compare_instants_not_spellings():
    sender, restart, terminal, worker, permits = packets("pg")
    row = restart["snapshot"]["tables"]["outbox"][0]
    row.update(publish_state="PUBLISHED", published_at=FINALIZED)
    publication = copy.deepcopy(terminal["snapshot"]["tables"]["publications"][0])
    restart["snapshot"]["tables"]["publications"] = [publication]
    terminal["snapshot"]["tables"]["publications"][0]["published_at"] = "2026-12-02T00:00:04+00:00"
    publication["published_at"] = FINALIZED
    row["created_at"] = "2026-12-02T00:00:01+00:00"
    assert j6.verify("pg", sender, restart, terminal, worker, permits)["status"] == "PASS"
    row["created_at"] = "2026-12-02T00:00:02Z"
    with pytest.raises(j6.EvidenceError, match="RESTART_OUTBOX_LINEAGE"):
        j6.verify("pg", sender, restart, terminal, worker, permits)
    row["created_at"] = "2026-12-02T00:00:01+00:00"
    publication["published_at"] = RESTART
    with pytest.raises(j6.EvidenceError, match="RESTART_FINALISATION_JOIN"):
        j6.verify("pg", sender, restart, terminal, worker, permits)


def test_relay_pass_boundaries_without_an_event_belong_to_their_pass_and_are_not_events():
    boundary = {
        "relay_owner": "owner",
        "pass_id": "pass",
        "topic": "durable-agent.tasks.v1",
        "at": PROOF,
        "batch_index": -1,
    }
    rows = [
        dict(boundary, stage="pass_start"),
        dict(boundary, stage="claim_end"),
        dict(boundary, stage="pass_end"),
    ]
    j6.check_relay_trace(rows, [])
    with pytest.raises(j6.EvidenceError, match="MISSING_RELAY_PASS"):
        j6.check_relay_trace(rows[:1] + [dict(rows[2], pass_id="other")], [])
    with pytest.raises(j6.EvidenceError, match="RELAY_PASS_BINDING"):
        j6.check_relay_trace(rows[:2] + [dict(rows[2], relay_owner="intruder")], [])


MS = 1_000_000


def with_failures(worker, statuses):
    """The fixture ledger with failed permit calls between disposition and permit.

    Stages are 100 ms apart; each failed try lasts 1 ms and the next try starts
    after the 25 ms pause, so every try and the permit fall inside the bound.
    """
    rows = [dict(r, worker="pod", monotonic_ns=100 * MS * r["monotonic_ns"]) for r in worker]
    at = next(i for i, r in enumerate(rows) if r["stage"] == "permit")
    base = {k: v for k, v in rows[at].items() if k != "permit_id"}
    failed = []
    start = 101 * MS
    for n, status in enumerate(statuses, 1):
        failed.append(
            dict(
                base,
                stage="permit_failed",
                permit_try=n,
                try_start_ns=start,
                status=status,
                reason="worker identity is unproved",
                monotonic_ns=start + MS,
            )
        )
        start += MS + j6.PERMIT_RETRY_NS + MS
    rows[at].update(permit_try=len(statuses) + 1, try_start_ns=start, accepted_ns=start + MS)
    return rows[:at] + failed + rows[at:]


@pytest.mark.parametrize("arm", ["kafka", "pg"])
def test_permit_retries_of_a_claimed_delivery_are_accepted(arm):
    sender, restart, terminal, worker, permits = packets(arm)
    worker = with_failures(worker, [409, 0, 503])
    result = j6.verify(arm, sender, restart, terminal, worker, permits)
    assert result["status"] == "PASS"
    assert result["dispositions"] == {"CLAIMED": 1}


def test_an_exhausted_permit_retry_leaves_an_unacknowledged_delivery():
    sender, restart, terminal, worker, permits = packets("pg")
    worker = with_failures(worker, [])
    lost = {k: v for k, v in worker[1].items() if k not in {"permit_id", "monotonic_ns", "stage"}}
    lost["delivery_id"] = "lost"
    failed = dict(lost, stage="permit_failed")
    exhausted = [
        dict(lost, stage="admitted", monotonic_ns=-90 * MS),
        dict(lost, stage="disposition", monotonic_ns=-80 * MS),
        dict(
            failed,
            permit_try=1,
            status=409,
            reason="",
            try_start_ns=-79 * MS,
            monotonic_ns=-78 * MS,
        ),
        dict(
            failed, permit_try=2, status=0, reason="x", try_start_ns=-50 * MS, monotonic_ns=-49 * MS
        ),
        dict(lost, stage="released", monotonic_ns=-40 * MS),
    ]
    result = j6.verify("pg", sender, restart, terminal, exhausted + worker, permits)
    assert result["status"] == "PASS"
    # R565: the delivery lifetime ends at its release.
    exhausted[3]["monotonic_ns"] = -30 * MS
    with pytest.raises(j6.EvidenceError, match="PERMIT_FAILURE_RECORD"):
        j6.verify("pg", sender, restart, terminal, exhausted + worker, permits)


@pytest.mark.parametrize(
    ("change", "reason"),
    [
        ("non_transient", "PERMIT_RETRY_RULE"),
        ("duplicate", "PERMIT_RETRY_RULE"),
        ("past_bound", "PERMIT_RETRY_RULE"),
        ("try_gap", "PERMIT_FAILURE_RECORD"),
        ("try_text", "PERMIT_FAILURE_RECORD"),
        ("other_binding", "PERMIT_FAILURE_RECORD"),
        ("other_worker", "PERMIT_FAILURE_RECORD"),
        ("status_float", "PERMIT_FAILURE_RECORD"),
        ("status_range", "PERMIT_FAILURE_RECORD"),
        ("long_reason", "PERMIT_FAILURE_RECORD"),
        ("before_disposition", "PERMIT_FAILURE_RECORD"),
        ("after_permit", "PERMIT_FAILURE_RECORD"),
        ("out_of_order", "PERMIT_FAILURE_RECORD"),
        ("no_admission", "MISSING_DELIVERY_ADMISSION"),
        ("no_delivery_id", "PERMIT_FAILURE_RECORD"),
        ("no_try_start", "PERMIT_FAILURE_RECORD"),
        ("try_start_after_end", "PERMIT_FAILURE_RECORD"),
        ("admission_worker", "PERMIT_FAILURE_RECORD"),
        ("short_pause", "PERMIT_RETRY_RULE"),
        ("try_past_bound", "PERMIT_RETRY_RULE"),
        ("late_permit", "PERMIT_RETRY_RULE"),
        ("permit_short_pause", "PERMIT_RETRY_RULE"),
        ("permit_try", "PERMIT_RETRY_RULE"),
        ("permit_untimed", "PERMIT_RETRY_RULE"),
    ],
)
def test_permit_failures_outside_the_amendment_3_rule_are_rejected(change, reason):
    sender, restart, terminal, worker, permits = packets("pg")
    worker = with_failures(worker, [409, 409])
    first, second = (r for r in worker if r["stage"] == "permit_failed")
    if change == "non_transient":
        first["status"] = 400
    elif change == "duplicate":
        for row in worker:
            row.update(disposition="DUPLICATE_ALREADY_CLAIMED")
    elif change == "past_bound":
        second["monotonic_ns"] = j6.DELIVERY_BOUND_NS
        for row in worker:
            if row["stage"] not in {"admitted", "disposition", "permit_failed"}:
                row["monotonic_ns"] += j6.DELIVERY_BOUND_NS
    elif change == "try_gap":
        second["permit_try"] = 3
    elif change == "try_text":
        first["permit_try"] = "1"
    elif change == "other_binding":
        second["attempt_number"] = 2
    elif change == "other_worker":
        second["worker"] = "other-pod"
    elif change == "status_float":
        first["status"] = 409.0
    elif change == "status_range":
        first["status"] = 99
    elif change == "long_reason":
        first["reason"] = "x" * (j6.PERMIT_REASON_CHARS + 1)
    elif change == "before_disposition":
        first["try_start_ns"] = 5 * MS
    elif change == "after_permit":
        second["monotonic_ns"] = 250 * MS
    elif change == "out_of_order":
        first["monotonic_ns"] = second["monotonic_ns"] + 1
    elif change == "no_admission":
        worker.append(dict(second, delivery_id="unadmitted"))
    elif change == "no_delivery_id":
        # Sol's probe: such a row used to be skipped silently.
        worker.append({k: v for k, v in second.items() if k != "delivery_id"})
    elif change == "no_try_start":
        del first["try_start_ns"]
    elif change == "try_start_after_end":
        first["try_start_ns"] = first["monotonic_ns"] + 1
    elif change == "admission_worker":
        worker[0]["worker"] = "other-pod"
    elif change == "short_pause":
        # Sol's probe: failures 1 ns apart.
        second["try_start_ns"] = first["monotonic_ns"] + 1
    elif change == "try_past_bound":
        first["try_start_ns"], first["monotonic_ns"] = 960 * MS, 961 * MS
        second["try_start_ns"], second["monotonic_ns"] = 1001 * MS, 1002 * MS
        for row in worker:
            if row["stage"] not in {"admitted", "disposition", "permit_failed"}:
                row["monotonic_ns"] += j6.DELIVERY_BOUND_NS
        permit = next(r for r in worker if r["stage"] == "permit")
        permit.update(try_start_ns=1030 * MS, accepted_ns=1031 * MS)
    elif change == "late_permit":
        # Sol's probe: a permit over 2 s after admission.
        permit = next(r for r in worker if r["stage"] == "permit")
        for row in worker:
            if row["stage"] not in {"admitted", "disposition", "permit_failed"}:
                row["monotonic_ns"] += 2 * j6.DELIVERY_BOUND_NS
        permit["accepted_ns"] = permit["monotonic_ns"] - MS
    elif change == "permit_short_pause":
        next(r for r in worker if r["stage"] == "permit")["try_start_ns"] = second["monotonic_ns"]
    elif change == "permit_try":
        next(r for r in worker if r["stage"] == "permit")["permit_try"] = 2
    elif change == "permit_untimed":
        del next(r for r in worker if r["stage"] == "permit")["accepted_ns"]
    with pytest.raises(j6.EvidenceError, match=reason):
        j6.verify("pg", sender, restart, terminal, worker, permits)


def test_a_repeated_stage_other_than_a_failed_permit_call_is_still_rejected():
    sender, restart, terminal, worker, permits = packets("pg")
    worker = with_failures(worker, [409])
    worker.insert(4, dict(next(r for r in worker if r["stage"] == "permit")))
    with pytest.raises(j6.EvidenceError, match="REPEATED_DELIVERY_STAGE"):
        j6.verify("pg", sender, restart, terminal, worker, permits)


def refusal_row(sequence, stage="identity", status=409, reason="slot has no observed container"):
    data = {"sequence": sequence, "stage": stage, "status": status, "reason": reason}
    return {"kind": "refusal", "data": data}


def test_witness_refusals_are_counted_by_stage_and_status():
    rows = [
        {"kind": "permit", "data": {}},
        refusal_row(2),
        refusal_row(1, "binding", 400, "invalid J6 permit binding"),
        refusal_row(3, "journal", 503, "permit journal unavailable"),
    ]
    assert j6.witness_refusals(rows) == {
        "count": 3,
        "by_stage": {"binding/400": 1, "identity/409": 1, "journal/503": 1},
    }
    assert j6.witness_refusals([]) == {"count": 0, "by_stage": {}}
    proved = refusal_row(4, "state", 409, "durable disposition is unproved")
    proved["data"].update(worker_id="pod:0", dropped=2)
    assert j6.witness_refusals([proved])["count"] == 1


@pytest.mark.parametrize(
    "bad",
    [
        refusal_row(1, "auth", 401),
        refusal_row(1, "identity", 503),
        refusal_row(0),
        refusal_row(j6.REFUSAL_CAP + 1),
        refusal_row("1"),
        refusal_row(1, reason="é" * 129),
        refusal_row(1, reason=None),
        {"kind": "refusal", "data": dict(refusal_row(1)["data"], worker_id="pod:0")},
        {"kind": "refusal", "data": dict(refusal_row(1)["data"], dropped=-1)},
    ],
    ids=["stage", "status", "zero", "cap", "text", "long", "none", "unproved_worker", "dropped"],
)
def test_malformed_witness_refusals_are_rejected(bad):
    with pytest.raises(j6.EvidenceError, match="WITNESS_REFUSAL_RECORD"):
        j6.witness_refusals([refusal_row(2), bad])


def test_a_repeated_witness_refusal_sequence_is_rejected():
    with pytest.raises(j6.EvidenceError, match="WITNESS_REFUSAL_RECORD"):
        j6.witness_refusals([refusal_row(1), refusal_row(1)])


def ledger_delivery(disposition="CLAIMED", statuses=(409, 409), permit=True):
    """One delivery as the worker writes it: admission carries only the notice."""
    notice = {"delivery_id": "d", "transport": "kafka", "event_id": EVENT, "lane": 0, "slot": 0}
    notice.update(event_type="attempt.dispatch", offset=4)
    binding = dict(notice, **ATTEMPT, disposition=disposition, worker_id="pod:0")
    if disposition == "CLAIMED":
        binding.update(claim_request_id="r", claim_token_sha256="a" * 64)
    stages = {
        "admitted": dict(notice, stage="admitted", worker="pod", monotonic_ns=0),
        "disposition": dict(binding, stage="disposition", worker="pod", monotonic_ns=10 * MS),
    }
    failures = [
        dict(binding, stage="permit_failed", worker="pod", permit_try=n, status=s, reason="")
        | {"try_start_ns": 30 * MS * n - 19 * MS, "monotonic_ns": 30 * MS * n - 18 * MS}
        for n, s in enumerate(statuses, 1)
    ]
    if permit:
        start = 30 * MS * (len(statuses) + 1) - 19 * MS
        stages["permit"] = dict(
            binding,
            stage="permit",
            worker="pod",
            monotonic_ns=start + 2 * MS,
            permit_try=len(statuses) + 1,
            try_start_ns=start,
            accepted_ns=start + MS,
        )
    return stages, failures


@pytest.mark.parametrize(
    ("change", "reason"),
    [
        ("duplicate", "PERMIT_RETRY_RULE"),
        ("attempt", "PERMIT_FAILURE_RECORD"),
        ("try", "PERMIT_FAILURE_RECORD"),
    ],
    ids=["duplicate", "attempt", "try"],
)
def test_check_permit_failures_binds_each_retry(change, reason):
    stages, failures = ledger_delivery()
    j6.check_permit_failures("d", stages, failures)
    if change == "duplicate":
        stages, failures = ledger_delivery("DUPLICATE_ALREADY_CLAIMED")
    elif change == "attempt":
        failures[1]["attempt_number"] = 2
    else:
        failures[0]["permit_try"] = 2
    with pytest.raises(j6.EvidenceError, match=reason):
        j6.check_permit_failures("d", stages, failures)


def test_check_permit_failures_rejects_a_retry_started_past_the_bound():
    # The last failure was not retried after it, so only its start time is wrong.
    stages, failures = ledger_delivery(permit=False)
    failures[0].update(try_start_ns=960 * MS, monotonic_ns=961 * MS)
    failures[1].update(try_start_ns=1001 * MS, monotonic_ns=1002 * MS)
    with pytest.raises(j6.EvidenceError, match="PERMIT_RETRY_RULE"):
        j6.check_permit_failures("d", stages, failures)
    failures[1].update(try_start_ns=999 * MS, monotonic_ns=1002 * MS)
    j6.check_permit_failures("d", stages, failures)


def test_check_permit_failures_lets_the_last_failure_end_without_a_retry():
    # A last non-transient or late failure is allowed: it was not retried.
    stages, failures = ledger_delivery("DUPLICATE_ALREADY_CLAIMED", (400,), permit=False)
    failures[0]["monotonic_ns"] = 5 * j6.DELIVERY_BOUND_NS
    j6.check_permit_failures("d", stages, failures)
    stages, failures = ledger_delivery(statuses=(409, 500), permit=False)
    j6.check_permit_failures("d", stages, failures)
