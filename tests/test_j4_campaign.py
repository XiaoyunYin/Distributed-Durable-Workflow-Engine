"""Offline controller and checker fixtures. Hosted evidence is required for qualification."""

import base64
import json
import shutil
import subprocess
import zipfile
from argparse import Namespace
from copy import deepcopy
from textwrap import dedent

import pytest

from deploy.j4 import campaign, cells
from deploy.j4.checker import VerdictError, check, check_observation, negative_controls
from deploy.j4.evidence import (
    ARMS,
    SECOND,
    admit,
    digest,
    read_jsonl,
    registered_plan,
    schedule,
    seal,
    verify_index,
    write_json,
)
from deploy.j4.overlay import Overlay
from deploy.j4.relay_preflight import RELAY_SWITCH, RelaySelection

PROVIDER = "j4.recorded-llm"
MATCH = "92b3bc136a6617117cfac28e4324b272b6bf6b72ab5d137a948cb9fc0d25e751"
WRONG = "7fd339f77e3935f75c39a7436f7c71dd74f4644f87c3f5968120ce9095e06522"
WORKFLOW = "test-workflow"
MS = 1_000_000
TOPIC = "durable-agent.tasks.v1"
GROUP = "runtime-workers-v1"
SCRIPTS = {
    "C0": (200,),
    "C1": ("cut", 200),
    "C2": (200,),
    "C3": (422,),
    "C4": (200,),
    "B0": (1, 0, 12, 200),
    "B1": ("unused", 1, 200),
    "B2": ("cut", 1, 200),
    "B3": (20, 200),
    "B4": (1, 0, 12, 0),
    "B5": (1, 0, 12, 200),
}
REPLACEMENT = "replacement-session"
REVISION = "a" * 40
RUNTIME_ID = "sha256:" + "b" * 64


def encode(value):
    return base64.b64encode(value.encode()).decode()


def hook(data, name, stamp, step=PROVIDER, *, number=1, session="test-session", **fields):
    label = step if number == 1 else f"{step}-{number}"
    identity = {
        "workflow": WORKFLOW,
        "node": step,
        "attempt": str(number),
        "iteration": "0",
        "worker": f"test-worker-{label}",
        "request": f"test-request-{label}",
        "token_hash": f"test-token-hash-{label}",
    }
    data["worker"].append(
        {
            "hook": name,
            "process_session": session,
            "boot_id": "test-boot",
            "monotonic_ns": stamp,
            "fields": {**identity, **{k: str(v) for k, v in fields.items()}},
        }
    )


def add_attempt(
    data, node, event, starting, payload, *, number=1, state="SUCCEEDED", session="test-session"
):
    label = node if number == 1 else f"{node}-{number}"
    db, stamp = data["db"], f"committed-{label}"
    identity = {"workflow_id": WORKFLOW, "node_id": node, "iteration": 0, "attempt_number": number}
    attempt = {
        **identity,
        "state": state,
        "is_current": False,
        "result": payload,
        "worker_id": f"test-worker-{label}",
        "worker_request_id": f"test-request-{label}",
        "claim_token_hash": f"test-token-hash-{label}",
        "committed_at": stamp,
        "transaction_id": stamp,
    }
    db["attempts"].append(attempt)
    offset = len(db["inbox"])
    key = encode(event)
    data["broker"].append(
        {
            "kind": "notice",
            "event_id": event,
            "key_b64": key,
            "value_b64": encode(json.dumps(identity)),
            "offset": offset,
            "partition": 0,
            "event_type": "attempt.dispatch",
            "schema_version": 1,
            "headers": [
                ["event-id", key],
                ["workflow-id", encode(WORKFLOW)],
                ["event-type", encode("attempt.dispatch")],
                ["schema-version", encode("1")],
            ],
            "at_ns": starting - MS,
            "boot_id": "test-boot",
        }
    )
    hook(
        data,
        "j4_offset_committed",
        starting,
        node,
        number=number,
        session=session,
        topic=TOPIC,
        partition=0,
        offset=offset,
        next_offset=offset + 1,
        disposition="ACCEPTED",
        event=event,
        consumer=GROUP,
    )
    hook(data, "attempt_claimed", starting + MS, node, number=number, session=session)
    db["inbox"].append(
        {
            "consumer_id": GROUP,
            "event_id": event,
            "kafka_offset": offset,
            "kafka_partition": 0,
            "disposition": "ACCEPTED",
        }
    )
    db["outbox"].append(
        {
            "workflow_id": WORKFLOW,
            "event_id": event,
            "topic": TOPIC,
            "schema_version": 1,
            "event_type": "attempt.dispatch",
            "payload": identity,
            "publish_state": "PUBLISHED",
            "aggregate_revision": len(db["history"]),
        }
    )
    first = len(db["history"]) + 1
    if state == "TIMED_OUT":
        db["history"].append(
            {
                **identity,
                "revision": first,
                "reason": "TIMEOUT_REPLACEMENT",
                "new_state": "RUNNABLE",
            }
        )
        return
    for rev, reason, kind, body in (
        (first, "ATTEMPT_RESULT_RECORDED", "activity.result", payload),
        (
            first + 1,
            "RESULT_CONSUMED",
            "workflow.result_consumed",
            {**identity, "attempt_state": state},
        ),
    ):
        db["history"].append(
            {
                **identity,
                "revision": rev,
                "reason": reason,
                "new_state": "SUCCEEDED"
                if node == "pure.echo"
                else (
                    "FAILED"
                    if state == "FAILED_FINAL" and reason == "RESULT_CONSUMED"
                    else "RUNNABLE"
                ),
                "actor_id": attempt["worker_id"],
                "committed_at": stamp,
                "transaction_id": stamp,
            }
        )
        db["outbox"].append(
            {
                "workflow_id": WORKFLOW,
                "event_id": f"event-{rev}",
                "event_type": kind,
                "aggregate_revision": rev,
                "payload": body,
                "topic": "durable-agent.events.v1",
            }
        )


def broker_offset(data, offset, stamp):
    data["broker"].append(
        {
            "kind": "offset",
            "offset": offset,
            "boot_id": "test-boot",
            "at_ns": stamp,
        }
    )


def kill_witness(boundary, request, ready, pre_db, open_calls=()):
    return {
        "boundary_ns": boundary,
        "request_ns": request,
        "death_ns": request + 20 * MS,
        "ready_ns": ready,
        "pre_db": {"request_ns": boundary - 2 * MS, "observed_ns": boundary - MS, "db": pre_db},
        "open_calls": list(open_calls),
        "old_session": "test-session",
        "new_session": REPLACEMENT,
        "old_container": "worker-original",
        "new_container": "worker-replacement",
        "exit_code": 137,
        "old_process_gone": True,
    }


def add_replacement(data, starting, next_issue, payload):
    arm, db = data["arm"], data["db"]
    first = db["reservations"][0] if db["reservations"] else None
    boundary = first["observed_ns"] + 10 * MS if arm == "B3" else starting + 100 * MS
    request = first["observed_ns"] + 500 * MS if arm == "B3" else boundary + 10 * MS
    ready = request + 100 * MS
    pre_reservations = [deepcopy(first)] if first else []
    if arm in {"B1", "B2"}:
        pre_reservations[0].update(outcome=None, observed_ns=None, eligible_ns=None)
    pre_db = {
        "workflows": [data["submit"]["response"]["workflow"]],
        "attempts": [db["attempts"][0] | {"state": "CLAIMED", "is_current": True}],
        "history": db["history"][:1],
        "reservations": pre_reservations,
    }
    active = arm in {"C1", "B2"}
    data["cut"] = kill_witness(boundary, request, ready, pre_db, ["call-1"] if active else [])
    if active:
        data["stub"][-1]["at_ns"] = request + MS
    broker_offset(data, 1, starting + 5 * MS)
    if arm == "B1":
        hook(data, "cut_held", boundary - 5 * MS, arm=arm)
    claim = ready + 10 * MS
    add_attempt(
        data, PROVIDER, "replacement-dispatch", claim, payload, number=2, session=REPLACEMENT
    )
    if first:
        read = claim + 2 * MS
        hook(
            data,
            "j4_provider",
            read,
            number=2,
            session=REPLACEMENT,
            event="schedule_read",
            at_ns=read,
            outcome_ns=first["observed_ns"],
            eligible_ns=first["eligible_ns"],
        )
    return next_issue


def add_redelivery(data, request):
    db = data["db"]
    offset = db["offsets"][0]["next_offset"]
    ack = request + 2 * MS
    original = data["broker"][0]
    data["broker"].extend(
        [
            {**original, "at_ns": ack, "offset": offset},
            {
                "kind": "republished",
                "boot_id": "test-boot",
                "offset": offset,
                "partition": 0,
                "original_offset": 0,
                "send_ns": request + MS,
            },
        ]
    )
    db["offsets"][0]["next_offset"] = offset + 1
    broker_offset(data, offset + 1, ack)
    hook(
        data,
        "j4_offset_committed",
        ack,
        session=REPLACEMENT if data["arm"] == "C2" else "test-session",
        topic=TOPIC,
        consumer=GROUP,
        partition=0,
        offset=offset,
        next_offset=offset + 1,
        disposition="ALREADY_HANDLED",
        event=original["event_id"],
    )
    data["redelivery"].append(
        {
            "offset": offset,
            "original_offset": 0,
            "request_ns": request,
            "ack_ns": ack,
            "durable": {"observed_ns": ack + MS, "db": deepcopy(db)},
        }
    )
    return ack


def add_control_evidence(data, starting, terminal):
    arm, db = data["arm"], data["db"]
    if arm == "C2":
        pre_db = {
            "workflows": db["workflows"],
            "attempts": db["attempts"][:1],
            "history": db["history"][:2],
            "outbox": db["outbox"][:2],
            "nodes": db["nodes"][:1],
        }
        cut = kill_witness(starting + 150 * MS, starting + 200 * MS, starting + 500 * MS, pre_db)
        cut["release_request_ns"] = cut["ready_ns"] + 10 * MS
        data["cut"] = cut
        broker_offset(data, 1, starting + 5 * MS)
        hook(data, "cut_held", starting + 120 * MS, arm="C2")
        for event, when in (
            ("held", starting + 130 * MS),
            ("released", cut["release_request_ns"] + MS),
        ):
            data["scheduler"].append(
                {
                    "event": event,
                    "workflow_id": WORKFLOW,
                    "monotonic_ns": when,
                    "boot_id": "test-boot",
                }
            )
        data["observation_end_ns"] = add_redelivery(data, terminal + 10 * MS) + 30 * SECOND
    elif arm == "C4":
        data["cut"] = kill_witness(
            starting - 900 * MS,
            starting - 850 * MS,
            starting - 500 * MS,
            {"workflows": [], "attempts": []},
        )
    elif arm == "B4":
        add_redelivery(data, terminal + 10 * MS)
        latest = db["reservations"][-1]["deadline_ns"] + 34_789 * MS
        add_redelivery(data, latest + SECOND)
        data["observation_end_ns"] = latest + 10 * SECOND


def sample(arm="B0", repeat=1):
    call_base = 100 * SECOND
    cell = f"j4-{arm.lower()}-{repeat}"
    wrong = arm == "C3"
    failure = {"C3": "RECORDED_REQUEST_MISMATCH", "B4": "PROVIDER_BUDGET_EXHAUSTED"}.get(arm)
    result_state = "FAILED_FINAL" if failure else "SUCCEEDED"
    prompt = "Return fixture beta." if wrong else "Return fixture alpha."
    fixture = {"model": "recorded-llm-v1", "prompt": prompt}
    script = SCRIPTS[arm]
    replaced = arm in {"C1", "B1", "B2", "B3"}
    resilient = arm.startswith("B")
    workflow = {
        "workflow_id": WORKFLOW,
        "namespace": cell,
        "submission_key": WORKFLOW,
        "definition_id": "j4.recorded-llm-recovery",
        "definition_version": 1,
    }
    clocks = {}
    for role in ("runtime", "worker", "stub"):
        clocks[role] = {
            "before_ns": call_base - SECOND,
            "remote_ns": call_base - SECOND + MS,
            "after_ns": call_base - SECOND + 2 * MS,
        }
    data = {
        "schema": "j4.cell.v1",
        "arm": arm,
        "cell": cell,
        "repeat": repeat,
        "workflow_id": WORKFLOW,
        "namespace": cell,
        "clock_start": {"boot_id": "test-boot", "samples": clocks},
        "submit": {
            "request_ns": call_base - 20 * MS,
            "accepted_ns": call_base - 10 * MS,
            "request": {"submission_key": WORKFLOW, "payload": fixture, "initial_input": fixture},
            "status": 201,
            "response": {"created": True, "workflow": {**workflow, "revision": 1}},
        },
        "stub": [],
        "scheduler": [],
        "broker": [],
        "worker": [],
        "cut": None,
        "redelivery": [],
        "db": {
            k: []
            for k in (
                "workflows",
                "nodes",
                "attempts",
                "outbox",
                "inbox",
                "offsets",
                "history",
                "reservations",
            )
        },
    }
    db = data["db"]
    db["unexpected_results"] = 0
    db["history"].append(
        {"workflow_id": WORKFLOW, "revision": 1, "reason": "SUBMITTED", "new_state": "RUNNABLE"}
    )
    payload = (
        {"reason": failure}
        if failure
        else {
            "completion": "fixture alpha",
            "request_sha256": MATCH,
            "provider_call_id": f"call-{len(script)}",
        }
    )
    first_session = REPLACEMENT if arm == "C4" else "test-session"
    add_attempt(
        data,
        PROVIDER,
        "provider-dispatch",
        call_base,
        None if replaced else payload,
        state="TIMED_OUT" if replaced else result_state,
        session=first_session,
    )
    issued = call_base + 35 * MS
    for ordinal, kind in enumerate(script, 1):
        pending = kind in {"unused", "cut"}
        status = (
            kind if isinstance(kind, int) and kind >= 200 else 0 if not kind or pending else 429
        )
        retry_after = kind if status == 429 else 0
        number = 2 if replaced and ordinal > 1 else 1
        session = REPLACEMENT if number == 2 else first_session
        terminal = ordinal == len(script)
        call_id = f"call-{ordinal}"
        origin = issued + (2000 if not status else 45) * MS
        before = issued + 20 * MS
        received = issued + 30 * MS
        details = {
            "call_id": call_id,
            "ordinal": ordinal,
            "workflow_id": WORKFLOW,
            "node_id": PROVIDER,
            "cell": cell,
        }
        reply = origin + (10 * MS if not status else 0)
        delay = 3400 if arm == "B5" else (2302, 4484, 8486, 16039)[ordinal - 1]
        eligible = origin + max(delay * MS, retry_after * SECOND) if status != 200 else None
        if resilient:
            hook(
                data,
                "j4_provider",
                issued + MS,
                number=number,
                session=session,
                event="reserved",
                at_ns=issued + MS,
                **details,
            )
            db["reservations"].append(
                {
                    "workflow_id": WORKFLOW,
                    "node_id": PROVIDER,
                    "iteration": 0,
                    "attempt_number": number,
                    "call_id": call_id,
                    "boot_id": "test-boot",
                    "sequence": ordinal,
                    "issued_ns": issued,
                    "deadline_ns": issued + 2 * SECOND,
                    "observed_ns": origin,
                    "outcome": "ambiguous"
                    if pending
                    else {
                        0: "timeout",
                        429: "rate_limited",
                        200: "success",
                    }[status],
                    "retry_after_seconds": retry_after,
                    "eligible_ns": eligible,
                    "terminal_state": result_state if terminal else None,
                    "terminal_payload": payload if terminal else None,
                    "committed_at": "test-commit",
                }
            )
        if kind != "unused":
            hook(
                data,
                "j4_provider",
                before + MS,
                number=number,
                session=session,
                event="send",
                at_ns=before + MS,
                before_ns=before,
                **details,
            )
        if not pending:
            hook(
                data,
                "j4_provider",
                reply,
                number=number,
                session=session,
                event="reply",
                at_ns=reply,
                status=status,
                deadline_ns=issued + 2 * SECOND,
                retry_after_seconds=retry_after,
                **details,
            )
            if resilient:
                hook(
                    data,
                    "j4_provider",
                    reply + MS,
                    number=number,
                    session=session,
                    event="outcome_committed",
                    at_ns=reply + MS,
                    outcome_ns=origin,
                    eligible_ns=eligible or 0,
                    **details,
                )
        if kind == "unused":
            issued = add_replacement(data, call_base, eligible + 10 * MS, payload)
            continue
        n = len(data["stub"]) + 1
        common = {"boot_id": "test-boot"}
        data["stub"].extend(
            [
                {
                    **common,
                    **details,
                    "event": "receipt",
                    "sequence": n,
                    "at_ns": received,
                    "attempt": number,
                    "iteration": 0,
                    "request_sha256": WRONG if wrong else MATCH,
                    "matched": not wrong,
                    "branch": retry_after if status == 429 else "success" if status else "withhold",
                    "header_names": [
                        "host",
                        "content-type",
                        "content-length",
                        "connection",
                        "x-j4-cell",
                        "x-j4-workflow",
                        "x-j4-node",
                        "x-j4-iteration",
                        "x-j4-attempt",
                        "x-j4-ordinal",
                        "x-j4-call",
                    ],
                },
                {
                    **common,
                    "event": "response" if status else "withhold",
                    "sequence": n + 1,
                    "at_ns": received + MS,
                    "receipt_sequence": n,
                    "status": status,
                    "retry_after": retry_after,
                    "payload": payload if status in {200, 422} else {},
                },
                {
                    **common,
                    "event": "close",
                    "at_ns": reply + MS,
                    "sequence": n + 2,
                    "receipt_sequence": n,
                    "disposition": "response_complete" if status else "peer_closed",
                },
            ]
        )
        issued = ((eligible if resilient else None) or origin) + 10 * MS
        if ordinal == 1 and replaced:
            issued = add_replacement(data, call_base, issued, payload)
    hook(data, "j4_result_receipt", issued + MS, number=number, session=session)
    success = not failure
    db["nodes"].append(
        {
            "workflow_id": WORKFLOW,
            "node_id": PROVIDER,
            "input": fixture,
            "iteration": 0,
            "accepted_result": payload if success else None,
        }
    )
    if success:
        successor_session = REPLACEMENT if arm == "C2" else session
        add_attempt(
            data,
            "pure.echo",
            "echo-dispatch",
            issued + SECOND,
            payload,
            session=successor_session,
        )
        db["nodes"].append(
            {
                "workflow_id": WORKFLOW,
                "node_id": "pure.echo",
                "input": payload,
                "iteration": 0,
                "accepted_result": payload,
            }
        )
    db["workflows"].append(
        {
            **workflow,
            "revision": len(db["history"]),
            "state": "SUCCEEDED" if success else "FAILED",
        }
    )
    db["offsets"].append(
        {
            "consumer_id": GROUP,
            "next_offset": len(db["inbox"]),
            "kafka_partition": 0,
            "topic": TOPIC,
        }
    )
    final = (origin if arm == "B4" else issued) + 2 * SECOND
    broker_offset(data, len(db["inbox"]), final)
    data["terminal"] = {"lower_ns": final - MS, "observed_ns": final}
    data["observation_end_ns"] = final + (30 * SECOND if not resilient else MS)
    add_control_evidence(data, call_base, final)
    final = data["observation_end_ns"]
    data["clock_end"] = {
        "boot_id": "test-boot",
        "samples": {
            role: {
                "before_ns": final + 2 * MS,
                "remote_ns": final + 3 * MS,
                "after_ns": final + 4 * MS,
            }
            for role in clocks
        },
    }
    return data


def write_jsonl(path, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8")


def bundle(path, mode):
    images = {}
    for role, image_id in (("runtime", RUNTIME_ID), ("worker", "sha256:" + "c" * 64)):
        archive = path / "images" / f"{role}.tar.gz"
        archive.parent.mkdir(parents=True, exist_ok=True)
        archive.write_bytes(f"synthetic {role} archive".encode())
        images[role] = {
            "id": image_id,
            "tag": f"j4-{role}:{REVISION}",
            "archive_sha256": digest(archive),
        }
        if mode == "measurement":
            archive.unlink()
    rows = registered_plan(mode)
    selection = RelaySelection()
    for row in rows:
        trace = sample(row["arm"], row["repeat"])
        verdict = check(trace)
        assert verdict["status"] == "pass", (row["cell"], verdict)
        row.update(
            status="pass",
            cleanup="pass",
            verdict=verdict,
            accepted=True,
            counts=campaign.cell_counts(trace),
            elapsed_seconds=1,
            reset_seconds=1,
        )
        cell_path = path / row["path"]
        write_json(cell_path / "cell.json", trace)
        write_jsonl(cell_path / "broker.jsonl", trace["broker"])
        for source, filename in {
            "worker": "worker/worker.jsonl",
            "stub": "stub/stub.jsonl",
            "scheduler": "runtime/scheduler.jsonl",
        }.items():
            write_jsonl(cell_path / "raw" / filename, trace[source])
        overlay = Overlay(
            row["cell"],
            row["cell"],
            row["arm"],
            WORKFLOW,
            images["runtime"]["tag"],
            images["worker"]["tag"],
            selection,
        )
        write_json(cell_path / "overlay.json", [overlay.runtime("10.96.0.2", "10.96.0.3")])
        write_json(cell_path / "images.json", {role: spec["id"] for role, spec in images.items()})
        health = {
            "status": "ok",
            "relay_switch": RELAY_SWITCH,
            "relay_value": "1",
            "effective_relay_mode": "repaired",
        }
        write_json(
            cell_path / "relay.json",
            selection.confirm_health(health, REVISION, RUNTIME_ID, RUNTIME_ID),
        )
    record = {
        "schema": "j4.campaign.v1",
        "mode": mode,
        "source_revision": REVISION,
        "reviewed_head": REVISION,
        "run_attempt": "1",
        "run_id": "42",
        "job_id": 43,
        "status": "pass",
        "cleanup": "pass",
        "relay_selection": selection.environment(),
        "inputs": campaign.tracked_inputs(),
        "images": images,
        "cells": rows,
        "allowances": dict.fromkeys((*ARMS, "bootstrap", "reset", "closeout"), 1),
        "counts": campaign.counts(rows),
        "closeout_started_unix": 1_000,
    }
    if mode == "qualification":
        record["checker_controls"] = negative_controls(sample(), path / "checker-controls")
        before = [dict(row) for row in sample("C0")["stub"]]
        after = before + [
            before[0] | {"sequence": 4, "branch": "duplicate_id"},
            before[1] | {"sequence": 5},
            before[2] | {"sequence": 6},
        ]
        write_json(
            path / "journal-reopen/reopen.json",
            {
                "old_pod": "original",
                "new_pod": "replacement",
                "before": before,
                "after": after,
            },
        )
        write_jsonl(path / "journal-reopen/raw/stub/stub.jsonl", after)
    write_json(path / "campaign.json", record)
    seal(path)
    return record


@pytest.fixture
def qualification_bundle(tmp_path):
    root = tmp_path / "qualification"
    return root, bundle(root, "qualification")


@pytest.mark.parametrize("arm", ARMS)
def test_all_registered_cells_replay(arm):
    verdict = check(sample(arm))
    assert verdict["status"] == "pass", verdict


def test_complete_qualification_and_each_indexed_input(qualification_bundle):
    root, record = qualification_bundle
    assert campaign.replay(root) == record
    assert record["counts"]["accepted"] == record["counts"]["pass"] == 11
    index = root / "sha256.json"
    files = [index, *(root / filename for filename in json.loads(index.read_bytes()))]
    for path in files:
        original = path.read_bytes()
        try:
            path.write_bytes(b"{}\n" if path == index else original + b"\n")
            with pytest.raises(ValueError, match="index"):
                campaign.replay(root)
        finally:
            path.write_bytes(original)
    assert campaign.replay(root) == record


@pytest.mark.parametrize(
    ("filename", "mutate", "message"),
    [
        ("campaign.json", lambda d: d.update(run_attempt="2"), "first attempt"),
        ("campaign.json", lambda d: d["allowances"].update(reset=121), "stage allowances"),
        (
            "campaign.json",
            lambda d: d["images"]["runtime"].update(archive_sha256="d" * 64),
            "image seal",
        ),
        ("j4-c0-1/cell.json", lambda d: d["submit"].update(status=200), "independent replay"),
        (
            "j4-c0-1/relay.json",
            lambda d: d.update(effective_relay_mode="legacy"),
            "selected repaired",
        ),
        (
            "j4-c0-1/images.json",
            lambda d: d.update(runtime="sha256:" + "d" * 64),
            "image or overlay",
        ),
        (
            "j4-c0-1/overlay.json",
            lambda d: d[0]["spec"]["containers"][0]["env"].pop(),
            "explicit repaired",
        ),
        (
            "journal-reopen/reopen.json",
            lambda d: d.update(new_pod=d["old_pod"]),
            "stub replacement",
        ),
        (
            "checker-controls/missing-call.json",
            lambda d: d.update(observation_end_ns=1),
            "mutated evidence",
        ),
    ],
)
def test_qualification_rejects_resealed_contradictions(
    qualification_bundle, filename, mutate, message
):
    root, _ = qualification_bundle
    path = root / filename
    value = json.loads(path.read_bytes())
    mutate(value)
    write_json(path, value)
    seal(root)
    with pytest.raises(ValueError, match=message):
        campaign.replay(root)


def test_complete_measurement_replays_all_three_repeats(tmp_path):
    record = bundle(tmp_path, "measurement")
    assert campaign.replay(tmp_path) == record
    assert record["counts"]["accepted"] == record["counts"]["pass"] == 33


def test_measurement_admits_only_reviewed_exact_head_first_attempt(
    qualification_bundle,
    monkeypatch,
    tmp_path,
):
    root, _ = qualification_bundle
    archive = tmp_path / "artifact.zip"
    with zipfile.ZipFile(archive, "w") as zipped:
        for path in root.rglob("*"):
            if path.is_file():
                zipped.write(path, path.relative_to(root).as_posix())
    sha = digest(archive)
    artifact = {
        "name": "j4-qualification-42-1",
        "digest": "sha256:" + sha,
        "id": 44,
        "expired": False,
    }
    run = {
        "id": 42,
        "head_sha": REVISION,
        "path": ".github/workflows/j4.yml@main",
        "event": "workflow_dispatch",
        "run_attempt": 1,
        "conclusion": "success",
    }
    job = {
        "id": 43,
        "name": "J4 qualification",
        "conclusion": "success",
        "steps": [{"name": "Retain complete or partial J4 evidence", "conclusion": "success"}],
        "completed_at": "1970-01-01T00:17:00+00:00",
    }
    monkeypatch.setenv("GITHUB_REPOSITORY", "owner/repo")
    base = "repos/owner/repo/actions/runs/42"
    responses = {
        f"{base}/attempts/1": run,
        f"{base}/artifacts?per_page=100": {"total_count": 1, "artifacts": [artifact]},
        f"{base}/attempts/1/jobs": {"total_count": 1, "jobs": [job]},
    }
    monkeypatch.setattr(campaign, "github", responses.__getitem__)

    def download(command, *, stdout, **_):
        assert command == ["gh", "api", "repos/owner/repo/actions/artifacts/44/zip"]
        stdout.write(archive.read_bytes())

    monkeypatch.setattr(campaign.subprocess, "run", download)
    args = Namespace(
        reviewed_head=REVISION,
        review_round="646",
        qualification_run="42",
        qualification_attempt="1",
        qualification_digest=sha,
    )
    scratch = tmp_path / "admission"
    scratch.mkdir()
    _, receipt = campaign.load_qualification(args, scratch, REVISION)
    assert receipt["artifact_id"] == 44 and receipt["allowances"]["closeout"] == 20
    for key, value in (
        ("qualification_attempt", "2"),
        ("reviewed_head", "b" * 40),
        ("review_round", ""),
    ):
        with pytest.raises(ValueError, match="exact-head review"):
            campaign.load_qualification(Namespace(**(vars(args) | {key: value})), scratch, REVISION)
    run["run_attempt"] = 2
    with pytest.raises(ValueError, match="does not match this candidate"):
        campaign.load_qualification(args, scratch, REVISION)


def test_frozen_cell_order_and_admission():
    qualification, measurement = schedule("qualification"), schedule("measurement")
    assert [cell["arm"] for cell in qualification] == list(ARMS)
    assert [cell["arm"] for cell in measurement] == list(ARMS) * 3
    assert len({cell["cell"] for cell in measurement}) == 33
    assert admit(qualification, {}, 0, bootstrap=True) == 125 * 60
    assert admit(measurement, {}, 0, bootstrap=True) == 279 * 60
    assert admit(measurement[1:], {"reset": 180}, 0, bootstrap=False) == (32 * 5 + 31 * 3 + 25) * 60
    with pytest.raises(ValueError, match="forecast"):
        admit(measurement, {"B4": 150 * 60}, 0, bootstrap=True)


@pytest.mark.parametrize("arm,control", [("B0", None), ("B5", "FIXED_DELAY_REJECTED")])
def test_independent_replay_timing(arm, control):
    row = sample(arm)
    verdict = check(row)
    assert verdict["status"] == "pass", verdict
    assert verdict["control"] == control
    assert [r["verdict"] for r in verdict["timing"]] == (
        ["inside"] * 3 if arm == "B0" else ["late", "early", "inside"]
    )
    row["worker"][-1]["process_session"] = "foreign"
    assert check(row)["reason"] == "OFFSET_BEFORE_CLAIM"


def test_negative_controls_copy_successful_evidence(tmp_path):
    trace = sample()
    pristine = deepcopy(trace)
    assert negative_controls(trace, tmp_path) == {
        "missing-call": {"status": "invalid", "reason": "MISSING_CALL"},
        "missing-history": {"status": "invalid", "reason": "MISSING_HISTORY"},
        "missing-reservation": {"status": "invalid", "reason": "MISSING_RESERVATION"},
    }
    assert trace == pristine
    missing = json.loads((tmp_path / "missing-reservation.json").read_bytes())
    assert len(missing["db"]["reservations"]) == 3
    assert check(pristine)["status"] == "pass"


def test_evidence_index_detects_changed_missing_and_unindexed_files(tmp_path):
    file = tmp_path / "provider-resilience/j4-b0-1/cell.json"
    write_json(file, sample())
    seal(tmp_path)
    verify_index(tmp_path)
    for operation in (lambda: write_json(file, {}), file.unlink, lambda: file.touch()):
        operation()
        with pytest.raises(ValueError, match="index"):
            verify_index(tmp_path)


def test_kill_boundary_requires_durable_ack_and_script_specific_proof():
    row = sample()
    traces = {name: row[name] for name in ("worker", "broker", "stub", "scheduler")}
    db = row["db"]
    db["attempts"] = [db["attempts"][0] | {"state": "CLAIMED", "is_current": True}]
    db["history"] = db["history"][:1]
    db["outbox"] = [event for event in db["outbox"] if event["event_type"] == "attempt.dispatch"]
    db["reservations"] = []
    traces["broker"].append({"kind": "offset", "offset": 1})
    receipt = traces["stub"][0]
    traces["stub"] = [receipt, {"event": "withhold", "receipt_sequence": receipt["sequence"]}]
    assert cells.boundary_ready("C1", traces, db, "test-session", WORKFLOW)
    assert not cells.boundary_ready("B2", traces, db, "test-session", WORKFLOW)
    db["reservations"] = [{"call_id": receipt["call_id"], "outcome": None}]
    assert cells.boundary_ready("B2", traces, db, "test-session", WORKFLOW)
    assert not cells.boundary_ready("B2", traces, db, "other-session", WORKFLOW)
    traces["stub"].append({"event": "close", "receipt_sequence": receipt["sequence"]})
    assert not cells.boundary_ready("B2", traces, db, "test-session", WORKFLOW)
    assert not cells.boundary_ready("C4", traces, db, "test-session", WORKFLOW)
    assert cells.boundary_ready(
        "C4",
        {"worker": [], "stub": []},
        {"workflows": [], "attempts": [], "outbox": []},
        "test-session",
        WORKFLOW,
    )


def test_c2_b1_and_b3_gates_cannot_substitute_for_one_another():
    row = sample()
    traces = {name: row[name] for name in ("worker", "broker", "stub", "scheduler")}
    db = row["db"]
    db["attempts"] = db["attempts"][:1]
    db["nodes"] = db["nodes"][:1]
    db["history"] = db["history"][:2]
    db["outbox"] = db["outbox"][:2]
    traces["broker"].append({"kind": "offset", "offset": 1})
    gate = {
        "hook": "cut_held",
        "process_session": "test-session",
        "fields": {"arm": "C2", "workflow": WORKFLOW},
    }
    traces["worker"].append(gate)
    traces["scheduler"].append({"event": "held"})
    assert cells.boundary_ready("C2", traces, db, "test-session", WORKFLOW)
    traces["scheduler"].clear()
    assert not cells.boundary_ready("C2", traces, db, "test-session", WORKFLOW)
    db["outbox"].pop()
    db["history"].pop()
    db["attempts"][0].update(state="CLAIMED", is_current=True)
    db["reservations"] = db["reservations"][:1]
    traces["stub"].clear()
    db["reservations"][0]["outcome"] = None
    assert not cells.boundary_ready("B1", traces, db, "test-session", WORKFLOW)
    traces["worker"].append(gate | {"fields": {"arm": "B1", "workflow": WORKFLOW}})
    assert cells.boundary_ready("B1", traces, db, "test-session", WORKFLOW)
    db["reservations"][0]["outcome"] = "rate_limited"
    assert not cells.boundary_ready("B1", traces, db, "test-session", WORKFLOW)
    assert cells.boundary_ready("B3", traces, db, "test-session", WORKFLOW)
    db["reservations"][0]["observed_ns"] += 1
    assert not cells.boundary_ready("B3", traces, db, "test-session", WORKFLOW)


@pytest.fixture
def hosted_args(monkeypatch, tmp_path):
    monkeypatch.setenv("GITHUB_SHA", REVISION)
    monkeypatch.setenv("GITHUB_RUN_ID", "101")
    monkeypatch.setenv("GITHUB_RUN_ATTEMPT", "1")
    monkeypatch.setenv("GITHUB_REPOSITORY", "owner/repo")
    monkeypatch.setenv("RUNNER_ENVIRONMENT", "github-hosted")
    monkeypatch.setattr(campaign, "github", lambda _: {"private": False})
    monkeypatch.setattr(
        campaign.subprocess,
        "check_output",
        lambda args, **_: REVISION if args[1] == "rev-parse" else b"",
    )
    return Namespace(
        output=tmp_path / "evidence",
        scratch=tmp_path / "private",
        job_started=0,
        mode="qualification",
        reviewed_head=REVISION,
        relay_switch=RELAY_SWITCH,
        relay_value="1",
    )


def test_qualification_refuses_before_construction_without_j9a(monkeypatch, hosted_args):
    monkeypatch.setattr(campaign, "read_json", lambda _: {"schema_version": 1, "switches": {}})
    monkeypatch.setattr(campaign, "Host", lambda *args: pytest.fail("qualification armed"))
    assert campaign.campaign(hosted_args) == 1
    verify_index(hosted_args.output)
    manifest = json.loads((hosted_args.output / "campaign.json").read_bytes())
    assert manifest["counts"]["unperformed"] == 11
    assert manifest["cleanup"] == "not-started"
    assert "requires a J9a switch entry" in manifest["error"]


@pytest.mark.parametrize("mode", ("qualification", "measurement"))
@pytest.mark.parametrize("mismatch", ("reviewed_head", "run_attempt"))
def test_hosted_admission_requires_reviewed_head_and_attempt_one(
    mode,
    mismatch,
    monkeypatch,
    hosted_args,
):
    hosted_args.mode = mode
    if mismatch == "reviewed_head":
        hosted_args.reviewed_head = "b" * 40
    else:
        monkeypatch.setenv("GITHUB_RUN_ATTEMPT", "2")
    monkeypatch.setattr(campaign, "Host", lambda *args: pytest.fail("hosted campaign armed"))
    assert campaign.campaign(hosted_args) == 1
    record = json.loads((hosted_args.output / "campaign.json").read_bytes())
    assert record["counts"]["unperformed"] == len(schedule(mode))
    assert "reviewed exact-head" in record["error"]
    verify_index(hosted_args.output)


@pytest.mark.parametrize("mode", ("qualification", "measurement"))
def test_disk_reclaim_precedes_admission_and_survives_capacity_refusal(
    monkeypatch,
    hosted_args,
    tmp_path,
    mode,
):
    hosted_args.mode = mode
    hosted_args.output = tmp_path / "j4-evidence"
    tooling, hosted = campaign.WORKFLOW.read_text(encoding="utf-8").split("\n  hosted:\n", 1)
    reclaim_step = "      - name: Reclaim J4 runner disk before admission\n"
    assert reclaim_step not in tooling and f"inputs.mode == '{mode}'" in hosted
    assert (
        hosted.index("Retain the unstarted J4 ledger")
        < hosted.index(reclaim_step)
        < hosted.index("Admit exact inputs and run registered J4 cells")
        < hosted.index("Retain complete or partial J4 evidence")
    )
    upload = hosted.split("Retain complete or partial J4 evidence", 1)[1].split("\n      - ", 1)[0]
    assert "if: always()" in upload and "path: ${{ runner.temp }}/j4-evidence/" in upload
    reclaim = hosted.split(reclaim_step, 1)[1].split("\n      - ", 1)[0]
    program = reclaim.split("python3 - <<'PY'\n", 1)[1].rsplit("\n          PY", 1)[0]

    output = hosted_args.output
    write_json(output / "campaign.json", {"status": "invalid", "cleanup": "not-started"})
    observations = {"free_bytes_before": 14 << 30, "free_bytes_after": 21 << 30}
    events = []
    available = iter(observations.values())

    def free(path):
        assert path == output
        events.append("disk_usage")
        return Namespace(free=next(available))

    def run(command, *, check):
        assert check
        events.append(command)

    monkeypatch.setenv("RUNNER_TEMP", str(tmp_path))
    with monkeypatch.context() as reclaim_mock:
        reclaim_mock.setattr(shutil, "disk_usage", free)
        reclaim_mock.setattr(subprocess, "run", run)
        exec(compile(dedent(program), "j4-disk-reclaim", "exec"), {})
    assert events == [
        "disk_usage",
        [
            "sudo",
            "rm",
            "-rf",
            "--",
            "/usr/share/dotnet",
            "/usr/local/lib/android",
            "/opt/ghc",
            "/opt/hostedtoolcache/CodeQL",
        ],
        ["docker", "image", "prune", "--all", "--force"],
        "disk_usage",
    ]
    receipt = output / "disk-reclaim.json"
    assert json.loads(receipt.read_bytes()) == observations
    verify_index(output)

    inventory = {"cpus": 4, "ram_bytes": 16 << 30, "free_bytes": 19 << 30}
    monkeypatch.setattr(campaign, "hosted_job", lambda *args: {"id": 43})
    monkeypatch.setattr(campaign, "runner_inventory", lambda _: inventory)
    monkeypatch.setattr(campaign, "Host", lambda *args: pytest.fail("hosted campaign armed"))
    assert campaign.campaign(hosted_args) == 1
    record = json.loads((output / "campaign.json").read_bytes())
    assert record["runner"] == inventory
    assert "minimum CPU, RAM or disk was not met" in record["error"]
    assert record["counts"]["unperformed"] == len(schedule(mode))
    assert record["cleanup"] == "not-started"
    assert json.loads(receipt.read_bytes()) == observations
    verify_index(output)


def test_stop_retains_conclusive_failure_when_teardown_fails(monkeypatch, hosted_args):
    def remove_namespace(self, namespace):
        if namespace != "j4-journal":
            raise RuntimeError("synthetic reset failure")

    def destroy(self):
        raise RuntimeError("synthetic teardown failure")

    class FailedCell:
        def __init__(self, topology, case):
            assert case == {"arm": "C0", "cell": "j4-c0-1", "repeat": 1}
            self.run = sample("C0")
            self.workflow = self.run["workflow_id"]

        def run_case(self, selection, revision):
            return {"status": "fail", "reason": "WRONG_TERMINAL_STATE"}

    def topology(host, overlay, path, stack):
        live = host.raw / overlay.cell
        live.mkdir()
        (live / "journal.txt").write_text("retained witness", encoding="utf-8")
        return None

    inventory = {"cpus": 4, "ram_bytes": 16 << 30, "free_bytes": 20 << 30}
    monkeypatch.setattr(campaign, "hosted_job", lambda *args: {"id": 43})
    monkeypatch.setattr(campaign, "runner_inventory", lambda _: inventory)
    monkeypatch.setattr(campaign.Host, "bootstrap", lambda self, output: None)
    monkeypatch.setattr(campaign.Host, "require_cell_cpu", lambda self: {})
    monkeypatch.setattr(campaign.Host, "remove_namespace", remove_namespace)
    monkeypatch.setattr(campaign.Host, "destroy", destroy)
    monkeypatch.setattr(campaign, "Topology", topology)
    monkeypatch.setattr(campaign, "Cell", FailedCell)
    monkeypatch.setattr(campaign, "seal_images", lambda host, images, output, prior: images)
    monkeypatch.setattr(
        campaign,
        "verify_stub_reopen",
        lambda host, overlay, destination: (host.raw / overlay.cell).mkdir(),
    )
    assert campaign.campaign(hosted_args) == 1
    output = hosted_args.output
    record = json.loads((output / "campaign.json").read_bytes())
    assert record["status"] == "fail" and record["cleanup"] == "invalid"
    assert record["counts"]["fail"] == 1 and record["counts"]["unperformed"] == 10
    retained = output / "retained-after-stop/raw/j4-c0-1/journal.txt"
    assert retained.read_text() == "retained witness"
    assert all(row.get("reason") for row in record["cells"][1:])
    assert not hosted_args.scratch.exists()
    verify_index(output)


def test_exhaustion_observes_both_real_dispositions_past_latest_eligible():
    deadline = 120 * SECOND
    latest = deadline + 34_789 * MS
    terminal = deadline + SECOND
    dispatch = {
        "kind": "notice",
        "offset": 0,
        "value_b64": encode(json.dumps({"node_id": PROVIDER, "iteration": 0, "attempt_number": 1})),
    }
    trace = {
        "arm": "B4",
        "submit": {"accepted_ns": 95 * SECOND},
        "broker": [dispatch],
        "worker": [],
        "terminal": {"lower_ns": terminal - MS, "observed_ns": terminal},
        "redelivery": [
            {
                "original_offset": 0,
                "offset": 1,
                "request_ns": terminal + MS,
                "ack_ns": terminal + SECOND,
            },
            {
                "original_offset": 0,
                "offset": 2,
                "request_ns": latest + SECOND,
                "ack_ns": latest + 2 * SECOND,
            },
        ],
        "observation_end_ns": latest + 10 * SECOND,
    }
    for delivery in trace["redelivery"]:
        hook(trace, "j4_offset_committed", delivery["ack_ns"], offset=delivery["offset"])
    reservations = {4: {"deadline_ns": deadline}}
    check_observation(trace, reservations)
    trace["observation_end_ns"] -= 1
    with pytest.raises(VerdictError, match="EXHAUSTION_OBSERVATION"):
        check_observation(trace, reservations)


def settling_cell(tmp_path, monkeypatch, *, catch_up_after):
    """A B1 cell at its final observation whose Kafka witness lags the durable offset (R497)."""
    trace = sample("B1")
    start = trace["observation_end_ns"]
    complete = trace["broker"]
    last = max(n for n, row in enumerate(complete) if row["kind"] == "offset")
    lagging = complete[:last] + complete[last + 1 :]
    next_offset = trace["db"]["offsets"][0]["next_offset"]
    assert complete[last]["offset"] == next_offset
    assert [r for r in lagging if r["kind"] == "offset"][-1]["offset"] != next_offset
    witness = tmp_path / "broker.jsonl"
    write_jsonl(witness, complete if catch_up_after == 0 else lagging)
    state = {"now": start, "snapshots": 0}

    def sleep(seconds):
        state["now"] += round(seconds * SECOND)
        if catch_up_after is not None and state["now"] - start >= catch_up_after * SECOND:
            write_jsonl(witness, complete)

    def snapshot():
        state["snapshots"] += 1
        return {"request_ns": state["now"], "observed_ns": state["now"], "db": trace["db"]}

    topology = Namespace(
        host=Namespace(mark=lambda *_: None),
        out=tmp_path,
        overlay=Namespace(workflow_id=WORKFLOW, namespace=trace["namespace"]),
        broker_file=witness,
        snapshot=snapshot,
        traces=lambda: {
            **{name: trace[name] for name in ("worker", "stub", "scheduler")},
            "broker": read_jsonl(witness),
        },
    )
    cell = cells.Cell(topology, {"cell": trace["cell"], "arm": "B1", "repeat": 1})
    cell.run.update(
        {key: trace[key] for key in ("submit", "terminal", "clock_start", "cut", "redelivery")}
    )
    cell.terminal = lambda: None
    cell.clocks = lambda: trace["clock_end"]
    monkeypatch.setattr(cells, "require_clock_continuity", lambda *_: None)
    monkeypatch.setattr(cells, "time", Namespace(monotonic_ns=lambda: state["now"], sleep=sleep))
    return cell, state, start, next_offset


def test_final_observation_waits_for_the_witness_to_sample_the_durable_offset(
    tmp_path, monkeypatch
):
    cell, state, start, next_offset = settling_cell(tmp_path, monkeypatch, catch_up_after=0.3)
    verdict = cell.finish()
    assert verdict["status"] == "pass", verdict
    broker = [r for r in cell.run["broker"] if r["kind"] == "offset"]
    assert broker[-1]["offset"] == next_offset
    # The accepted observation is the fresh snapshot taken after the witness caught up.
    assert 0.3 * SECOND <= cell.run["observation_end_ns"] - start < 5 * SECOND
    assert cell.run["observation_end_ns"] == state["now"] and state["snapshots"] > 1


def test_final_observation_does_not_wait_when_the_witness_is_current(tmp_path, monkeypatch):
    cell, state, start, _ = settling_cell(tmp_path, monkeypatch, catch_up_after=0)
    assert cell.finish()["status"] == "pass"
    assert cell.run["observation_end_ns"] == state["now"] == start
    assert state["snapshots"] == 1


def test_final_observation_gives_up_at_the_bound_and_the_checker_still_fails(tmp_path, monkeypatch):
    cell, state, start, _ = settling_cell(tmp_path, monkeypatch, catch_up_after=None)
    verdict = cell.finish()
    assert verdict == {"status": "fail", "reason": "BROKER_COMMITTED_OFFSET"}
    waited = cell.run["observation_end_ns"] - start
    assert (
        cells.WITNESS_SETTLE_SECONDS * SECOND
        <= waited
        < (cells.WITNESS_SETTLE_SECONDS + 1) * SECOND
    )
    assert (tmp_path / "cell.json").exists()
