"""Replay the J6 sender, independent witness and transport evidence offline."""

import argparse
import hashlib
import json
import re
import sys
import uuid
from collections import Counter, defaultdict
from datetime import datetime
from pathlib import Path

from j2_dispatch_journal import check_flush, check_intents, check_outcome, raw_digest

TASK = {"attempt.dispatch", "attempt.redispatch"}
TERMINAL_ATTEMPT = {
    "SUCCEEDED",
    "FAILED_RETRYABLE",
    "FAILED_FINAL",
    "TIMED_OUT",
    "REPLACED",
    "OUTCOME_UNKNOWN",
    "CANCELED",
}
DUPLICATE = "DUPLICATE_ALREADY_CLAIMED"
STALE = "STALE_SUPERSEDED"
ATTEMPT = ("workflow_id", "node_id", "iteration", "attempt_number")
CLAIM = (*ATTEMPT, "worker_id", "claim_request_id", "claim_token_sha256")
BINDING = (
    *ATTEMPT,
    "delivery_id",
    "transport",
    "event_id",
    "event_type",
    "lane",
    "slot",
    "offset",
    "relay_owner",
    "relay_attempt",
    "disposition",
    *CLAIM[4:],
)
BLANK = {"cut": None, "status": "INVALID"}
# Amendment 3: a CLAIMED delivery may re-request its permit after a transient
# refusal (status 0 = no HTTP response) while the 1 s delivery bound from
# admission has room. Every failed call is one `permit_failed` worker row.
PERMIT_RETRY_STATUSES = frozenset({0, 409, 503})
DELIVERY_BOUND_NS = 10**9
PERMIT_RETRY_NS = 25_000_000
PERMIT_REASON_CHARS = 256
# Every `permit_failed` row carries these fields; a row missing one is rejected,
# never skipped. A retried delivery's `permit` row carries PERMIT_TIMING.
PERMIT_FAILED_FIELDS = (
    "delivery_id",
    "worker",
    "slot",
    "permit_try",
    "try_start_ns",
    "status",
    "reason",
    "monotonic_ns",
)
PERMIT_TIMING = ("permit_try", "try_start_ns", "accepted_ns")
# Amendment 3: the witness journals each permit refusal with its stage.
REFUSAL_STATUS = {"binding": 400, "identity": 409, "kafka": 409, "state": 409, "journal": 503}
REFUSAL_CAP = 1024
OUTBOX_LINEAGE = ("event_type", "workflow_id", "payload", "created_at", "aggregate_revision")


class EvidenceError(ValueError):
    def __init__(self, reason, identity, *, integrity=False):
        self.reason, self.identity = reason, identity
        self.status = "INTEGRITY_FAILURE" if integrity else "INVALID"
        super().__init__(f"{reason}: {identity}")


def require(condition, reason, identity, *, integrity=False):
    if not condition:
        raise EvidenceError(reason, identity, integrity=integrity)


def key(row, fields=ATTEMPT):
    return tuple(row[k] for k in fields)


def index(rows, identity, reason):
    result = {}
    for row in rows:
        k = identity(row)
        require(k not in result, reason, k)
        result[k] = row
    return result


def same_keys(want, got, missing, unexpected, *, lost=False):
    for identity in sorted(want.keys() - got.keys()):
        require(False, missing, identity, integrity=lost)
    for identity in sorted(got.keys() - want.keys()):
        require(False, unexpected, identity)


def stamp(value):
    # Go timestamps can carry nanoseconds. Keep the fractional precision when
    # comparing the DB visibility brackets and publication timestamps.
    match = re.fullmatch(
        r"(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(?:\.(\d{1,9}))?(Z|[+-]\d\d:\d\d)", value
    )
    if not match:
        raise ValueError(f"invalid timestamp {value!r}")
    whole, fraction, zone = match.groups()
    return int(datetime.fromisoformat(whole + zone).timestamp()) * 10**9 + int(
        (fraction or "").ljust(9, "0")
    )


# SQL exports spell an instant "...+00:00" while the Go witness writes RFC 3339
# "...Z", and fractional zeros may differ. A row that crosses that boundary is
# only compared through canonical()/same_row(); every other field stays exact.
TIME_FIELDS = frozenset(
    {
        "lower_bound",
        "created_at",
        "published_at",
        "read_lower",
        "read_upper",
        "db_lower",
        "db_upper",
    }
)


def canonical(row, fields=None):
    """Map the timestamp fields of a flat row to integer nanoseconds."""
    return {
        k: stamp(row[k]) if k in TIME_FIELDS and isinstance(row[k], str) else row[k]
        for k in (row.keys() if fields is None else fields)
    }


def same_row(left, right, fields=None):
    # Compared as JSON so that 1 vs "1", 1 vs true, or null vs a missing key differ.
    a, b = canonical(left, fields), canonical(right, fields)
    return json.dumps(a, sort_keys=True) == json.dumps(b, sort_keys=True)


def bracket(row):
    lower, upper = stamp(row["db_lower"]), stamp(row["db_upper"])
    require(lower <= upper, "REVERSED_DB_BRACKET", row)
    return lower, upper


def digest(value):
    return hashlib.sha256(value).hexdigest()


def jsonl(raw):
    require(raw.endswith(b"\n"), "INCOMPLETE_JSONL", "file")
    return [json.loads(line) for line in raw.splitlines()]


def sender_rows(raw, schedule_raw):
    schedule = json.loads(schedule_raw)
    lines = raw.splitlines(keepends=True)
    rows = jsonl(raw)
    header = rows[0]
    plan = header["plan"]
    workload = schedule["workload_id"]
    count = schedule["count"]
    rate = float(schedule["rate"])
    origin = schedule["origin_ns"]
    # The Go plan uses float division and truncation towards zero.
    require(0 < rate <= 2 and 0 < count <= 420, "SENDER_GRID_SIZE", count)
    marks = [origin + int(i * 1e9 / rate) for i in range(count + 1)]
    require(
        header["event"] == "plan"
        and header["schema"] == "j2.dispatch-journal.v1"
        and header["schedule_sha256"] == digest(schedule_raw)
        and header["execution_id"] == schedule["execution_id"] != workload
        and header["origin_ns"] == origin
        and schedule["arm"] == plan["arm"] == "pure"
        and re.fullmatch(r"[0-9a-f]{32}", workload)
        and schedule["cap"] == plan["concurrency"] == 16
        and plan["schema"] == "dur053.arrivals.v1"
        and plan["status"] == "IN_PROGRESS"
        and plan["offered"] == len(plan["rows"]) == count
        and schedule["request_timeout"] == "10s"
        and not schedule.get("periods")
        and schedule["dispatch_journal"] == "j2.dispatch-journal.v1"
        and marks[-2] < schedule["stop_ns"] <= marks[-1]
        and plan["run_id"] == workload
        and plan["namespace"] == schedule["namespace"]
        and plan["seed"] == schedule["seed"]
        and plan["rate"] == rate,
        "SENDER_PLAN",
        header.get("execution_id"),
    )
    end = count + 1
    seal, closed = rows[end], rows[-1]
    require(
        seal["event"] == "precommit"
        and seal["count"] == count
        and seal["sha256"] == raw_digest(lines[:end])
        and closed["event"] == "closed"
        and closed["count"] == count
        and closed["sha256"] == raw_digest(lines[end + 1 : -1]),
        "SENDER_SEALS",
        header["execution_id"],
    )
    slots = [(a, min(b, schedule["stop_ns"])) for a, b in zip(marks[:-1], marks[1:], strict=True)]
    intents = rows[1:end]
    prepared = check_intents(plan, intents, slots, dict(schedule, run_id=workload))
    outcomes = {}
    batch, pending = 0, 0
    for row in rows[end + 1 : -1]:
        if row["event"] == "flush":
            require(batch == 0 or pending, "SENDER_EMPTY_FLUSH", batch)
            check_flush(row, batch, prepared=prepared if batch == 0 else None)
            batch, pending = batch + 1, 0
        else:
            seq = row["sequence"]
            require(
                row["event"] == "outcome"
                and type(seq) is int
                and 0 <= seq < count
                and seq not in outcomes
                and batch > 0
                and row["batch"] == batch
                and pending < 64,
                "SENDER_OUTCOME",
                seq,
            )
            issue = check_outcome(row, intents[seq], 16)
            require(
                issue is None and row["outcome"] in {"accepted", "uncertain"},
                "SENDER_VALIDITY",
                (row["key"], issue or row["outcome"]),
            )
            outcomes[seq] = row
            pending += 1
    require(len(outcomes) == count and batch > 1 and not pending, "SENDER_COVERAGE", count)
    for i, row in enumerate(plan["rows"]):
        value = {"run_id": workload, "sequence": i}
        require(
            row["activity"] == "pure.echo"
            and row["expected"] == value
            and row["request"]
            == {
                "definition_id": f"dur053-{workload}-pure.echo",
                "definition_version": 1,
                "initial_node_id": "pure.echo",
                "initial_input": value,
                "payload": value,
                "actor_id": "dur053-loadgen",
                "namespace": plan["namespace"],
                "submission_key": row["key"],
                "workflow_id": row["workflow_id"],
            },
            "SENDER_PURE_WORKLOAD",
            row["workflow_id"],
        )
    return [dict(row, sender_outcome=outcomes[i]["outcome"]) for i, row in enumerate(plan["rows"])]


def submission_hash(request):
    fields = ("definition_id", "definition_version", "initial_node_id", "initial_input", "payload")
    values = {k: request[k] for k in fields}
    for field in ("initial_input", "payload"):
        values[field] = dict(sorted(values[field].items()))
    return "sub-v1:" + digest(json.dumps(values, separators=(",", ":")).encode())


def reconcile_work(sender, tables, previously_committed=()):
    planned = index(sender, lambda row: row["workflow_id"], "DUPLICATE_PLANNED_ID")
    durable = index(tables["workflows"], lambda row: row["workflow_id"], "DUPLICATE_DURABLE_ID")
    accepted = {
        identity: row
        for identity, row in planned.items()
        if row["sender_outcome"] == "accepted"
        or identity in durable
        or identity in previously_committed
    }
    same_keys(accepted, durable, "MISSING_ACCEPTED_ID", "UNEXPECTED_DURABLE_ID", lost=True)
    for identity, workflow in durable.items():
        row = accepted[identity]
        request = row["request"]
        require(
            row["key"] == request["submission_key"] == workflow["submission_key"] == identity
            and request["workflow_id"] == identity
            and row["activity"] == "pure.echo"
            and workflow["definition_id"] == request["definition_id"]
            and workflow["definition_version"] == request["definition_version"]
            and workflow["submission_payload_hash"] == submission_hash(request),
            "SUBMISSION_BINDING",
            identity,
            integrity=True,
        )
    require(
        len(accepted) == len(planned),
        "UNRESOLVED_SUBMISSION",
        sorted(planned.keys() - accepted.keys()),
    )
    return durable


def lane_for(event_id):
    value = 2166136261
    for byte in event_id.encode():
        value = ((value ^ byte) * 16777619) & 0xFFFFFFFF
    signed = value if value < 2**31 else value - 2**32
    return abs(signed) % 8


def position(row):
    return row["lane"], row["offset"]


def task_identity(row):
    attempt = key(row["payload"])
    require(attempt[0] == row["workflow_id"], "OUTBOX_TASK_IDENTITY", row["event_id"])
    return attempt


def match_record(record, row):
    require(
        row["event_type"] in TASK
        and record["event_type"] == row["event_type"]
        and key(record) == task_identity(row)
        and lane_for(row["event_id"]) == record["lane"],
        "BROKER_OUTBOX_BINDING",
        (position(record), record["event_id"]),
    )


def read_cut(arm, cut):
    before, after = cut["before"], cut["after"]
    _, before_upper = bracket(before)
    snap_lower, snap_upper = bracket(cut["snapshot"])
    after_lower, _ = bracket(after)
    require(before_upper <= snap_lower <= snap_upper <= after_lower, "CUT_BRACKETS", cut["label"])
    require(bool(cut["snapshot"]["snapshot_id"]), "MISSING_DB_SNAPSHOT", cut["label"])
    left = index(before["lanes"], lambda row: row["lane"], "DUPLICATE_LANE")
    right = index(after["lanes"], lambda row: row["lane"], "DUPLICATE_LANE")
    require(set(left) == set(right) == set(range(8)), "INCOMPLETE_OFFSET_VECTOR", cut["label"])
    records = index(cut["records"], position, "DUPLICATE_BROKER_POSITION")
    definite, possible, crossings, committed = set(), set(), set(), set()
    inventory = set()
    for lane, a in left.items():
        b = right[lane]
        require(
            a["earliest"] == b["earliest"] == 0
            and 0 <= a["next"] <= a["end"] <= b["end"]
            and a["next"] <= b["next"] <= b["end"]
            and (not a["has_commit"] or b["has_commit"])
            and (a["has_commit"] or a["next"] == 0)
            and (b["has_commit"] or b["next"] == 0)
            and (cut["label"] != "restart" or a["next"] == b["next"]),
            "INVALID_OFFSET_RANGE",
            (cut["label"], lane),
        )
        require(
            arm != "pg" or a["end"] == b["end"] == 0, "PG_TASK_TOPIC_LEAKAGE", lane, integrity=True
        )
        inventory.update((lane, n) for n in range(b["end"]))
        definite.update((lane, n) for n in range(b["next"], a["end"]))
        possible.update((lane, n) for n in range(a["next"], b["end"]))
        crossings.update((lane, n) for n in range(a["end"], b["end"]))
        crossings.update((lane, n) for n in range(a["next"], b["next"]))
        committed.update((lane, n) for n in range(a["next"]))
    same_keys(
        dict.fromkeys(inventory), records, "MISSING_BROKER_RECORD", "UNEXPECTED_BROKER_RECORD"
    )
    return records, definite, possible, crossings, committed


def restart_report(arm, restart, final_rows, cut_views):
    records, definite, possible, crossings, _ = cut_views
    tables = restart["snapshot"]["tables"]
    snapshot_at = bracket(restart["snapshot"])[1]
    rows = index(tables["outbox"], lambda row: row["event_id"], "DUPLICATE_RESTART_OUTBOX")
    inventory = index(
        tables["outbox_inventory"],
        lambda row: row["event_id"],
        "DUPLICATE_RESTART_OUTBOX_INVENTORY",
    )
    same_keys(inventory, rows, "MISSING_RESTART_OUTBOX", "UNEXPECTED_RESTART_OUTBOX")
    pending = {
        event: row for event, row in rows.items() if row["publish_state"] in {"PENDING", "CLAIMED"}
    }
    for event, row in rows.items():
        final = final_rows.get(event)
        require(
            final is not None and same_row(final, row, OUTBOX_LINEAGE),
            "RESTART_OUTBOX_LINEAGE",
            event,
        )
    grouped = {}
    for row in pending.values():
        summary = grouped.setdefault(
            row["event_type"], {"rows": 0, "relay_attempts": 0, "oldest_ns": 0}
        )
        summary["rows"] += 1
        summary["relay_attempts"] += row["relay_attempts"]
        summary["oldest_ns"] = max(summary["oldest_ns"], snapshot_at - stamp(row["created_at"]))
    boundary = []
    for pos, record in sorted(records.items()):
        event = record["event_id"]
        require(event in final_rows, "BROKER_ORPHAN", (pos, event))
        match_record(record, final_rows[event])
        require(
            pos not in definite or event in rows, "DEFINITE_NOTICE_WITHOUT_OUTBOX", (pos, event)
        )
        if pos in crossings or (pos in possible and event in pending):
            boundary.append(
                {
                    "record": record,
                    "outbox_visible": event in rows,
                    "finalisation_after_snapshot": (
                        event in rows
                        and rows[event]["publish_state"] != "PUBLISHED"
                        and final_rows[event]["publish_state"] == "PUBLISHED"
                    ),
                    "offset_crossing": pos in crossings,
                }
            )
    pending_ids = {task_identity(row) for row in pending.values() if row["event_type"] in TASK}
    definite_ids = {key(records[pos]) for pos in definite}
    possible_ids = {key(records[pos]) for pos in possible}
    workflows = {row["workflow_id"] for row in tables["workflows"]}
    claims = {key(row) for row in tables["claims"]}
    backlog = {
        key(row)
        for row in tables["attempts"]
        if row["state"] == "DISPATCHABLE"
        and row["is_current"]
        and key(row) not in claims
        and row["workflow_id"] in workflows
    }
    return {
        "arm": arm,
        "unpublished": {
            "total": len(pending),
            "by_type": grouped,
            "task": sum(r["event_type"] in TASK for r in pending.values()),
            "event": sum(r["event_type"] not in TASK for r in pending.values()),
            "task_attempts": len(pending_ids),
        },
        "published_unread": {
            "definite": len(definite),
            "possible": len(possible),
            "definite_attempts": len(definite_ids),
            "possible_attempts": len(possible_ids),
        },
        "overlap_attempts": sorted(pending_ids & possible_ids),
        "backlog_union_definite": len(pending_ids | definite_ids),
        "backlog_union_possible": len(pending_ids | possible_ids),
        "backlog_identities": sorted(backlog),
        "stranded": sorted(backlog - pending_ids - possible_ids),
        "boundary_only": sorted((backlog & possible_ids) - pending_ids - definite_ids),
        "crossings": boundary,
    }


def reconcile_results(sender, tables, durable, delivery):
    attempts = index(tables["attempts"], key, "DUPLICATE_ATTEMPT")
    claims = index(tables["claims"], key, "SECOND_ACCEPTED_CLAIM")
    index(tables["claims"], lambda row: row["claim_request_id"], "REUSED_CLAIM_REQUEST")
    extracted = {a: row for a, row in attempts.items() if row["has_claim"]}
    same_keys(extracted, claims, "MISSING_DURABLE_CLAIM", "ORPHAN_DURABLE_CLAIM")
    for a, row in extracted.items():
        witness = claims[a]
        require(
            row["worker_request_id"] == witness["claim_request_id"]
            and row["worker_id"] == witness["worker_id"]
            and row["claim_token_sha256"] == witness["claim_token_sha256"]
            and re.fullmatch(r"[0-9a-f]{64}", witness["claim_token_sha256"]),
            "DURABLE_CLAIM_BINDING",
            a,
        )
    history = index(
        tables["history"], lambda row: (row["workflow_id"], row["revision"]), "DUPLICATE_REVISION"
    )
    for workflow, row in durable.items():
        revisions = {revision for identity, revision in history if identity == workflow}
        require(
            revisions == set(range(1, row["revision"] + 1))
            and history[(workflow, row["revision"])]["new_state"] == row["state"],
            "FINAL_REVISION",
            workflow,
        )
    expect = {row["workflow_id"]: row["expected"] for row in sender}
    results, consumed = {}, {}
    for row in tables["history"]:
        if row["reason"] not in {"ATTEMPT_RESULT_RECORDED", "RESULT_CONSUMED"}:
            continue
        a = key(row)
        require(a in attempts and a[0] in durable, "ORPHAN_RESULT_HISTORY", a)
        target = results if row["reason"] == "ATTEMPT_RESULT_RECORDED" else consumed
        require(a not in target, "DUPLICATE_RECEIPT", a, integrity=True)
        target[a] = row["revision"]
    receipts = index(tables["receipts"], key, "DUPLICATE_RECEIPT")
    same_keys(results, receipts, "MISSING_RECEIPT", "ORPHAN_RECEIPT")
    stored = {a: row for a, row in attempts.items() if row["result"] is not None}
    same_keys(stored, receipts, "MISSING_RECEIPT", "ORPHAN_RECEIPT")
    index(receipts.values(), lambda row: key(row)[:3], "DUPLICATE_LOGICAL_RECEIPT")
    for a, row in receipts.items():
        require(
            a in claims
            and a in delivery
            and stored[a]["state"] == "SUCCEEDED"
            and row["result"] == stored[a]["result"] == expect[a[0]]
            and row["revision"] == results[a],
            "RECEIPT_BINDING",
            a,
            integrity=True,
        )
        require(
            not any(
                h["reason"] == "ATTEMPT_CREATED"
                and h["workflow_id"] == a[0]
                and h["node_id"] == a[1]
                and h["iteration"] == a[2]
                and h["attempt_number"] > a[3]
                and h["revision"] < row["revision"]
                for h in history.values()
            ),
            "NON_CURRENT_RECEIPT",
            a,
            integrity=True,
        )
    for a, revision in consumed.items():
        require(a in results and results[a] < revision, "ORPHAN_CONSUMPTION", a)
    for wf, row in durable.items():
        if row["state"] == "SUCCEEDED":
            require(any(a[0] == wf for a in consumed), "MISSING_TERMINAL_RECEIPT", wf)
    return attempts, claims, receipts, set(receipts) - set(consumed)


def project_binding(row):
    return {field: row[field] for field in BINDING if field in row}


def check_permit_failures(delivery_id, stages, failures):
    """Failed permit calls of one delivery, in ledger order.

    They are tries 1..n of the delivery's own binding, by its admission worker,
    after its disposition and before any permit or release. Each try starts no
    earlier than the previous failure (or the disposition) and ends after it
    starts. Only a CLAIMED delivery retries, only after a transient refusal,
    only while the delivery bound from admission has room for the 25 ms pause,
    and each retry starts after that pause and before the bound. A permit that
    follows failures is the next try, starts after the pause, and was accepted
    before the bound.
    """
    admit, disposition, permit, released = (
        stages.get(k) for k in ("admitted", "disposition", "permit", "released")
    )
    bound = admit["monotonic_ns"] + DELIVERY_BOUND_NS
    previous = disposition["monotonic_ns"] if disposition else None
    for n, row in enumerate(failures, 1):
        status, start = row["status"], row["try_start_ns"]
        require(
            disposition is not None
            and type(row["permit_try"]) is int
            and row["permit_try"] == n
            and row["worker"] == admit["worker"] == disposition["worker"]
            and project_binding(row) == project_binding(disposition)
            and all(admit[k] == row[k] for k in project_binding(admit))
            and type(status) is int
            and (status == 0 or 100 <= status <= 599)
            and isinstance(row["reason"], str)
            and len(row["reason"]) <= PERMIT_REASON_CHARS
            and type(start) is int
            and type(row["monotonic_ns"]) is int
            and previous <= start <= row["monotonic_ns"]
            and (permit is None or row["monotonic_ns"] <= permit["monotonic_ns"])
            and (released is None or row["monotonic_ns"] <= released["monotonic_ns"]),
            "PERMIT_FAILURE_RECORD",
            (delivery_id, n),
        )
        require(
            n == 1 or start - previous >= PERMIT_RETRY_NS, "PERMIT_RETRY_RULE", (delivery_id, n)
        )
        require(n == 1 or start < bound, "PERMIT_RETRY_RULE", (delivery_id, n))
        previous = row["monotonic_ns"]
        if n < len(failures) or permit is not None:
            require(
                disposition["disposition"] == "CLAIMED"
                and status in PERMIT_RETRY_STATUSES
                and row["monotonic_ns"] + PERMIT_RETRY_NS < bound,
                "PERMIT_RETRY_RULE",
                (delivery_id, n),
            )
    if failures and permit is not None:
        timing = [permit.get(k) for k in PERMIT_TIMING]
        require(
            all(type(v) is int for v in timing)
            and timing[0] == len(failures) + 1
            and timing[1] - previous >= PERMIT_RETRY_NS
            and timing[1] <= timing[2] < bound
            and timing[2] <= permit["monotonic_ns"],
            "PERMIT_RETRY_RULE",
            (delivery_id, "permit"),
        )


def reconcile_delivery(arm, tables, worker_rows, permit_rows, records, committed, close_label):
    ledger = defaultdict(dict)
    failures = defaultdict(list)
    in_flight = {}
    for row in worker_rows:
        if row.get("stage") == "permit_failed":
            # The one repeatable stage; its order and rules are checked per delivery.
            # Its fields are checked before any filtering, so none is skipped.
            require(
                all(k in row for k in PERMIT_FAILED_FIELDS)
                and isinstance(row["delivery_id"], str)
                and row["delivery_id"],
                "PERMIT_FAILURE_RECORD",
                row.get("delivery_id"),
            )
            failures[row["delivery_id"]].append(row)
            continue
        if "delivery_id" not in row or row["stage"] == "busy":
            continue
        delivery = ledger[row["delivery_id"]]
        stage = row["stage"]
        require(stage not in delivery, "REPEATED_DELIVERY_STAGE", (row["delivery_id"], stage))
        delivery[stage] = row
        if "worker" in row:
            slot = row["worker"], row["slot"]
            if stage == "admitted":
                require(slot not in in_flight, "SLOT_OCCUPANCY", slot, integrity=True)
                in_flight[slot] = row["delivery_id"]
            if stage in {"released", "kill_at_ack"}:
                require(
                    in_flight.pop(slot, None) == row["delivery_id"],
                    "RELEASE_WITHOUT_ADMISSION",
                    slot,
                )
    permits = index(permit_rows, lambda p: p["permit_id"], "DUPLICATE_PERMIT")
    index(permit_rows, lambda p: p["binding"]["delivery_id"], "REUSED_DELIVERY_ID")
    outbox = index(tables["outbox"], lambda r: r["event_id"], "DUPLICATE_OUTBOX")
    pubs = index(
        tables["publications"],
        lambda p: (p["event_id"], p["relay_attempt"]),
        "DUPLICATE_PUBLICATION_TRY",
    )
    claims = index(tables["claims"], key, "SECOND_ACCEPTED_CLAIM")
    for permit in permits.values():
        binding, proof = permit["binding"], permit["proof"]
        a = key(binding)
        event = outbox.get(binding["event_id"])
        require(
            event
            and binding["transport"] == arm
            and key(proof["attempt"]) == a
            and task_identity(event) == a
            and event["event_type"] == binding["event_type"]
            and lane_for(event["event_id"]) == binding["lane"]
            and binding["slot"] == binding["lane"] // 2
            and bool(permit["pod_uid"])
            and stamp(proof["read_lower"]) <= stamp(proof["read_upper"]),
            "PERMIT_NOTICE_BINDING",
            permit["permit_id"],
        )
        kind = binding["disposition"]
        if kind == "CLAIMED":
            require(
                a in claims
                and key(proof["claim"], CLAIM) == key(binding, CLAIM) == key(claims[a], CLAIM)
                and same_row(proof["claim"], claims[a])
                and stamp(claims[a]["lower_bound"]) <= stamp(proof["read_upper"]),
                "PERMIT_CLAIM_BINDING",
                a,
            )
        else:
            number, current = a[-1], proof["current_attempt_number"]
            duplicate = (proof["state"] == "CLAIMED" and current == number) or (
                proof["state"] in TERMINAL_ATTEMPT and current in (0, number)
            )
            require(
                "claim_request_id" not in binding
                and "claim_token_sha256" not in binding
                and ((kind == DUPLICATE and duplicate) or (kind == STALE and current > number)),
                "PERMIT_DUPLICATE_PROOF",
                (a, kind),
            )
        if arm == "kafka":
            r = records.get(position(binding))
            require(r and r["event_id"] == event["event_id"], "PERMIT_BROKER_POSITION", a)
        else:
            source = (
                f"j6/pg/{event['event_id']}/{binding['relay_owner']}/{binding['relay_attempt']}"
            )
            require(
                binding["delivery_id"] == str(uuid.uuid5(uuid.NAMESPACE_OID, source)),
                "DIRECT_DELIVERY_ID",
                binding["delivery_id"],
            )
            publication = pubs.get((event["event_id"], binding["relay_attempt"]))
            # A last pending try may have seen the permit before failure or deadline.
            require(
                publication is None or publication["relay_owner"] == binding["relay_owner"],
                "PERMIT_PUBLICATION_TRY",
                (event["event_id"], binding["relay_attempt"]),
            )
    issued, completed, executed = defaultdict(list), set(), set()
    for delivery_id in sorted(failures.keys() - ledger.keys()):
        require(False, "MISSING_DELIVERY_ADMISSION", delivery_id)
    for delivery_id, stages in ledger.items():
        admit = stages.get("admitted")
        require(admit is not None, "MISSING_DELIVERY_ADMISSION", delivery_id)
        require(admit["transport"] == arm, "CROSS_PATH_DELIVERY", delivery_id, integrity=True)
        check_permit_failures(delivery_id, stages, failures.get(delivery_id, []))
        for stage in ("permit", "ack_issue", "ack_complete", "execute_start", "execute_end"):
            if stage not in stages:
                continue
            row = stages[stage]
            permit = permits.get(row["permit_id"])
            disposition = stages.get("disposition")
            require(
                permit
                and disposition
                and permit["binding"] == project_binding(row) == project_binding(disposition)
                and all(admit[k] == row[k] for k in project_binding(admit))
                and admit["monotonic_ns"] <= disposition["monotonic_ns"] <= row["monotonic_ns"],
                "DELIVERY_PERMIT_JOIN",
                (delivery_id, stage),
            )
            prior = {
                "ack_issue": "permit",
                "ack_complete": "ack_issue",
                "execute_start": "ack_complete",
                "execute_end": "execute_start",
            }.get(stage)
            require(
                prior is None
                or (
                    prior in stages
                    and stages[prior]["permit_id"] == row["permit_id"]
                    and stages[prior]["monotonic_ns"] <= row["monotonic_ns"]
                ),
                "DELIVERY_CAUSAL_ORDER",
                (delivery_id, stage),
                integrity=True,
            )
        if "ack_issue" in stages:
            row = stages["ack_issue"]
            transport_id = (
                position(row) if arm == "kafka" else (row["event_id"], row["relay_attempt"])
            )
            issued[transport_id].append(row)
            if "ack_complete" in stages:
                completed.add(transport_id)
        if "execute_start" in stages:
            row = stages["execute_start"]
            a = key(row)
            require(
                row["disposition"] == "CLAIMED" and a not in executed,
                "EXECUTION_WITHOUT_UNIQUE_CLAIM",
                a,
                integrity=True,
            )
            executed.add(a)
    if arm == "pg":
        committed = {
            k
            for k, p in pubs.items()
            if p["broker_acknowledged"] and outbox[k[0]]["event_type"] in TASK
        }
        for event, row in outbox.items():
            if row["event_type"] in TASK and row["publish_state"] == "PUBLISHED":
                require(
                    (event, row["relay_attempts"]) in committed, "MISSING_FINAL_PUBLICATION", event
                )
        for k in committed:
            require(
                outbox[k[0]]["publish_state"] == "PUBLISHED"
                and outbox[k[0]]["relay_attempts"] == k[1],
                "PUBLICATION_OUTBOX_JOIN",
                k,
            )
    for k in sorted(committed):
        require(k in issued, "MISSING_ACK_PERMIT", k)
        if arm == "pg":
            require(
                any(
                    stamp(permits[row["permit_id"]]["proof"]["read_upper"])
                    <= stamp(pubs[k]["published_at"])
                    for row in issued[k]
                ),
                "PREMATURE_FINALISATION",
                k,
                integrity=True,
            )
    for k in sorted(completed - committed):
        # A moving deadline cut can include an ack in only its later vector.
        require(close_label == "deadline", "ACK_WITHOUT_DURABLE_PROGRESS", k)
    return outbox, executed


def check_relay_trace(rows, publications):
    # The source is the original pod log order within each relay owner.
    passes = {}
    live = {}
    completed = set()
    traced = {}
    acked = set()
    for row in rows:
        owner, pass_id, stage = (row[k] for k in ("relay_owner", "pass_id", "stage"))
        if stage == "pass_start":
            require(
                pass_id not in passes and owner not in live,
                "OVERLAPPING_RELAY_PASS",
                (owner, pass_id),
            )
            passes[pass_id] = (owner, row["topic"], [])
            continue
        require(pass_id in passes, "MISSING_RELAY_PASS", pass_id)
        expected_owner, topic, batch = passes[pass_id]
        require(owner == expected_owner and row["topic"] == topic, "RELAY_PASS_BINDING", pass_id)
        if stage in {"claim_end", "pass_end"}:
            # Pass boundaries carry no event: they only have to belong to their pass.
            continue
        event = row["event_id"], row["relay_attempt"]
        order = stamp(row["created_at"]), row["event_id"]
        member = row["batch_index"]
        if stage == "batch_member":
            require(
                member == len(batch) < 10
                and (not batch or topic != "durable-agent.tasks.v1" or batch[-1][0] < order),
                "RELAY_BATCH_ORDER",
                (pass_id, event),
            )
            batch.append((order, event))
            continue
        require(
            0 <= member < len(batch) and batch[member] == (order, event),
            "RELAY_BATCH_JOIN",
            (pass_id, event),
        )
        if stage == "publish_start":
            require(
                owner not in live
                and event not in traced
                and all(prior in completed for _, prior in batch[:member]),
                "RELAY_SERIAL_ORDER",
                (pass_id, event),
                integrity=True,
            )
            live[owner] = event
            traced[event] = stamp(row["at"])
        elif stage == "publish_end":
            require(
                live.pop(owner, None) == event and traced[event] <= stamp(row["at"]),
                "RELAY_PUBLICATION_JOIN",
                (pass_id, event),
            )
            completed.add(event)
        elif stage == "finalize_ack" and not row.get("error"):
            require(event in completed and event not in acked, "RELAY_FINALISATION_JOIN", event)
            acked.add(event)
    for row in publications:
        if row["broker_acknowledged"]:
            event = row["event_id"], row["relay_attempt"]
            require(event in acked, "MISSING_RELAY_FINALISATION", event)


def verify(arm, sender, restart, close, worker_rows, permit_rows):
    require(arm in {"kafka", "pg"}, "ARM", arm)
    tables = close["snapshot"]["tables"]
    earlier_ids = {row["workflow_id"] for row in restart["snapshot"]["tables"]["workflows"]}
    durable = reconcile_work(sender, tables, earlier_ids)
    require(
        earlier_ids <= durable.keys(),
        "UNEXPECTED_RESTART_WORKFLOW",
        sorted(earlier_ids - durable.keys()),
    )
    restart_views = read_cut(arm, restart)
    records, definite, possible, _, committed = read_cut(arm, close)
    next_at_close = {row["lane"]: row["next"] for row in close["before"]["lanes"]}
    for lane in restart["after"]["lanes"]:
        require(
            lane["next"] <= next_at_close[lane["lane"]], "REGRESSED_DURABLE_OFFSET", lane["lane"]
        )
    for pos, row in restart_views[0].items():
        require(records.get(pos) == row, "BROKER_HISTORY_CHANGED", pos)
    outbox, executed = reconcile_delivery(
        arm, tables, worker_rows, permit_rows, records, committed, close["label"]
    )
    for record in records.values():
        require(record["event_id"] in outbox, "BROKER_ORPHAN", position(record))
        match_record(record, outbox[record["event_id"]])
    for event, row in outbox.items():
        require(row["workflow_id"] in durable, "OUTBOX_ORPHAN", event)
    if arm == "kafka":
        witnessed = {record["event_id"] for record in records.values()}
        for event, row in outbox.items():
            require(
                row["event_type"] not in TASK
                or row["publish_state"] != "PUBLISHED"
                or event in witnessed,
                "PUBLISHED_TASK_MISSING_FROM_BROKER",
                event,
            )
    attempts, claims, receipts, unconsumed = reconcile_results(sender, tables, durable, executed)
    report = restart_report(arm, restart, outbox, restart_views)
    # P finalisation must already have had causal proof at the restart snapshot.
    if arm == "pg":
        snapshot = restart["snapshot"]["tables"]
        final_publications = index(
            tables["publications"],
            lambda row: (row["event_id"], row["relay_attempt"]),
            "DUPLICATE_PUBLICATION_TRY",
        )
        restart_publications = index(
            snapshot["publications"],
            lambda row: (row["event_id"], row["relay_attempt"]),
            "DUPLICATE_RESTART_PUBLICATION_TRY",
        )
        for row in snapshot["outbox"]:
            if row["event_type"] in TASK and row["publish_state"] == "PUBLISHED":
                k = row["event_id"], row["relay_attempts"]
                publication = restart_publications.get(k)
                require(
                    publication
                    and publication["broker_acknowledged"]
                    and k in final_publications
                    and same_row(publication, final_publications[k]),
                    "RESTART_FINALISATION_JOIN",
                    k,
                )
    residual = {
        "workflows": sorted(w for w, row in durable.items() if row["state"] != "SUCCEEDED"),
        "active_attempts": sorted(a for a, row in attempts.items() if row["is_current"]),
        "outbox": sorted(e for e, row in outbox.items() if row["publish_state"] != "PUBLISHED"),
        "unread": [records[p] for p in sorted(possible)],
        "unconsumed": sorted(unconsumed),
    }
    if close["label"] == "terminal":
        require(
            not any(residual.values())
            and len(receipts) == len(durable)
            and all(
                a["next"] == b["next"] == a["end"] == b["end"]
                for a, b in zip(close["before"]["lanes"], close["after"]["lanes"], strict=True)
            ),
            "UNRECONCILED_TERMINAL_CUT",
            residual,
        )
    else:
        require(close["label"] == "deadline", "MISSING_CHECKED_CLOSE", close["label"])
    return {
        "status": "PASS" if close["label"] == "terminal" else "CENSORED_DRAIN",
        "accepted": sorted(durable),
        "receipts": sorted(receipts),
        "claim_count": len(claims),
        "restart": report,
        "residual": residual,
        "definite_unread_at_close": len(definite),
        "redispatch_rows": sum(
            row["event_type"] == "attempt.redispatch" for row in outbox.values()
        ),
        "dispositions": dict(
            Counter(row["disposition"] for row in worker_rows if row["stage"] == "disposition")
        ),
    }


def witness_input(rows, restart_label, close_label):
    cuts = defaultdict(list)
    permits = []
    for row in rows:
        if row["kind"] == "cut":
            data = row["data"]
            cut = data.get("value", data)
            cuts[cut["label"]].append(cut)
        elif row["kind"] == "permit":
            permits.append(row["data"])
    require(
        len(cuts["initial"]) == len(cuts[restart_label]) == len(cuts[close_label]) == 1,
        "CUT_INVENTORY",
        (restart_label, close_label),
    )
    return cuts["initial"][0], cuts[restart_label][0], cuts[close_label][0], permits


def witness_refusals(rows):
    """Count the witness's journaled permit refusals by stage and status.

    Each record is typed and bounded. Refusals are diagnostics: they never stand
    in for a permit, and a delivery without a permit was never acknowledged.
    """
    counts, seen = Counter(), set()
    for row in rows:
        if row["kind"] != "refusal":
            continue
        data = row["data"]
        sequence = data["sequence"]
        require(
            type(sequence) is int
            and 1 <= sequence <= REFUSAL_CAP
            and sequence not in seen
            and data["stage"] in REFUSAL_STATUS
            and data["status"] == REFUSAL_STATUS[data["stage"]]
            and isinstance(data["reason"], str)
            and len(data["reason"].encode()) <= PERMIT_REASON_CHARS
            and ("dropped" not in data or (type(data["dropped"]) is int and data["dropped"] >= 0))
            # The request-supplied worker ID is reported only once it is proved.
            and ("worker_id" not in data or data["stage"] in {"kafka", "state", "journal"}),
            "WITNESS_REFUSAL_RECORD",
            sequence,
        )
        seen.add(sequence)
        counts[f"{data['stage']}/{data['status']}"] += 1
    return {"count": len(seen), "by_stage": dict(sorted(counts.items()))}


def claim_brackets(rows, close):
    durable = index(close["snapshot"]["tables"]["claims"], key, "SECOND_ACCEPTED_CLAIM")
    seen = {}
    for row in rows:
        kind, data = row["kind"], row["data"]
        if kind in {"cut", "snapshot"}:
            snapshot = data.get("value", data)
            if kind == "cut":
                snapshot = snapshot["snapshot"]
            claims, upper = snapshot["tables"]["claims"], bracket(snapshot)[1]
        elif kind == "claims":
            claims, upper = data["value"], bracket(data)[1]
        elif kind == "permit" and data["proof"].get("claim"):
            claims, upper = [data["proof"]["claim"]], stamp(data["proof"]["read_upper"])
        else:
            continue
        for claim in claims:
            identity = key(claim)
            require(
                identity in durable and same_row(durable[identity], claim),
                "CLAIM_WITNESS_HISTORY",
                identity,
            )
            require(stamp(claim["lower_bound"]) <= upper, "CLAIM_COMMIT_BRACKET", identity)
            seen[identity] = min(seen.get(identity, upper), upper)
    same_keys(durable, seen, "MISSING_CLAIM_OBSERVATION", "EXTRA_CLAIM_OBSERVATION")
    return [
        {**durable[identity], "first_positive_upper_ns": seen[identity]}
        for identity in sorted(durable)
    ]


def checker_controls(verify_arm, restart, close):
    # Each control uses a new copy and is preceded by a healthy replay.
    import copy

    def probe(name, expected, change):
        verify_arm(restart, close)
        left, right = copy.deepcopy((restart, close))
        identity = change(left, right)
        try:
            verify_arm(left, right)
        except EvidenceError as err:
            require(
                (err.reason, err.identity) == (expected, identity),
                "WRONG_CONTROL_REJECTION",
                (name, err.reason, err.identity),
            )
        else:
            raise EvidenceError("CONTROL_SURVIVED", (name, identity))
        return {"control": name, "reason": expected, "identity": identity}

    def omit_id(_, right):
        return right["snapshot"]["tables"]["workflows"].pop(0)["workflow_id"]

    def receipt(_, right, duplicate=False):
        receipts = right["snapshot"]["tables"]["receipts"]
        identity = key(receipts[0])
        if duplicate:
            receipts.append(dict(receipts[0]))
        else:
            receipts.pop(0)
        return identity

    def hide_unpublished(left, _):
        rows = left["snapshot"]["tables"]["outbox"]
        n = next(i for i, row in enumerate(rows) if row["publish_state"] in {"PENDING", "CLAIMED"})
        return rows.pop(n)["event_id"]

    def hide_notice(left, _):
        _, _, unread, _, _ = read_cut("kafka", left)
        pos = min(unread)
        left["records"] = [r for r in left["records"] if position(r) != pos]
        return pos

    return [
        probe("omit_accepted_id", "MISSING_ACCEPTED_ID", omit_id),
        probe("omit_receipt", "MISSING_RECEIPT", receipt),
        probe("duplicate_receipt", "DUPLICATE_RECEIPT", lambda a, b: receipt(a, b, True)),
        (
            probe("hide_unread", "MISSING_BROKER_RECORD", hide_notice)
            if restart["records"]
            else probe("hide_unpublished", "MISSING_RESTART_OUTBOX", hide_unpublished)
        ),
    ]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--arm", required=True, choices=("kafka", "pg"))
    for name in ("schedule", "sender", "witness", "output"):
        parser.add_argument(f"--{name}", type=Path, required=True)
    parser.add_argument("--worker", type=Path, action="append", required=True)
    parser.add_argument("--relay", type=Path, action="append", required=True)
    parser.add_argument("--live-restart-cut", action="store_true")
    parser.add_argument("--deadline", action="store_true")
    parser.add_argument("--controls", action="store_true")
    parser.add_argument("--require-backlog-floor", action="store_true")
    args = parser.parse_args()
    try:
        sender = sender_rows(args.sender.read_bytes(), args.schedule.read_bytes())
        witness = jsonl(args.witness.read_bytes())
        initial, restart, close, permits = witness_input(
            witness,
            "restart-live" if args.live_restart_cut else "restart",
            "deadline" if args.deadline else "terminal",
        )
        require(not read_cut(args.arm, initial)[0], "NONEMPTY_BOOTSTRAP_TOPIC", args.arm)
        worker = [row for path in args.worker for row in jsonl(path.read_bytes())]
        relay = [
            row["trace"]
            for path in args.relay
            for row in jsonl(path.read_bytes())
            if row.get("msg") == "j6 relay"
        ]

        def verify_arm(a, b):
            return verify(args.arm, sender, a, b, worker, permits)

        result = verify_arm(restart, close)
        result["claim_brackets"] = claim_brackets(witness, close)
        result["witness_refusals"] = witness_refusals(witness)
        check_relay_trace(relay, close["snapshot"]["tables"]["publications"])
        if args.require_backlog_floor:
            backlog = len(result["restart"]["backlog_identities"])
            require(backlog >= 200, "BACKLOG_BELOW_FLOOR", backlog)
        if args.controls:
            result["controls"] = checker_controls(verify_arm, restart, close)
    except EvidenceError as err:
        result = {**BLANK, "status": err.status, "reason": err.reason, "identity": err.identity}
    except (ValueError, TypeError, KeyError, OSError, StopIteration, IndexError) as err:
        result = {**BLANK, "reason": "UNREADABLE_EVIDENCE", "detail": str(err)}
    args.output.write_text(json.dumps(result, sort_keys=True, indent=2) + "\n", encoding="utf-8")
    return 0 if result["status"] in {"PASS", "CENSORED_DRAIN"} else 1


if __name__ == "__main__":
    sys.exit(main())
