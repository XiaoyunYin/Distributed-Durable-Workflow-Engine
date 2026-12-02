"""Offline corruption, budget, credential scan and explicit handoff checks."""

from __future__ import annotations

import json
import subprocess
import sys
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
from datetime import datetime
from pathlib import Path
from typing import Any
from unittest.mock import Mock

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import dur053_k3  # noqa: E402
import dur053_k6_b_smoke as phase_b  # noqa: E402
import dur053_k6_c_deploy as phase_c_deploy  # noqa: E402
import dur053_k6_c_smoke as phase_c  # noqa: E402
from dur053_k6_b_evidence import SmokeFailure  # noqa: E402
from dur053_k6_c_deploy import EXPORTER, NS, SINK_ROLE, Deployment  # noqa: E402
from dur053_k6_c_render import CLIENT, ENGINE, RELAY, SINK, budget_for, render  # noqa: E402
from dur053_k6_join import digest, identity, receipt_bytes, verify  # noqa: E402
from test_k6_phase_b import StubK3Driver  # noqa: E402

ENGINE_PEER = "spiffe://episode/engine"
RELAY_PEER = "spiffe://episode/relay"
SINK_PEER = "spiffe://episode/sink"

ENDPOINTS = {
    "sink_db": "192.0.2.1",
    "engine_db": "192.0.2.2",
    "api_service": "192.0.2.3",
    "api_endpoint": "192.0.2.4",
    "witness": "192.0.2.5",
    "witness_port": "6543",
}


def fixture() -> tuple[list[dict], dict, dict]:
    session = "a" * 32
    peers = {"relay_peer": RELAY_PEER, "sink_peer": SINK_PEER}
    base = {"session": session, "time": "2026-11-18T00:00:00Z", **peers}
    labels = {
        "workflow_id": "workflow",
        "logical_key": "key",
        "intent_id": "intent",
        "resource_id": "resource",
    }
    receipt = {
        **labels,
        "expected_revision": 0,
        "applied_revision": 1,
        "application_id": "app",
        "canonical_hash": identity("args"),
        "scope_hash": identity("scope"),
    }
    request_hash = identity("body")
    reply = receipt_bytes(receipt)
    reply_hash = digest(reply)
    entries, calls, observations = [], [], []
    for ordinal, outcome in enumerate(("APPLIED", "DUPLICATE"), 1):
        binding = identity(f"connection-{ordinal}")
        worker = identity(f"worker-{ordinal}")
        calls.append(
            {
                **labels,
                "call_id": ordinal,
                "operation": "apply",
                "request_id": "request",
                "body_hash": request_hash,
                "connection_hash": binding,
                "outcome": outcome,
                "application_id": "app",
                "response_hash": reply_hash,
            }
        )
        per_delivery = {
            "connection_hash": binding,
            "worker_binding": worker,
            "ordinal": ordinal,
            "method": "POST",
            "operation": "apply",
            "request_id_hash": identity("request"),
            "invocation_hash": identity("invocation"),
            "key_hash": identity("key"),
            "intent_hash": identity("intent"),
            "resource_hash": identity("resource"),
        }
        request = {
            "length": 4,
            "body_hash": request_hash,
            "wire_length": 444,
            "wire_hash": identity("request wire"),
        }
        response = {
            "length": len(reply),
            "body_hash": reply_hash,
            "status": 200,
            "wire_length": len(reply) + 100,
            "wire_hash": identity("response wire"),
        }
        for event, data in (
            ("inbound", request),
            ("sink_send", request),
            ("sink_response", response),
            ("worker_delivery", response),
            ("close", {"length": 0}),
        ):
            entries.append(
                {**base, **per_delivery, **data, "event": event, "sequence": len(entries) + 1}
            )
        observations.append(
            {
                "connection_hash": worker,
                "request_hash": request_hash,
                "response_hash": reply_hash,
                "response_length": len(reply),
                "status": 200,
            }
        )
    entries.append({**base, "event": "seal", "sequence": 11, "high_water": 10, "length": 0})
    snapshot = {
        "resources": [
            {
                "resource_id": "resource",
                "initial_revision": 0,
                "revision": 1,
                "initial_state_hash": identity("initial"),
                "final_state_hash": identity("final"),
            }
        ],
        "journal": [
            {
                "resource_id": "resource",
                "old_revision": 0,
                "revision": 1,
                "old_state_hash": identity("initial"),
                "state_hash": identity("final"),
                "intent_id": "intent",
                "logical_key": "key",
            }
        ],
        "receipts": [receipt],
        "calls": calls,
        "allocations": [],
        "request_bindings": [
            {"request_id": "request", "body_hash": identity("apply\0" + request_hash)}
        ],
    }
    return (
        entries,
        snapshot,
        {
            **peers,
            "engine_peer": ENGINE_PEER,
            "expected_applications": 1,
            "allocations": [],
            "denied_requests": [],
            "worker_observations": observations,
        },
    )


def test_clean_join() -> None:
    journal, snapshot, options = fixture()
    result = verify(journal, snapshot, **options)
    assert result["applications"] == 1
    assert [row["call_id"] for row in result["joined"]] == [1, 2]
    assert result["session_high_water"] == {"a" * 32: 10}


@pytest.mark.parametrize(
    ("damage", "expected"),
    [
        ("sequence", "JOURNAL_GAP"),
        ("ordinal", "JOURNAL_ORDINAL_GAP"),
        ("high_water", "JOURNAL_WATERMARK"),
        ("unsealed", "JOURNAL_UNSEALED"),
        ("extra", "SINK_CONNECTION_REUSED"),
        ("reply", "SINK_REPLY_HASH_MISMATCH"),
        ("worker", "WORKER_OBSERVATION_MISMATCH"),
        ("hidden_write", "SINK_FINAL_STATE_MISMATCH"),
        ("mutation_key", "SINK_RECEIPT_MUTATION_MISMATCH"),
        ("binding", "SINK_REQUEST_BINDING"),
    ],
)
def test_join_corruption(damage: str, expected: str) -> None:
    journal, snapshot, options = fixture()
    match damage:
        case "sequence":
            journal.pop(1)
        case "ordinal":
            journal[5]["ordinal"] = 3
        case "high_water":
            journal[-1]["high_water"] = 9
        case "unsealed":
            journal.pop()
        case "extra":
            snapshot["calls"].append({**snapshot["calls"][0], "call_id": 5})
        case "reply":
            snapshot["calls"][0]["response_hash"] = identity("forged reply")
        case "worker":
            options["worker_observations"][0]["response_hash"] = identity("worker forgery")
        case "hidden_write":
            snapshot["resources"][0]["revision"] = 2
        case "mutation_key":
            snapshot["journal"][0]["logical_key"] = "unrelated"
        case "binding":
            snapshot["request_bindings"][0]["body_hash"] = identity("unrelated")
    with pytest.raises(ValueError, match=expected):
        verify(journal, snapshot, **options)


def test_join_rejects_bypass_call_without_ingress() -> None:
    journal, snapshot, options = fixture()
    snapshot["calls"].append(
        {**snapshot["calls"][1], "call_id": 3, "connection_hash": identity("bypass")}
    )
    try:
        verify(journal, snapshot, **options)
    except ValueError as error:
        assert str(error) == "SINK_UNWITNESSED_CALL"
    else:
        pytest.fail("accepted a sink call with no ingress record")


def test_join_counts_database_mutations_not_relay_sends() -> None:
    journal, snapshot, options = fixture()
    options["expected_applications"] = 2
    try:
        verify(journal, snapshot, **options)
    except ValueError as error:
        assert str(error) == "SINK_APPLICATION_COUNT"
    else:
        pytest.fail("counted two relay sends as two database applications")


def test_join_requires_independent_engine_observation_for_allocation() -> None:
    journal, snapshot, options = fixture()
    call = {
        **snapshot["calls"][0],
        "operation": "allocate",
        "outcome": "ALLOCATED",
        "call_id": 3,
        "request_id": "allocate",
        "connection_hash": identity("engine"),
        "application_id": None,
        "response_hash": None,
        "attempt": 1,
    }
    snapshot["calls"].append(call)
    snapshot["allocations"].append({**call, "fence": 1})
    snapshot["request_bindings"].append(
        {"request_id": "allocate", "body_hash": identity("allocate\0" + call["body_hash"])}
    )
    with pytest.raises(ValueError, match="SINK_ALLOCATION_UNJOINED"):
        verify(journal, snapshot, **options)
    observation = {
        **call,
        "fence": 1,
        "engine_peer": ENGINE_PEER,
        "response_hash": digest(b'{"fence":1}'),
        "response_length": 11,
    }
    options["allocations"].append(observation)
    assert verify(journal, snapshot, **options)["applications"] == 1
    observation["engine_peer"] = RELAY_PEER
    with pytest.raises(ValueError, match="SINK_ALLOCATOR_UNWITNESSED"):
        verify(journal, snapshot, **options)


def test_join_requires_observed_prevalidation_and_local_denials() -> None:
    journal, snapshot, options = fixture()
    seal = journal.pop()
    for ordinal, local in enumerate((False, True), 3):
        status, body = (404, b"") if local else (403, b"K6_AUTH_DENIED\n")
        fields = {
            **journal[0],
            "ordinal": ordinal,
            "operation": "rejected" if local else "apply",
            "worker_binding": identity(f"worker-{ordinal}"),
        }
        if local:
            fields.pop("connection_hash")
        else:
            fields["connection_hash"] = identity(f"connection-{ordinal}")
            options["denied_requests"].append((fields["request_id_hash"], fields["body_hash"]))
        request = dict(fields)
        reply = {
            **fields,
            "status": status,
            "length": len(body),
            "body_hash": digest(body),
            "wire_hash": identity(f"reply-{ordinal}"),
        }
        closed = {
            key: val
            for key, val in fields.items()
            if key not in {"wire_hash", "wire_length", "body_hash"}
        }
        closed["length"] = 0
        itinerary = (
            [("inbound", request), ("local_response", reply)]
            if local
            else [("inbound", request), ("sink_send", request), ("sink_response", reply)]
        )
        for event, row in (*itinerary, ("worker_delivery", reply), ("close", closed)):
            journal.append({**row, "event": event, "sequence": len(journal) + 1})
        options["worker_observations"].append(
            {
                "connection_hash": fields["worker_binding"],
                "request_hash": request["body_hash"],
                "response_hash": reply["body_hash"],
                "response_length": len(body),
                "status": status,
            }
        )
    journal.append({**seal, "sequence": len(journal) + 1, "high_water": len(journal)})
    assert len(verify(journal, snapshot, **options)["joined"]) == 2
    options["denied_requests"].clear()
    with pytest.raises(ValueError, match="SINK_DELIVERY_UNJOINED"):
        verify(journal, snapshot, **options)


def topology() -> list[dict]:
    return render("phase-c", "localhost:5001/k6@sha256:" + "a" * 64, ENDPOINTS)


def test_phase_c_topology_and_surge() -> None:
    objects = topology()
    budget = budget_for(objects)
    assert budget == {
        "engine": {"committed": 82, "max_connections": 100, "headroom": 18},
        "sink": {"committed": 19, "max_connections": 30, "headroom": 11},
    }
    by_name = {(o["kind"], o["metadata"]["name"]): o["spec"] for o in objects}
    for name in (SINK, RELAY):
        assert by_name["Service", name]["type"] == "ClusterIP"
    assert by_name["NetworkPolicy", "worker-effect"]["egress"][0]["to"] == [
        {"podSelector": {"matchLabels": {"app": RELAY}}}
    ]
    assert by_name["NetworkPolicy", "sink-accept"]["ingress"][0]["from"] == [
        {"podSelector": {"matchLabels": {"app": RELAY}}},
        {"podSelector": {"matchLabels": {"app": ENGINE}}},
    ]
    assert by_name["NetworkPolicy", "relay-forward-and-witness"]["egress"][1]["to"] == [
        {"ipBlock": {"cidr": ENDPOINTS["witness"] + "/32"}}
    ]
    assert ENDPOINTS["engine_db"] not in json.dumps(
        by_name["NetworkPolicy", "relay-forward-and-witness"]
    )
    identity_volume = by_name["Pod", CLIENT]["volumes"][0]["projected"]["sources"][0]
    assert identity_volume["serviceAccountToken"]["audience"] == "dur053-k6-sink"
    by_name["Deployment", SINK]["strategy"]["rollingUpdate"]["maxSurge"] = 2
    with pytest.raises(ValueError, match="K6_C_SURGE_BUDGET"):
        budget_for(objects)


def test_phase_c_render_rejects_unaccounted_sink_db_client() -> None:
    objects = topology()
    objects.append({"kind": "Job", "metadata": {"name": "unaccounted-client"}})
    try:
        budget_for(objects)
    except ValueError as error:
        assert str(error) == "UNACCOUNTED_SINK_DB_CLIENT"
    else:
        pytest.fail("renderer accepted an unaccounted sink DB client")


def test_phase_c_trace_rejects_unaccounted_or_excess_connections() -> None:
    sample: dict[str, Any] = {
        "limit": 30,
        "reserved": 3,
        "clients": [[SINK_ROLE, "dur053-k6-sink", 8]],
    }
    assert phase_c.trace_count("sink", sample) == 8
    sample["clients"][0][2] = 9
    with pytest.raises(SmokeFailure, match="DB_CLIENT_BUDGET_SINK"):
        phase_c.trace_count("sink", sample)
    sample["clients"][0][1] = "unregistered"
    with pytest.raises(SmokeFailure, match="DB_UNACCOUNTED_CLIENT_SINK"):
        phase_c.trace_count("sink", sample)


def trace_backend(
    pid: int,
    user: str | None = None,
    app: str | None = "",
    *,
    start: str | None = "2026-11-22T00:00:00Z",
) -> dict[str, Any]:
    return {
        "pid": pid,
        "backend_start": start,
        "state": "starting" if user is None else "idle",
        "usename": user,
        "application_name": app,
        "wait_event_type": "Client",
        "wait_event": "ClientRead",
        "client_addr": "10.7.0.1",
        "client_port": 45678,
    }


def trace_snapshot(
    elapsed_us: int, *backends: dict[str, Any], server: str = "sink"
) -> dict[str, Any]:
    counts = Counter((row["usename"], row["application_name"]) for row in backends)
    return {
        "captured_at_us": 100_000_000 + elapsed_us,
        "limit": 30 if server == "sink" else 100,
        "reserved": 3,
        "clients": [[user, app, count] for (user, app), count in counts.items()],
        "backends": backends,
    }


class TraceClock:
    def __init__(self) -> None:
        self.now = 10.0

    def monotonic(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.now += seconds


def synthetic_trace(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *snapshots: dict[str, Any],
    clock: TraceClock | None = None,
) -> tuple[phase_c.Trace, Mock]:
    monkeypatch.setattr(phase_c, "time", clock or TraceClock())
    smoke = Mock(spec=Deployment)
    smoke.evidence = phase_c.PhaseCEvidence(tmp_path)
    smoke.namespace = NS
    smoke.trace_host = ""
    query = Mock(side_effect=[json.dumps(sample) for sample in snapshots])

    def read(timeout: float, sql: str) -> bytes:
        if sql == phase_c.TRACE_LOG_CHECKPOINT:
            return b"DO\n"
        assert sql == phase_c.TRACE
        return query(timeout)

    smoke.trace_session.return_value = nullcontext(read)
    smoke.k.return_value = registered_sink()
    smoke.endpoint_addresses = ENDPOINTS
    smoke.command.return_value = b""
    smoke.startup_logs.return_value = ""
    trace = phase_c.Trace(smoke)
    trace.rows.append({"time": "2026-11-22T00:00:00Z"})
    return trace, query


def sample_synthetic(trace: phase_c.Trace, server: str = "sink") -> None:
    with ThreadPoolExecutor(max_workers=2) as executor:
        trace.sample_server(server, "admin" if server == "sink" else "monitor", 0, executor)


@pytest.mark.parametrize(
    ("server", "user", "app"),
    [
        ("sink", SINK_ROLE, "dur053-k6-sink"),
        ("engine", "durable", "dur053-k6-c-monitor"),
    ],
)
def test_phase_c_starting_trace_resolves_within_bound(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, server: str, user: str, app: str
) -> None:
    trace, query = synthetic_trace(
        tmp_path,
        monkeypatch,
        trace_snapshot(0, trace_backend(42), server=server),
        trace_snapshot(100_000, trace_backend(42, user, app), server=server),
    )
    try:
        sample_synthetic(trace, server)
    except SmokeFailure:
        pytest.fail("registered startup failed to resolve")
    assert query.call_count == 2
    assert trace.rejections == []
    assert trace.rows[0][server]["total"] == 1
    startup = trace.startups[0]
    assert (startup["outcome"], startup["server"]) == ("resolved", server)
    initial, resolved = (sample["backends"][0] for sample in startup["observations"])
    assert initial["usename"] is None and initial["application_name"] == ""
    assert (initial["pid"], initial["backend_start"]) == (
        resolved["pid"],
        resolved["backend_start"],
    )
    assert (resolved["usename"], resolved["application_name"], resolved["pod_name"]) == (
        user,
        app,
        "sink-pod",
    )


def test_phase_c_starting_trace_fails_if_unresolved_at_bound(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    trace, _ = synthetic_trace(
        tmp_path,
        monkeypatch,
        *(trace_snapshot(us, trace_backend(42)) for us in range(0, 2_000_001, 200_000)),
    )
    try:
        sample_synthetic(trace)
    except SmokeFailure as error:
        assert str(error) == "DB_STARTUP_UNRESOLVED_SINK"
    else:
        pytest.fail("accepted startup unresolved at the bound")
    assert trace.rejections[0]["backends"][0]["usename"] is None


@pytest.mark.parametrize(
    "replacement",
    [
        (),
        (trace_backend(42, SINK_ROLE, "dur053-k6-sink", start="2026-11-22T00:00:01Z"),),
        (trace_backend(43, SINK_ROLE, "dur053-k6-sink"),),
    ],
)
def test_phase_c_starting_trace_fails_if_backend_vanishes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, replacement: tuple[dict[str, Any], ...]
) -> None:
    trace, _ = synthetic_trace(
        tmp_path,
        monkeypatch,
        trace_snapshot(0, {**trace_backend(42), "client_addr": "10.7.0.2"}),
        trace_snapshot(
            100_000, {**trace_backend(42), "client_addr": "10.7.0.2", "wait_event": None}
        ),
        trace_snapshot(200_000, *replacement),
    )
    try:
        sample_synthetic(trace)
    except SmokeFailure as error:
        assert str(error) == "DB_STARTUP_VANISHED_SINK", "lost original startup identity"
    else:
        pytest.fail("accepted disappearance of a starting backend")
    first, last, second = trace.startups[0]["observations"]
    assert first["backends"][0]["pid"] == 42
    assert second["backends"] == []
    trace.finish()
    artifact = json.loads((tmp_path / phase_c.TRACE_FILE).read_bytes())
    [vanished] = artifact["rejections"][0]["vanished_backends"]
    assert (vanished["pid"], vanished["client_addr"], vanished["client_port"]) == (
        42,
        "10.7.0.2",
        45678,
    )
    assert (vanished["usename"], vanished["application_name"], vanished["state"]) == (
        None,
        "",
        "starting",
    )
    assert vanished["backend_start"] == last["backends"][0]["backend_start"]
    assert vanished["wait_event"] is None
    assert vanished["last_seen_at_us"] == last["captured_at_us"]


def registered_sink(*, created: str | None = None, terminated: str | None = None) -> str:
    metadata = {"name": "sink-pod", "uid": "sink-uid", "labels": {"app": SINK}}
    status: dict[str, Any] = {"podIPs": [{"ip": "10.7.0.1"}]}
    if created:
        metadata["creationTimestamp"] = created
    if terminated:
        status["containerStatuses"] = [
            {"name": SINK, "state": {"terminated": {"finishedAt": terminated}}}
        ]
    return json.dumps(
        {
            "items": [
                {
                    "metadata": metadata,
                    "spec": {"nodeName": "kind-node"},
                    "status": status,
                }
            ]
        }
    )


@pytest.mark.parametrize(
    "variant",
    [
        "direct",
        "translated",
        "vanished",
        "unresolved",
        "unknown_application",
        "wrong_source",
        "wrong_step",
        "wrong_server",
        "wrong_state",
        "wrong_pair",
        "wrong_socket",
        "over_budget",
        "authorization_mismatch",
    ],
)
def test_phase_c_rollout_named_startup_requires_source_and_resolution(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, variant: str
) -> None:
    server = "sink" if variant == "wrong_server" else "engine"
    role, app = phase_c.GRANT_READER
    address = "172.18.0.2" if variant in {"translated", "wrong_source"} else "10.7.0.1"
    backend = {
        **trace_backend(630, app=app, start="1970-01-01T00:01:39.996000Z"),
        "client_addr": address,
        "client_port": 34396,
    }
    if variant == "unknown_application":
        backend["application_name"] = "other"
    if variant == "wrong_state":
        backend["state"] = "idle"
    resolved = {**backend, "usename": role, "state": "idle"}
    if variant == "wrong_pair":
        resolved.update(usename="durable", application_name="dur053-k6-c-monitor")
    if variant == "wrong_socket":
        resolved["client_port"] += 1

    existing = (
        [trace_backend(pid, role, app) for pid in range(4)] if variant == "over_budget" else []
    )
    if variant == "unresolved":
        followups = [
            trace_snapshot(us, backend, server=server) for us in range(100_000, 2_000_001, 100_000)
        ]
    elif variant in {"vanished", "authorization_mismatch"}:
        followups = [trace_snapshot(100_000, server=server)]
    else:
        followups = [trace_snapshot(100_000, resolved, server=server)]
    trace, query = synthetic_trace(
        tmp_path, monkeypatch, trace_snapshot(0, backend, *existing, server=server), *followups
    )
    smoke: Any = trace.smoke
    if variant in {"translated", "wrong_source"}:
        source = "10.7.0.1" if variant == "translated" else "10.7.0.9"
        smoke.command.return_value = (
            f"tcp 6 9 ESTABLISHED src={source} dst={ENDPOINTS['engine_db']} sport=34396 dport=5432 "
            f"src={ENDPOINTS['engine_db']} dst={address} sport=5432 dport=34396 [ASSURED]\n"
        ).encode()
    if variant == "authorization_mismatch":
        smoke.startup_logs.return_value = (
            f"dur053-k6 {99:x}.{630:x} {address}(34396) 00000 100.010|"
            "LOG:  connection authorized: user=durable database=engine "
            "application_name=dur053-k6-c-monitor"
        )
    monkeypatch.setattr(
        phase_c.time, "time_ns", Mock(side_effect=[99_900_000_000, 104_000_000_000]), raising=False
    )
    rollout = nullcontext() if variant == "wrong_step" else trace.sink_rollout()
    with rollout:
        if variant in {"direct", "translated", "vanished"}:
            sample_synthetic(trace, server)
        else:
            expected = {
                "unresolved": "DB_STARTUP_UNRESOLVED_ENGINE",
                "over_budget": "DB_CLIENT_BUDGET_ENGINE",
            }.get(variant, "DB_UNACCOUNTED_CLIENT_" + server.upper())
            with pytest.raises(SmokeFailure, match=f"^{expected}$"):
                sample_synthetic(trace, server)
            if variant in {"unknown_application", "wrong_step", "wrong_server", "wrong_state"}:
                assert query.call_count == 1
            return

    assert query.call_count == 2
    assert trace.rows[0][server]["total"] == 1
    trace.finish()
    artifact = json.loads((tmp_path / phase_c.TRACE_FILE).read_bytes())
    assert artifact["sink_rollout_window_us"] == [99_900_000, 104_000_000]
    assert artifact["rejections"] == []
    [record] = artifact["startups"]
    [witness] = record["rollout_readers"]
    assert (witness["pid"], witness["pod_ip"], witness["pod"]["uid"]) == (
        630,
        "10.7.0.1",
        "sink-uid",
    )
    if variant == "vanished":
        [vanished] = record["attributed_vanishes"]
        assert all(vanished[key] == value for key, value in witness.items())
    else:
        [final] = record["observations"][-1]["backends"]
        assert (final["usename"], final["application_name"]) == (role, app)


@pytest.mark.parametrize(
    "variant",
    ["created", "translated", "terminated", "named", "outside", "old", "runner", "pool_full"],
)
def test_phase_c_attributed_startup_can_vanish(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, variant: str
) -> None:
    address = "172.19.0.2" if variant in {"translated", "runner"} else "10.7.0.1"
    app = "dur053-k6-sink"
    existing = (
        [trace_backend(pid, SINK_ROLE, app) for pid in range(8)] if variant == "pool_full" else []
    )
    starting = trace_backend(
        42, app=app if variant == "named" else "", start="1970-01-01T00:01:39.980000Z"
    )
    trace, _ = synthetic_trace(
        tmp_path,
        monkeypatch,
        trace_snapshot(0, {**starting, "client_addr": address}, *existing),
        trace_snapshot(100_000, *existing),
    )
    trace.rollout_window = (99_900_000, 100_050_000 if variant == "outside" else 101_000_000)
    smoke: Any = trace.smoke
    smoke.trace_host = address if variant == "runner" else "172.19.0.1"
    smoke.k.return_value = registered_sink(
        created="1970-01-01T00:01:38Z"
        if variant in {"terminated", "old"}
        else "1970-01-01T00:01:39.950000Z",
        terminated="1970-01-01T00:01:40.050000Z" if variant == "terminated" else None,
    )
    smoke.endpoint_addresses = {"sink_db": "172.19.0.3"}
    smoke.command.return_value = (
        b"tcp 6 9 CLOSE src=10.7.0.1 dst=172.19.0.3 sport=54321 dport=5432 "
        b"src=172.19.0.3 dst=172.19.0.2 sport=5432 dport=45678 [ASSURED]\n"
    )
    if variant == "created":
        smoke.startup_logs.return_value = (
            "dur053-k6 63.2a 10.7.0.1(45678) 00000 99.981|"
            "LOG:  connection received: host=10.7.0.1 port=45678\n"
            "dur053-k6 64.2b [local] 00000 100.101|LOG:  dur053-k6 startup trace checkpoint"
        )
    if variant in {"outside", "old", "runner", "pool_full"}:
        with pytest.raises(SmokeFailure, match="^DB_STARTUP_VANISHED_SINK$"):
            sample_synthetic(trace)
        assert trace.rejections[0]["vanished_backends"][0]["pid"] == 42
        return
    sample_synthetic(trace)
    assert trace.rows[0]["sink"]["total"] == 1
    assert trace.startups[0]["terminal_startups"] == []
    [record] = trace.startups[0]["attributed_vanishes"]
    assert (
        record["client_addr"],
        record["client_port"],
        record["pod_ip"],
        record["pod"]["uid"],
    ) == (address, 45678, "10.7.0.1", "sink-uid")


def test_phase_c_unregistered_pod_cannot_explain_startup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    trace, _ = synthetic_trace(
        tmp_path,
        monkeypatch,
        trace_snapshot(0, trace_backend(42, start="1970-01-01T00:01:39.980000Z")),
        trace_snapshot(100_000),
    )
    trace.rollout_window = (99_900_000, 101_000_000)
    smoke: Any = trace.smoke
    smoke.k.return_value = registered_sink(created="1970-01-01T00:01:39.950000Z").replace(
        f'"app": "{SINK}"', '"app": "other"'
    )
    try:
        sample_synthetic(trace)
    except SmokeFailure as error:
        assert str(error) == "DB_STARTUP_VANISHED_SINK"
    else:
        pytest.fail("accepted a vanished startup from an unregistered pod")


@pytest.mark.parametrize("variant", ["authorized", "wrong_port", "wrong_pid", "other_app"])
def test_phase_c_startup_server_outcomes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, variant: str
) -> None:
    backend = {**trace_backend(42), "client_addr": "172.18.0.1"}
    trace, _ = synthetic_trace(
        tmp_path, monkeypatch, trace_snapshot(0, backend), trace_snapshot(100_000)
    )
    smoke: Any = trace.smoke
    seconds = int(datetime.fromisoformat(backend["backend_start"]).timestamp())
    app = "other" if variant == "other_app" else "dur053-k6-sink-exporter"
    port = 45679 if variant == "wrong_port" else 45678
    pid = "2b" if variant == "wrong_pid" else "2a"
    smoke.startup_logs.return_value = (
        f"dur053-k6 {seconds:x}.{pid} 172.18.0.1({port}) 00000 {seconds}.020|"
        f"LOG:  connection authorized: user={EXPORTER} database=effects application_name={app}"
    )
    if variant == "authorized":
        sample_synthetic(trace)
        [outcome] = trace.startups[0]["terminal_startups"]
        assert outcome["resolution"] == variant and trace.rows[0]["sink"]["total"] == 1
        return
    expected = (
        "DB_UNACCOUNTED_CLIENT_SINK" if variant == "other_app" else "DB_STARTUP_VANISHED_SINK"
    )
    try:
        sample_synthetic(trace)
    except SmokeFailure as error:
        assert str(error) == expected
    else:
        pytest.fail("accepted invalid startup authorization evidence")


@pytest.mark.parametrize("variant", ["own_session", "other_session"])
def test_phase_c_startup_authorization_stays_in_own_session(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, variant: str
) -> None:
    # Two backends vanish in one sample and both sessions appear in the logs.
    # The first backend's peer shows up on an authorization line, but in the
    # second backend's session; that line must not authorize the first backend.
    first = {**trace_backend(42), "client_addr": "172.18.0.1", "client_port": 45678}
    second = {**trace_backend(43), "client_addr": "172.18.0.1", "client_port": 45679}
    trace, _ = synthetic_trace(
        tmp_path, monkeypatch, trace_snapshot(0, first, second), trace_snapshot(100_000)
    )
    smoke: Any = trace.smoke
    seconds = int(datetime.fromisoformat(first["backend_start"]).timestamp())
    authorized = (
        f"LOG:  connection authorized: user={EXPORTER} database=effects "
        "application_name=dur053-k6-sink-exporter"
    )
    first_session = "2a" if variant == "own_session" else "2b"
    smoke.startup_logs.return_value = "\n".join(
        [
            f"dur053-k6 {seconds:x}.2b 172.18.0.1(45679) 00000 {seconds}.020|{authorized}",
            f"dur053-k6 {seconds:x}.{first_session} 172.18.0.1(45678) 00000 {seconds}.021|"
            f"{authorized}",
        ]
    )
    if variant == "own_session":
        sample_synthetic(trace)
        outcomes = trace.startups[0]["terminal_startups"]
        assert sorted(outcome["pid"] for outcome in outcomes) == [42, 43]
        return
    try:
        sample_synthetic(trace)
    except SmokeFailure as error:
        assert str(error) == "DB_STARTUP_VANISHED_SINK"
    else:
        pytest.fail("accepted invalid startup authorization evidence")


@pytest.mark.parametrize(
    ("variant", "failure"),
    [
        ("pre_auth_exit", None),
        ("delayed_log", None),
        ("bounded_log", None),
        ("auth_after_retained_limit", "DB_STARTUP_VANISHED_ENGINE"),
        ("receipt_at_vanish", None),
        ("authorized", "DB_UNACCOUNTED_CLIENT_ENGINE"),
        ("authorization_without_app", "DB_STARTUP_VANISHED_ENGINE"),
        ("authenticated", "DB_STARTUP_VANISHED_ENGINE"),
        ("authentication_failed", "DB_STARTUP_VANISHED_ENGINE"),
        ("stale_log", "DB_STARTUP_VANISHED_ENGINE"),
        ("missing_session", "DB_STARTUP_VANISHED_ENGINE"),
        ("wrong_peer", "DB_STARTUP_VANISHED_ENGINE"),
        ("late_receipt", "DB_STARTUP_VANISHED_ENGINE"),
        ("wrong_receipt_host", "DB_STARTUP_VANISHED_ENGINE"),
        ("wrong_receipt_port", "DB_STARTUP_VANISHED_ENGINE"),
        ("wrong_receipt_sqlstate", "DB_STARTUP_VANISHED_ENGINE"),
        ("over_budget", "DB_STARTUP_VANISH_BUDGET_ENGINE"),
    ],
)
def test_phase_c_trace_host_pre_auth_exit_requires_server_log(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, variant: str, failure: str | None
) -> None:
    host = "172.18.0.1"
    clock = TraceClock()
    backends = [
        {
            **trace_backend(pid, start="1970-01-01T00:01:40.010000Z"),
            "client_addr": host,
            "client_port": 45678 + pid - 42,
        }
        for pid in ((42, 43, 44) if variant == "over_budget" else (42,))
    ]
    trace, _ = synthetic_trace(
        tmp_path,
        monkeypatch,
        trace_snapshot(50_000, *backends, server="engine"),
        trace_snapshot(100_000, server="engine"),
        clock=clock,
    )
    smoke: Any = trace.smoke
    smoke.trace_host = host
    secret = "private-startup-fixture-value"
    smoke.evidence.secret(secret)
    receipts = []
    for backend in backends:
        pid = 41 if variant == "missing_session" else backend["pid"]
        peer_port = 45679 if variant == "wrong_peer" else backend["client_port"]
        receipt_host = "192.0.2.8" if variant == "wrong_receipt_host" else host
        receipt_port = 45679 if variant == "wrong_receipt_port" else backend["client_port"]
        received_at = {"receipt_at_vanish": "100.100", "late_receipt": "100.101"}.get(
            variant, "100.020"
        )
        sqlstate = "08006" if variant == "wrong_receipt_sqlstate" else "00000"
        receipts.append(
            f"dur053-k6 64.{pid:x} {host}({peer_port}) {sqlstate} {received_at}|"
            f"LOG:  connection received: host={receipt_host} port={receipt_port}"
        )
    extra = {
        "authorized": (
            "LOG:  connection authorized: user=unknown database=engine application_name=unknown"
        ),
        "authorization_without_app": "LOG:  connection authorized: user=unknown database=engine",
        "authenticated": 'LOG:  connection authenticated: identity="unknown" method=scram-sha-256',
        "authentication_failed": 'FATAL:  password authentication failed for user "unknown"',
    }
    prefix = f"dur053-k6 64.2a {host}(45678)"
    watermark = "100.100" if variant == "stale_log" else "100.101"
    log_lines = [
        *receipts,
        f"dur053-k6 64.ffff [local] 00000 {watermark}|LOG:  dur053-k6 startup trace checkpoint",
    ]
    if variant != "missing_session":
        log_lines.insert(-1, f"{prefix} 00000 100.025|LOG:  fixture diagnostic {secret}")
    if variant in {"bounded_log", "auth_after_retained_limit"}:
        log_lines[-1:-1] = [
            f"{prefix} 00000 100.026|LOG:  " + "x" * (phase_c.STARTUP_LOG_LINE_LENGTH + 1),
            *(
                f"{prefix} 00000 100.027|LOG:  fixture diagnostic {index}"
                for index in range(phase_c.STARTUP_LOG_LINE_LIMIT)
            ),
        ]
    if variant == "auth_after_retained_limit":
        log_lines.insert(-1, f"{prefix} 00000 100.030|{extra['authenticated']}")
    if variant in extra:
        # Authentication evidence blocks the exact session even if a line's peer differs.
        auth_prefix = prefix if variant != "authenticated" else prefix.replace("45678", "45679")
        sqlstate = "28P01" if variant == "authentication_failed" else "00000"
        log_lines.insert(-1, f"{auth_prefix} {sqlstate} 100.030|{extra[variant]}")
    smoke.startup_logs.return_value = "\n".join(log_lines)
    if variant == "delayed_log":
        smoke.startup_logs.side_effect = [
            "",
            "\n".join(log_lines[:-1]),
            "\n".join(log_lines),
        ]
    if variant == "stale_log":
        smoke.startup_logs.side_effect = [
            "\n".join(log_lines),
            *(SmokeFailure("DB_TRACE_LOGS_TIMEOUT") for _ in range(30)),
        ]
    if failure is None:
        sample_synthetic(trace, "engine")
        assert trace.rows[0]["engine"]["total"] == 1
    else:
        try:
            sample_synthetic(trace, "engine")
        except SmokeFailure as error:
            assert str(error) == failure
        else:
            pytest.fail("accepted invalid pre-auth exit evidence")
    trace.finish()
    smoke.evidence.scan()

    artifact = json.loads((tmp_path / phase_c.TRACE_FILE).read_bytes())
    [startup] = artifact["startups"]
    if failure is None:
        assert artifact["rejections"] == []
        [vanished] = startup["terminal_startups"]
        assert vanished["resolution"] == "pre_auth_exit"
    else:
        assert startup["terminal_startups"] == []
        [rejection] = artifact["rejections"]
        assert rejection["reason"] == failure
        assert len(rejection["vanished_backends"]) == len(backends)
        vanished = next(row for row in rejection["vanished_backends"] if row["pid"] == 42)
    witness = vanished["startup_log"]
    assert witness["session"] == "64.2a"
    assert witness["peer"] == f"{host}(45678)"
    assert witness["high_water_us"] == (100_100_000 if variant == "stale_log" else 100_101_000)
    if variant == "missing_session":
        assert witness["lines"] == []
    else:
        assert "[REDACTED]" in witness["lines"]
    assert (receipts[0] in witness["lines"]) == (variant not in {"missing_session", "wrong_peer"})
    if variant == "delayed_log":
        assert smoke.startup_logs.call_count == 3
        assert witness["lines"].count(receipts[0]) == 1
    if variant == "stale_log":
        assert clock.monotonic() == pytest.approx(10 + phase_c.STARTUP_INTERVAL + 2)
        assert smoke.startup_logs.call_count > 1
        assert 0 < smoke.startup_logs.call_args.kwargs["timeout"] < 1
        assert witness["read_error"] == "DB_TRACE_LOGS_TIMEOUT"
    if variant in {"bounded_log", "auth_after_retained_limit"}:
        assert len(witness["lines"]) == phase_c.STARTUP_LOG_LINE_LIMIT
        assert "[TRUNCATED]" in witness["lines"]


@pytest.mark.parametrize("variant", ["own_session", "other_session"])
def test_phase_c_pre_auth_receipt_stays_in_own_session(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, variant: str
) -> None:
    # Two pre-auth backends vanish in one sample and both sessions appear in the
    # logs. The first backend's peer has a receipt line, but in the second
    # backend's session; that line must not prove the first backend's exit.
    host = "172.18.0.1"
    clock = TraceClock()
    backends = [
        {
            **trace_backend(pid, start="1970-01-01T00:01:40.010000Z"),
            "client_addr": host,
            "client_port": 45678 + pid - 42,
        }
        for pid in (42, 43)
    ]
    trace, _ = synthetic_trace(
        tmp_path,
        monkeypatch,
        trace_snapshot(50_000, *backends, server="engine"),
        trace_snapshot(100_000, server="engine"),
        clock=clock,
    )
    smoke: Any = trace.smoke
    smoke.trace_host = host
    first_session = "2a" if variant == "own_session" else "2b"
    receipt = "00000 100.020|LOG:  connection received: host={host} port={port}"
    smoke.startup_logs.return_value = "\n".join(
        [
            f"dur053-k6 64.2b {host}(45679) " + receipt.format(host=host, port=45679),
            f"dur053-k6 64.{first_session} {host}(45678) " + receipt.format(host=host, port=45678),
            "dur053-k6 64.ffff [local] 00000 100.101|LOG:  dur053-k6 startup trace checkpoint",
        ]
    )
    if variant == "own_session":
        sample_synthetic(trace, "engine")
        outcomes = trace.startups[0]["terminal_startups"]
        assert sorted(outcome["pid"] for outcome in outcomes) == [42, 43]
        return
    try:
        sample_synthetic(trace, "engine")
    except SmokeFailure as error:
        assert str(error) == "DB_STARTUP_VANISHED_ENGINE"
    else:
        pytest.fail("accepted invalid pre-auth exit evidence")


def test_phase_c_engine_startup_logs_read_container_stderr(monkeypatch: pytest.MonkeyPatch) -> None:
    smoke = Mock(spec=Deployment, trace_host="172.18.0.1", env={})
    receipt = (
        "dur053-k6 6b0e1b31.1e8 172.18.0.1(39724) 00000 1796086577.356|"
        "LOG:  connection received: host=172.18.0.1 port=39724"
    )
    run = Mock(return_value=subprocess.CompletedProcess([], 0, "", receipt + "\n"))
    monkeypatch.setattr(phase_c_deploy.subprocess, "run", run)
    logs = Deployment.startup_logs(smoke, "engine", "2026-12-01T00:56:17.356422+00:00", timeout=0.4)
    assert receipt in logs.splitlines()
    run.assert_called_once_with(
        ["docker", "logs", "--since", "2026-12-01T00:56:17+00:00", phase_c_deploy.ENGINE_CONTAINER],
        cwd=phase_c_deploy.ROOT,
        env={},
        capture_output=True,
        encoding="utf-8",
        errors="replace",
        timeout=0.4,
        check=False,
    )


def test_phase_c_enables_connection_logging_on_each_server() -> None:
    smoke = Mock(spec=Deployment)
    smoke.trace_connection_logging.side_effect = lambda server: Deployment.trace_connection_logging(
        smoke, server
    )
    smoke.command.return_value = b"172.18.0.1\n"
    settings = json.dumps(
        [
            phase_c_deploy.TRACE_LOG_CONNECTIONS,
            phase_c_deploy.TRACE_LOG_PREFIX,
            "stderr",
            "off",
        ]
    )
    smoke.psql.side_effect = ["", settings, "", settings, "", ""]
    with Deployment.trace_authentication(smoke):
        assert smoke.trace_host == "172.18.0.1"
        assert smoke.psql.call_count == 4
    calls = [(server, sql) for (server, _, sql), _ in smoke.psql.call_args_list]
    assert [server for server, _ in calls] == ["engine", "engine", "sink", "sink", "sink", "engine"]
    for index in (0, 2):
        assert "ALTER SYSTEM SET log_connections=" in calls[index][1]
        assert "current_setting('log_connections')" in calls[index + 1][1]
    assert all("ALTER SYSTEM RESET log_connections" in sql for _, sql in calls[-2:])


@pytest.mark.parametrize(
    "override",
    [
        pytest.param({"client_addr": "192.0.2.8"}, id="wrong_host"),
        pytest.param({"client_port": 65536}, id="invalid_port"),
        pytest.param({"state": "idle"}, id="not_starting"),
        pytest.param({"usename": "durable"}, id="named_role"),
        pytest.param({"application_name": "dur053-k6-c-fixture"}, id="named_app"),
    ],
)
def test_phase_c_pre_auth_exit_rejects_ineligible_backend(override: dict[str, str | int]) -> None:
    # Exercise the predicate directly for identities filtered by the outer sampler.
    host = "172.18.0.1"
    smoke = Mock(spec=Deployment, trace_host=host)
    trace = phase_c.Trace(smoke)
    backend = {
        **trace_backend(42, start="1970-01-01T00:01:40.010000Z"),
        "client_addr": host,
        **override,
    }
    addr, port = backend["client_addr"], backend["client_port"]
    peer = f"{addr}({port})"
    line = phase_c.STARTUP_LOG.fullmatch(
        f"dur053-k6 64.2a {peer} 00000 100.020|LOG:  connection received: host={addr} port={port}"
    )
    assert line is not None
    backend.update(
        vanished_at_us=100_100_000, startup_log={"peer": peer, "high_water_us": 100_101_000}
    )
    assert not trace.pre_auth_exit(backend, [line]), "accepted an ineligible pre-auth startup"


@pytest.mark.parametrize(
    ("server", "variant"),
    [
        ("sink", "matched"),
        *(
            ("engine", variant)
            for variant in (
                "matched",
                "before_window",
                "after_window",
                "wrong_role",
                "wrong_app",
                "wrong_server",
                "wrong_port",
                "wrong_host",
                "wrong_sqlstate",
                "missing_socket",
            )
        ),
    ],
)
def test_phase_c_vanished_denial_probe_requires_witness(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, server: str, variant: str
) -> None:
    backend = {
        **trace_backend(504, start="1970-01-01T00:01:40.020000Z"),
        "client_addr": "172.18.0.1",
        "client_port": 50572,
    }
    trace, _ = synthetic_trace(
        tmp_path,
        monkeypatch,
        trace_snapshot(50_000, backend, server=server),
        trace_snapshot(100_000, server=server),
    )
    start = 100_030_000 if variant == "before_window" else 100_000_000
    end = 100_010_000 if variant == "after_window" else 100_080_000
    monkeypatch.setattr(
        phase_c.time, "time_ns", Mock(side_effect=[start * 1000, end * 1000]), raising=False
    )
    smoke: Any = trace.smoke
    smoke.trace_host = "192.0.2.8" if variant == "wrong_host" else "172.18.0.1"
    probe_server = "sink" if variant == "wrong_server" else server
    role, app = phase_c.DENIAL_PROBES[probe_server]
    code = "42501" if variant == "wrong_sqlstate" else "28P01"
    socket_witness = {
        "client_addr": backend["client_addr"],
        "client_port": 50573 if variant == "wrong_port" else 50572,
        "role": "unexpected" if variant == "wrong_role" else role,
        "application": "unexpected" if variant == "wrong_app" else app,
    }
    smoke.go.return_value = {
        "code": code,
        "rejected_connection": None if variant == "missing_socket" else socket_witness,
    }
    assert trace.denial_probe(probe_server, "probe-dsn?sslmode=verify-full", {}) == code
    smoke.go.assert_called_once_with(
        "probe",
        DSN=f"probe-dsn?sslmode=verify-full&application_name={app}",
        Probe="update",
        Grant={},
        TraceSocket=True,
    )

    if variant == "matched":
        sample_synthetic(trace, server)
        trace.finish()
        result = json.loads((tmp_path / phase_c.TRACE_FILE).read_bytes())
        [witness] = result["denial_probes"]
        [terminal] = result["startups"][0]["terminal_startups"]
        assert result["rejections"] == []
        assert terminal["resolution"] == "probe_rejected"
        assert terminal["sqlstate"] == witness["sqlstate"] == "28P01"
        assert (terminal["role"], terminal["application"]) == (role, app)
        assert (terminal["probe_started_us"], terminal["probe_ended_us"]) == (start, end)
        assert trace.rows[0][server]["total"] == 1
        smoke.startup_logs.assert_not_called()
    else:
        try:
            sample_synthetic(trace, server)
        except SmokeFailure as error:
            assert str(error) == "DB_STARTUP_VANISHED_" + server.upper()
        else:
            pytest.fail("accepted invalid denial-probe startup evidence")
        assert trace.startups[0]["terminal_startups"] == []
        [last_row] = trace.rejections[0]["vanished_backends"]
        assert all(last_row[key] == value for key, value in backend.items())


def test_phase_c_attributed_startup_vanish_budget(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    trace, _ = synthetic_trace(
        tmp_path,
        monkeypatch,
        trace_snapshot(
            0, *(trace_backend(pid, start="1970-01-01T00:01:39.980000Z") for pid in (42, 43, 44))
        ),
        trace_snapshot(100_000),
    )
    smoke: Any = trace.smoke
    trace.rollout_window = (99_900_000, 101_000_000)
    smoke.k.return_value = registered_sink(created="1970-01-01T00:01:39.950000Z")
    try:
        sample_synthetic(trace)
    except SmokeFailure as error:
        assert str(error) == "DB_STARTUP_VANISH_BUDGET_SINK"
    else:
        pytest.fail("accepted more than two vanished startups in one window")


def test_phase_c_starting_trace_requires_backend_start(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    trace, query = synthetic_trace(
        tmp_path,
        monkeypatch,
        trace_snapshot(0, trace_backend(42, start=None)),
        trace_snapshot(100_000, trace_backend(42, SINK_ROLE, "dur053-k6-sink", start=None)),
    )
    try:
        sample_synthetic(trace)
    except SmokeFailure as error:
        assert str(error) == "DB_STARTUP_IDENTITY_SINK"
    else:
        pytest.fail("accepted a starting backend without a start time")
    assert query.call_count == 1
    assert trace.rejections[0]["backends"][0]["backend_start"] is None


def test_phase_c_starting_trace_fails_late_resolution(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    trace, _ = synthetic_trace(
        tmp_path,
        monkeypatch,
        trace_snapshot(0, trace_backend(42)),
        *(trace_snapshot(us, trace_backend(42)) for us in range(150_000, 2_000_000, 150_000)),
        trace_snapshot(2_000_001, trace_backend(42, SINK_ROLE, "dur053-k6-sink")),
    )
    try:
        sample_synthetic(trace)
    except SmokeFailure as error:
        assert str(error) == "DB_STARTUP_UNRESOLVED_SINK"
    else:
        pytest.fail("accepted startup resolution after the bound")


@pytest.mark.parametrize(("user", "app"), [("unknown", ""), (None, "unknown"), (None, None)])
def test_phase_c_trace_fails_unknown_pair_immediately(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, user: str | None, app: str | None
) -> None:
    trace, query = synthetic_trace(
        tmp_path,
        monkeypatch,
        trace_snapshot(0, trace_backend(42, user, app)),
        trace_snapshot(100_000, trace_backend(42, SINK_ROLE, "dur053-k6-sink")),
    )
    try:
        sample_synthetic(trace)
    except SmokeFailure as error:
        assert str(error) == "DB_UNACCOUNTED_CLIENT_SINK"
    else:
        pytest.fail("accepted an unregistered pair")
    assert query.call_count == 1
    trace.finish()
    artifact = json.loads((tmp_path / phase_c.TRACE_FILE).read_bytes())
    assert artifact["samples"][0]["sink"].get("clients") == [[user, app, 1]], (
        "discarded the rejected sample"
    )
    assert artifact["rejections"] == [
        {
            "sample": 0,
            "server": "sink",
            "reason": "DB_UNACCOUNTED_CLIENT_SINK",
            "captured_at_us": 100_000_000,
            "backends": [
                {
                    "pid": 42,
                    "backend_start": "2026-11-22T00:00:00Z",
                    "state": "starting" if user is None else "idle",
                    "usename": user,
                    "application_name": app,
                    "wait_event_type": "Client",
                    "wait_event": "ClientRead",
                    "client_addr": "10.7.0.1",
                    "client_port": 45678,
                    "pod_name": "sink-pod",
                }
            ],
        }
    ], "rejection record lost backend or socket details"


def test_phase_c_starting_trace_counts_toward_total_budget(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clients = [
        trace_backend(pid, user, app)
        for pid, (user, app) in enumerate(
            pair for pair, budget in phase_c.SINK_CLIENTS.items() for _ in range(budget)
        )
    ]
    replaced = next(client for client in clients if client["usename"] == SINK_ROLE)
    remaining_clients = [client for client in clients if client is not replaced]
    trace, query = synthetic_trace(
        tmp_path,
        monkeypatch,
        trace_snapshot(0, *clients, trace_backend(42)),
        trace_snapshot(100_000, *remaining_clients, trace_backend(42, SINK_ROLE, "dur053-k6-sink")),
    )
    try:
        sample_synthetic(trace)
    except SmokeFailure as error:
        assert str(error) == "DB_TOTAL_BUDGET_SINK"
    else:
        pytest.fail("excluded starting backends from the total budget")
    assert query.call_count == 1


def test_phase_c_starting_trace_rejects_resolution_over_pair_budget(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    app = "dur053-k6-sink-exporter"
    existing = trace_backend(41, EXPORTER, app)
    trace, _ = synthetic_trace(
        tmp_path,
        monkeypatch,
        trace_snapshot(0, existing, trace_backend(42)),
        trace_snapshot(100_000, existing, trace_backend(42, EXPORTER, app)),
    )
    try:
        sample_synthetic(trace)
    except SmokeFailure as error:
        assert str(error) == "DB_CLIENT_BUDGET_SINK"
    else:
        pytest.fail("accepted a resolved pair over budget")


def test_phase_c_starting_trace_rejects_gap_over_200_ms(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    trace, _ = synthetic_trace(
        tmp_path,
        monkeypatch,
        trace_snapshot(0, trace_backend(42)),
        trace_snapshot(200_001, trace_backend(42, SINK_ROLE, "dur053-k6-sink")),
    )
    try:
        sample_synthetic(trace)
    except SmokeFailure as error:
        assert str(error) == "DB_STARTUP_SAMPLE_GAP_SINK"
    else:
        pytest.fail("accepted a gap over 200 ms")


def test_phase_c_trace_paces_followups_in_one_session(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = TraceClock()
    trace, query = synthetic_trace(tmp_path, monkeypatch, clock=clock)
    started = clock.monotonic()

    def snapshot(_timeout: float) -> str:
        elapsed_us = round((clock.monotonic() - started) * 1_000_000)
        backend = (
            trace_backend(42)
            if elapsed_us < 600_000
            else trace_backend(42, SINK_ROLE, "dur053-k6-sink")
        )
        return json.dumps(trace_snapshot(elapsed_us, backend))

    query.side_effect = snapshot
    try:
        sample_synthetic(trace)
    except SmokeFailure as error:
        pytest.fail(f"persistent trace missed the server cadence: {error}")
    observations = trace.startups[0]["observations"]
    assert len(observations) >= 4
    assert trace.startups[0]["outcome"] == "resolved"


def test_phase_c_credential_scan(tmp_path: Path) -> None:
    evidence = phase_c.PhaseCEvidence(tmp_path)
    empty_trace = json.loads((tmp_path / phase_c.TRACE_FILE).read_bytes())
    assert empty_trace["rejections"] == []
    evidence.secret("phase-c-private-password")
    for index, prohibited in enumerate(
        (
            b"phase-c-private-password",
            b"SCRAM-SHA-256$4096:verifier",
            b"-----BEGIN PRIVATE KEY-----",
            b"eyJhbGciOiJIUzI1NiJ9.someLongJWTComposition.signatureNotReal",
        )
    ):
        with pytest.raises(SmokeFailure, match="CREDENTIAL_SCAN_FAILED"):
            evidence.write_bytes("blocked.jsonl", prohibited)
        (tmp_path / f"unsafe-{index}.json").write_bytes(prohibited)
    with pytest.raises(SmokeFailure, match="CREDENTIAL_SCAN_FAILED"):
        evidence.scan()
    assert {p.name for p in tmp_path.iterdir()} == {"smoke.json", phase_c.TRACE_FILE}


def test_phase_c_handoff_is_explicit_after_b_and_fail_isolated(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    order = []
    monkeypatch.delenv("GITHUB_ACTIONS", raising=False)
    monkeypatch.setenv("DUR053_K6_C_OUTPUT", str(tmp_path / "from-environment"))
    monkeypatch.setattr(dur053_k3, "matched_arms", lambda *_: None)
    monkeypatch.setattr(dur053_k3, "scratch_ownership", lambda *_: None)
    monkeypatch.setattr(dur053_k3, "artifact_hashes", lambda *_: {})
    monkeypatch.setattr(dur053_k3, "LIVE_RESERVATION", 0)

    def stub(output: Path, scratch: Path) -> StubK3Driver:
        driver = StubK3Driver(output, scratch)
        order.append(driver)
        return driver

    def run_b(output: Path, *_args: object) -> int:
        order.append(output)
        return 0

    def run_c(output: Path, *_args: object) -> int:
        order.append(output)
        raise RuntimeError("synthetic Phase C failure")

    monkeypatch.setattr(dur053_k3, "Driver", stub)
    monkeypatch.setattr(phase_b, "run", run_b)
    monkeypatch.setattr(phase_c, "run", run_c)
    k3, scratch, b, c = (tmp_path / part for part in ("k3", "scratch", "b", "c"))
    assert dur053_k3.run("smoke", k3, scratch, b, c) == 1
    driver, *phases = order
    assert phases == [b, c]
    assert "DUR053_K6_C_OUTPUT" not in driver.unittest_env
    assert not (tmp_path / "from-environment").exists()
    assert json.loads((k3 / "manifest.json").read_bytes())["status"] == "PASS"
    report = json.loads((c / "smoke.json").read_bytes())
    assert (report["status"], report["reason"]) == ("FAIL", "UNEXPECTED_RUNTIMEERROR")
    assert (report["measurement_claim"], report["charged_seconds"]) == (False, 0)
