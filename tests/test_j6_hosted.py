"""Exercise J6 admission, overlay and lifecycle rules without live services."""

import ast
import base64
import functools
import hashlib
import inspect
import io
import ipaddress
import json
import os
import shutil
import signal
import subprocess
import sys
import threading
import time
import tracemalloc
import urllib.error
import urllib.parse
import zipfile
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import j6_cluster as cluster_module  # noqa: E402
import j6_hosted as hosted  # noqa: E402
import j6_observe as observe  # noqa: E402
import j6_overlay as overlay  # noqa: E402
import j6_plan as planning  # noqa: E402
import j6_results as results  # noqa: E402
import j6_smoke as smoke  # noqa: E402

HEAD = "a" * 40
BUILT = {role: f"{planning.REGISTRY}/j6-{role}@sha256:{'d' * 64}" for role in ("runtime", "worker")}
IMAGES = {
    "runtime": f"registry.example/j6/runtime@sha256:{'b' * 64}",
    "worker": f"registry.example/j6/worker@sha256:{'c' * 64}",
}


def j9a_rates(*durations):
    return [
        {
            "pair": i,
            "valid": True,
            "completed": True,
            "mode": "on",
            "distinct_published": 3600,
            "active_duration_ns": ns,
            "evidence": f"reviewed-pair-{i}",
        }
        for i, ns in enumerate(durations, 1)
    ]


@pytest.fixture
def registration():
    return {
        "head": HEAD,
        "review": "Round 1028",
        "campaign": "j6-offline",
        "build": planning.build_registration(),
        "pins": planning.candidate(),
        "j9a_rates": j9a_rates(90 * planning.SECOND, 89 * planning.SECOND, 88 * planning.SECOND),
    }


def admit(registration, **overrides):
    kwargs = {
        "job": "qualification",
        "head": HEAD,
        "event_head": HEAD,
        "attempt": "1",
        "ref": "refs/heads/codex/j6-slice0",
        "event": "workflow_dispatch",
        "private": False,
        "runner": "github-hosted",
    }
    return planning.admit(registration, **(kwargs | overrides))


def test_exact_head(registration):
    assert admit(registration)["selected"]["outage"] == 150
    with pytest.raises(ValueError, match="exact-head"):
        admit(registration, event_head="c" * 40)


def test_retries_refused(registration):
    with pytest.raises(ValueError, match="refuses hosted retries"):
        admit(registration, attempt="2")


def test_main_and_pr_refused(registration):
    with pytest.raises(ValueError, match="off main"):
        admit(registration, ref="refs/heads/main")
    with pytest.raises(ValueError, match="off main"):
        admit(registration, event="pull_request")


def test_source_pin_refused(registration):
    registration["pins"]["harness_sha256"] = "d" * 64
    with pytest.raises(ValueError, match="inventory pin mismatch"):
        admit(registration)


def test_campaign_ids():
    jobs = [planning.plan("j6-test", HEAD, "42", j) for j in planning.JOBS]
    assert len({j["campaign_id"] for j in jobs}) == 5, "J6 reused a campaign ID across repeats"
    assert jobs[1]["campaign_id"] != planning.plan("j6-test", HEAD, "43", "outage-1")["campaign_id"]
    for job in jobs:
        for pair in job["pairs"]:
            a, b = pair["arms"]
            assert a["execution_id"] != b["execution_id"]
            assert pair["workload_id"] == overlay.sha(pair["seed_source"].encode())[:32]
            assert pair["seed"] == int(pair["workload_id"][:8], 16) >> 1


def test_arm_order():
    selected = [planning.cells(f"outage-{i}")[0][2] for i in range(1, 4)]
    assert selected == [("kafka", "pg"), ("pg", "kafka"), ("kafka", "pg")], "J6 arm order drift"
    assert [x[2] for x in planning.cells("controls")] == [("pg", "kafka"), ("kafka", "pg")]


def test_full_grid_and_schedule():
    with pytest.raises(ValueError, match="no eligible"):
        planning.screen(
            j9a_rates(144 * planning.SECOND + 1, 90 * planning.SECOND, 90 * planning.SECOND)
        )
    assert (
        planning.screen(
            j9a_rates(144 * planning.SECOND, 90 * planning.SECOND, 90 * planning.SECOND)
        )["selected"]["outage"]
        == 400
    )
    for rate, outage in planning.GRID:
        grid = {"rate": rate, "outage": outage}
        for job in ("qualification", "outage-2", "controls"):
            p = planning.plan("j6-test", HEAD, "42", job)
            for pair in p["pairs"]:
                a, b = (
                    planning.schedule(p["campaign_id"], pair, arm, grid, planning.SECOND)
                    for arm in pair["arms"]
                )
                assert (
                    a["count"]
                    == b["count"]
                    == 300 + (0 if pair["cell"] == "kill-at-ack" else int(60 * float(rate)))
                )
                assert a["workload_id"] == b["workload_id"] and a["seed"] == b["seed"]
                assert a["execution_id"] != b["execution_id"]


def test_budget_stop():
    assert planning.forecast("qualification", 150)["forecast_seconds"] == 129 * 60
    assert planning.forecast("outage-3", 400)["forecast_seconds"] == 117 * 60
    assert planning.forecast("controls", 400)["forecast_seconds"] == 179 * 60
    with pytest.raises(ValueError, match="job budget stop"):
        planning.forecast(
            "controls", 400, elapsed=1200, remaining=4, setup=False, observed={"final": 2400}
        )
    # A later arm charges the time already spent plus the full final reserve.
    with pytest.raises(ValueError, match="job budget stop"):
        planning.forecast("outage-1", 150, elapsed=5000, remaining=1, setup=False)


def test_total_budget_stop(monkeypatch):
    monkeypatch.setattr(planning, "TOTAL_CAP", 500)
    with pytest.raises(ValueError, match="campaign budget stop"):
        planning.measurement_forecast(400, {"wall_seconds": 8000, "packet_bytes": 1}, {})


def test_recreate_database(monkeypatch, tmp_path):
    cluster = cluster_module.Cluster(tmp_path, "42")
    calls = []
    inventory = overlay.migrations()

    def sql(sql, db="postgres"):
        calls.append((db, sql))
        if "schema_migrations ORDER BY" in sql:
            return "\n".join(str(row["version"]) for row in inventory)
        if sql.startswith("SELECT count(*)"):
            return "\n".join(["0"] * 8)
        if sql.startswith("SELECT oid"):
            return "17000"
        return ""

    monkeypatch.setattr(cluster, "sql", sql)
    receipt = cluster.database(inventory, "c" * 48)
    assert calls[0][0] == "postgres"
    assert 'DROP DATABASE IF EXISTS "j6_arm" WITH (FORCE)' in calls[0][1], (
        "J6 skipped drop database"
    )
    assert 'CREATE DATABASE "j6_arm"' in calls[0][1]
    assert all("TRUNCATE" not in line or "CREATE TRIGGER" in line for _, line in calls)
    assert receipt["database_oid"] == "17000" and "j6_claim_witnesses" in receipt["empty_tables"]
    reader_sql = next(query for _, query in calls if "CREATE ROLE j6_witness" in query)
    assert "GRANT SELECT" in reader_sql and "default_transaction_read_only = on" in reader_sql


def test_ledger_retention(tmp_path):
    log = tmp_path / "worker.jsonl"
    log.write_bytes(b"before\nreplacement\n")
    observe.retain(b"before\n", log)
    log.write_bytes(b"replacement\n")
    with pytest.raises(ValueError, match="lost or rewritten"):
        observe.retain(b"before\n", log)


def test_consumed_marker_retention(tmp_path):
    path = tmp_path / "armed"
    observe.retain_marker(path)
    path.touch()
    with pytest.raises(ValueError, match="rearmed"):
        observe.retain_marker(path)


def test_witness_generation_must_span_arm():
    initial = {("witness", "container1"), ("scheduler", "container2")}
    observe.unchanged_generation(initial, initial)
    with pytest.raises(ValueError, match="witness generation changed"):
        observe.unchanged_generation(
            initial, {("witness", "container3"), ("scheduler", "container2")}
        )


def test_backlog_floor():
    rows = [
        {
            "is_current": True,
            "state": "DISPATCHABLE",
            "workflow_id": str(i),
            "node_id": "pure.echo",
            "iteration": 0,
            "attempt_number": 1,
        }
        for i in range(200)
    ]
    cut = {"snapshot": {"tables": {"claims": [], "attempts": rows}}}
    observe.restart_admission(cut)
    rows.pop()
    with pytest.raises(ValueError, match="BACKLOG_BELOW_FLOOR"):
        observe.restart_admission(cut)


def test_warmup_residual_counts_crossing_arrivals():
    before = {"tables": {"workflows": []}}
    rows = [{"workflow_id": str(i), "state": "SUCCEEDED"} for i in range(10)]
    after = {"tables": {"workflows": rows}}
    assert observe.warmup_bound(before, after)["upper"] == 10
    rows.append({"workflow_id": "crossing", "state": "SUCCEEDED"})
    with pytest.raises(ValueError, match="PRE_OUTAGE_NOT_DRAINED"):
        observe.warmup_bound(before, after)


def rendered(arm, kill=False):
    return overlay.render(
        "j6-offline",
        arm,
        "j6-execution",
        IMAGES,
        kafka="192.0.2.2:19092",
        witness_broker="192.0.2.2:19093",
        node_url="https://192.0.2.1:8443/termination",
        kill=kill,
    )


@pytest.mark.parametrize("arm", ["kafka", "pg"])
def test_rendered_topology(arm):
    docs = rendered(arm, kill=True)
    objects = {(x["kind"], x["metadata"]["name"]): x for x in docs}
    assert len(objects) == len(docs)
    budget = overlay.connections(docs)
    assert budget["with_admin"] == 83 and budget["headroom"] == 17
    assert [r["version"] for r in overlay.migrations()] == [*range(1, 24), 27, 59]
    assert objects[("Role", "witness")]["rules"] == [
        {"apiGroups": [""], "resources": ["pods"], "verbs": ["get", "list"]}
    ]

    def cfg(name):
        return json.loads(objects[("ConfigMap", name)]["data"]["config.json"])

    assert [(x["lane"], x["slot"]) for x in cfg("lane-map")["lanes"]] == [
        (lane, lane // 2) for lane in range(8)
    ]
    specs = {name: obj["spec"] for (kind, name), obj in objects.items() if kind == "Deployment"}
    for role in ("task", "event", "witness"):
        assert specs[role]["strategy"]["type"] == "Recreate"
    for name in overlay.CONSUMERS:
        pod = specs[name]["template"]["spec"]
        mounts = {x["name"]: x["hostPath"]["path"] for x in pod["volumes"] if "hostPath" in x}
        assert mounts == {
            "arm-state": f"/j6-state/j6-execution/{name}",
            "arm-marker": "/j6-state/j6-execution/marker",
        }, "J6 worker mount is ephemeral"
        assert cfg(name)["trace_file"] == "/j6-state/worker.jsonl"
        if arm == "kafka":
            assert (
                cfg(name)["offset_group"] == cfg("witness")["offset_group"]
                and cfg(name)["fresh_topic"]
            )
        else:
            assert cfg(name)["delivery_address"] == "0.0.0.0:8084"
    if arm == "pg":
        assert cfg("task")["slots"] == [
            "http://consumer-01:8084",
            "http://consumer-01:8084",
            "http://consumer-23:8084",
            "http://consumer-23:8084",
        ]
    else:
        assert ("Service", "consumer-01") not in objects
    for name in ("task", "event"):
        env = {
            x["name"]: x.get("value")
            for x in specs[name]["template"]["spec"]["containers"][0]["env"]
        }
        assert env["RUNTIME_J6_RELAY_SCOPE"] == name and env["RUNTIME_RELAY_FULL_BATCH_LOOP"] == "1"
    assert objects[("Service", "worker-control")]["spec"]["type"] == "ClusterIP"


def test_render_rejects_tag_only():
    with pytest.raises(ValueError, match="immutable manifest digest"):
        overlay.render(
            "j6-offline",
            "pg",
            "j6-execution",
            IMAGES | {"worker": "worker:latest"},
            kafka="192.0.2.2:19092",
            witness_broker="192.0.2.2:19093",
            node_url="https://192.0.2.1:8443/termination",
        )


def test_qualification_receipt_pins(registration, tmp_path):
    selected = planning.screen(registration["j9a_rates"])
    archive = tmp_path / "j6.zip"
    archive.write_bytes(b"approved evidence")
    packet = {
        "schema": hosted.SCHEMA,
        "status": "PASS",
        "job": "qualification",
        "run_attempt": 1,
        "run_id": "29",
        "registration": registration,
        "screen": selected,
        "packet_bytes": archive.stat().st_size,
        "packet_sha256": hosted.path_digest(archive),
        "observed_seconds": {},
        "wall_seconds": 6000,
    }
    verification = SimpleNamespace(
        qualification=tmp_path / "qualification.json", qualification_run="29"
    )

    def admit_receipt(value):
        observe.write(verification.qualification, value)
        verification.qualification_sha = hosted.path_digest(verification.qualification)
        return hosted.qualification(verification, registration, selected)

    assert admit_receipt(packet) == packet
    with pytest.raises(ValueError, match="first-attempt full-size qualification"):
        admit_receipt(packet | {"run_attempt": 2})
    archive.write_bytes(b"tampered evidence")
    with pytest.raises(ValueError, match="archive digest mismatch"):
        admit_receipt(packet)


def test_fake_kubectl_and_docker_commands(monkeypatch, tmp_path):
    cluster = cluster_module.Cluster(tmp_path, "42")
    cluster.namespace = "j6-offline"
    commands = []

    def fake(*args, **_kwargs):
        commands.append(args)
        if args[:3] == ("docker", "ps", "-a"):
            return b"j6-42-kafka\n"
        return b""

    monkeypatch.setattr(cluster_module, "command", fake)
    cluster.scale(0)
    cluster.delete_consumers([{"metadata": {"name": "worker-old"}}])
    cluster.scale(1)
    cluster.reset_namespace()
    assert commands[0][-4:] == ("deployment", "consumer-01", "consumer-23", "--replicas=0")
    assert "--grace-period=0" in commands[1] and "--force" in commands[1]
    assert commands[2][-1] == "--replicas=1"
    assert ("docker", "rm", "-fv", "j6-42-kafka") in commands
    assert cluster.namespace is None


def test_cleanup_rejects_residual_volume(monkeypatch, tmp_path):
    cluster = cluster_module.Cluster(tmp_path, "42")
    cluster.bootstrap_started = True
    cluster.existing_kind_network = True

    def fake(*args, **_kwargs):
        if args[:3] == ("docker", "volume", "ls"):
            return b"j6-42-pgdata\n"
        return b""

    monkeypatch.setattr(cluster_module, "command", fake)
    result = cluster.teardown()
    assert result["volumes"] == ["j6-42-pgdata"]
    assert not result["verified"], "J6 cleanup accepted a retained job-owned volume"


def test_paired_baseline_obligations():
    arm = {
        "plan_sha256": "same",
        "status": "PASS",
        "obligations": {"baseline": {"workflow": {"workflow.result_consumed": 1}}, "exempt": []},
    }
    other = arm | {"obligations": {"baseline": {}, "exempt": []}}
    assert "EQ8" in hosted.pair_evidence(arm, arm)["checked"]
    with pytest.raises(ValueError, match="EQ8 baseline obligations differ"):
        hosted.pair_evidence(arm, other)


def test_quiet_resets_on_new_disposition():
    def sample(second, fingerprint):
        return {
            "mono": second,
            "drained": True,
            "fingerprint": fingerprint,
            "state_fingerprint": fingerprint,
            "dispositions": [0, 0],
            "db_lower": "2026-12-02T00:00:00Z",
            "db_upper": "2026-12-02T00:00:01Z",
        }

    samples = [sample(i, "a" if i < 29 else "b") for i in range(59)]
    assert observe.drain(samples, 600, 0) is None, "J6 quiet survived a changed fingerprint"
    assert observe.drain([*samples, sample(59, "b")], 600, 0)["quiet_start"] == 29


OCI = "application/vnd.oci.image.manifest.v1+json"
INDEX = "application/vnd.oci.image.index.v1+json"
CONFIG_ID = {"runtime": "sha256:" + "1" * 64, "worker": "sha256:" + "2" * 64}
ALL_ARMS = ("kafka", "pg")


ORIGIN_NS = 1_800_000_000_000_000_000


@functools.cache
def input_map():
    return planning.build_inputs()


def sender_journal(pair, arm, sched):
    """The sender's retained journal as the J2 sender writes it, with outcomes and the close."""
    count = sched["count"]
    header = {
        "event": "plan",
        "schema": "j2.dispatch-journal.v1",
        "schedule_sha256": overlay.sha(observe.encode(sched)),
        "execution_id": arm["execution_id"],
        "origin_ns": sched["origin_ns"],
        "plan": {
            "arm": "pure",
            "concurrency": 16,
            "schema": "dur053.arrivals.v1",
            "status": "IN_PROGRESS",
            "offered": count,
            "run_id": pair["workload_id"],
            "namespace": pair["namespace"],
            "seed": pair["seed"],
            "rate": float(sched["rate"]),
            "rows": [
                {
                    **row,
                    "sequence": i,
                    "outcome": "NOT_SENT",
                    "scheduled_at": instant(sched["origin_ns"] + row["scheduled_ns"]),
                    "expected": {"run_id": pair["workload_id"], "sequence": i},
                }
                for i, row in enumerate(planning.planned_rows(pair, count, sched["rate"]))
            ],
        },
    }
    return seal_journal(header, sched)


def instant(ns):
    """An RFC 3339 UTC instant that keeps every nanosecond."""
    ns = int(ns)
    whole = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(ns // 10**9))
    return f"{whole}.{ns % 10**9:09d}Z"


def seal_journal(header, sched, edit_seal=None, intents=None, suffix="full"):
    """Return the journal bytes and the precommit row that seals the header and intents.

    `intents` rewrites the intent rows built from the plan (a function of that list).

    `suffix` is `full` (outcomes and the closing seal), `seal-only` (the journal as the
    sender leaves it at its precommit), `no-close` (outcomes without the closing seal) or
    `no-outcomes` (the first flush and a closing seal over no outcomes).
    """

    def line(row):
        return (json.dumps(row, sort_keys=True, separators=(",", ":")) + chr(10)).encode()

    count, origin, rate = sched["count"], sched["origin_ns"], float(sched["rate"])
    marks = [origin + int(i * 1e9 / rate) for i in range(count + 1)]
    slots = [(a, min(b, sched["stop_ns"])) for a, b in zip(marks[:-1], marks[1:], strict=True)]
    rows = header["plan"]["rows"]
    built = [
        {
            "event": "intent",
            "sequence": i,
            "key": row["key"],
            "workflow_id": row["workflow_id"],
            "at_ns": at - origin,
            "cutoff_ns": cutoff - origin,
            "prepared_ns": -3 * 10**9,
            "request_sha256": hashlib.sha256(
                json.dumps(row["request"], sort_keys=True, separators=(",", ":")).encode()
            ).hexdigest(),
        }
        for i, (row, (at, cutoff)) in enumerate(zip(rows, slots, strict=False))
    ]
    intents = intents(built) if intents else built
    lines = [line(header), *(line(intent) for intent in intents)]
    seal = {
        "event": "precommit",
        "count": count,
        "sha256": hashlib.sha256(b"".join(lines)).hexdigest(),
    }
    if edit_seal:
        edit_seal(seal)
    head = [*lines, line(seal)]
    if suffix == "seal-only":
        return b"".join(head), seal

    def flush(batch, stamp):
        return line(
            {
                "event": "flush",
                "batch": batch,
                "sync_entry_ns": stamp,
                "sync_return_ns": stamp,
                "lock_acquired_ns": None,
                "directory_sync_return_ns": stamp,
            }
        )

    tail = [flush(0, -3 * 10**9)]
    if suffix != "no-outcomes":
        for first in range(0, count, 64):
            for i in range(first, min(first + 64, count)):
                row, (at, _cutoff) = rows[i], slots[i]
                tail.append(
                    line(
                        {
                            "event": "outcome",
                            "sequence": i,
                            "key": row["key"],
                            "batch": first // 64 + 1,
                            "dispatch_intent_ns": at - origin,
                            "transport_entry_ns": at - origin + 1,
                            "request_written_ns": at - origin + 2,
                            "completed_ns": at - origin + 3,
                            "refusal_ns": None,
                            "in_flight_at_release": 1,
                            "write_callbacks": 1,
                            "status": 200,
                            "outcome": "accepted",
                            "error": "",
                            "acknowledged_workflow_id": row["key"],
                        }
                    )
                )
            tail.append(flush(first // 64 + 1, 4 + first))
    closing = line(
        {"event": "closed", "count": count, "sha256": hashlib.sha256(b"".join(tail)).hexdigest()}
    )
    return b"".join([*head, *tail, *([] if suffix == "no-close" else [closing])]), seal


def evidence(registration, *, head=HEAD, job="qualification", status="PASS"):
    """Every member of a complete packet for one job, keyed by its path in the campaign folder."""
    selected = planning.screen(registration["j9a_rates"])["selected"]
    campaign = planning.plan(registration["campaign"], head, "42", job)
    sealed = planning.identity_precommit(registration, campaign, selected)
    raw = observe.encode(sealed)
    digest = overlay.sha(raw)
    recipe = planning.build_registration()
    files = {
        "identity-precommit.json": raw,
        "identity-precommit.sha256": f"{digest}  identity-precommit.json".encode() + bytes([10]),
        "image-build.json": {
            "recipe": recipe,
            "head": head,
            "inputs": dict(input_map()),
            "inputs_sha256": recipe["inputs_sha256"],
            "images": dict(BUILT),
            "targets": {
                role: {"target": role, "tag": f"{planning.REGISTRY}/j6-{role}:x", "ref": ref}
                for role, ref in BUILT.items()
            },
            "registry_manifests": {
                role: {
                    "media_type": OCI,
                    "manifest_sha256": ref.split("@")[1],
                    "config_digest": CONFIG_ID[role],
                    "layers": 1,
                    "os": "linux",
                    "architecture": "amd64",
                }
                for role, ref in BUILT.items()
            },
        },
        "image-inventory.json": {
            role: {
                "image": ref,
                "manifest": {"config": {"digest": CONFIG_ID[role]}},
                "config": {"config": {"Labels": {"org.opencontainers.image.revision": head}}},
            }
            for role, ref in BUILT.items()
        },
    }
    rows = []
    for pair in sealed["pairs"]:
        # Spelled out here so the fixture does not share the verifier's folder rule.
        folder = {
            "qualification": "qualification",
            "controls": f"controls/{pair['cell']}",
        }.get(job, f"outage-{pair['repeat']}")
        planned = pair["planned_sha256"]
        files[f"{folder}/equivalence.json"] = {
            "schema": "j6.equivalence.v1",
            "status": "PASS",
            "arms": {
                a["arm"]: {"arm": a["arm"], "execution_id": a["execution_id"]} for a in pair["arms"]
            },
            "post_run": {"workload_sha256": planned},
        }
        row = {"cell": pair["cell"], "repeat": pair["repeat"], "equivalence": "PASS"}
        for arm in pair["arms"]:
            summary = {"status": "PASS", "arm": arm["arm"], "plan_sha256": planned}
            where = f"{folder}/{arm['arm']}"
            sched = planning.schedule(campaign["campaign_id"], pair, arm, selected, ORIGIN_NS)
            journal, seal = sender_journal(pair, arm, sched)
            files[f"{where}/schedule.json"] = sched
            files[f"{where}/dispatch.jsonl"] = journal
            files[f"{where}/precommit-plan.json"] = {"workload_sha256": planned, "precommit": seal}
            files[f"{where}/arm.json"] = dict(summary)
            row[arm["arm"]] = summary
        rows.append(row)
    files["paired-summary.json"] = rows
    files["campaign.json"] = {
        **campaign,
        "registration": registration,
        "status": status,
        "run_attempt": 1,
        "artifact_name": f"j6-{job}-42-1",
        "identity_precommit_sha256": digest,
        "images": dict(BUILT),
        "cell_ledger": {
            a["execution_id"]: {"status": "PASS", **a, "cell": p["cell"]}
            for p in campaign["pairs"]
            for a in p["arms"]
        },
    }
    return files


def packet(tmp_path, registration, edit=None, **options):
    """Write the members, regenerate the index and archive them as the packager does."""
    files = evidence(registration, **options)
    if edit:
        edit(files)
    root = tmp_path / "evidence" / hosted.EVIDENCE / files["campaign.json"]["campaign_id"]
    for name, value in files.items():
        target = root / name
        target.parent.mkdir(parents=True, exist_ok=True)
        if isinstance(value, bytes):
            target.write_bytes(value)
        else:
            observe.write(target, value)
    destination = tmp_path / "packet.zip"
    hosted.package(tmp_path / "evidence", destination, root)
    return destination


def drop(*names):
    def edit(files):
        for name in names:
            del files[name]

    return edit


def amend(name, **fields):
    def edit(files):
        files[name] = {**files[name], **fields}

    return edit


def deep(name, *path, value):
    def edit(files):
        node = files[name]
        for step in path[:-1]:
            node = node[step]
        node[path[-1]] = value

    return edit


def journal_edit(where, header=None, seal=None, record=None, cut=None, **journal):
    """Rewrite one arm's sender journal and keep the plan record citing the journal's own seal."""

    def edit(files):
        raw = files[f"{where}/dispatch.jsonl"]
        head = json.loads(raw.splitlines()[0])
        sched = files[f"{where}/schedule.json"]
        if header:
            header(head)
        data, sealed = seal_journal(head, sched, seal, **journal)
        if cut:
            data = cut(data)
        files[f"{where}/dispatch.jsonl"] = data
        plan_record = {**files[f"{where}/precommit-plan.json"], "precommit": sealed}
        if record:
            record(plan_record)
        files[f"{where}/precommit-plan.json"] = plan_record

    return edit


KAFKA, PG = "qualification/kafka", "qualification/pg"


def sched_edit(where, mutate):
    """Change one arm's schedule and re-seal its journal so only the schedule is inconsistent."""

    def edit(files):
        sched = dict(files[f"{where}/schedule.json"])
        mutate(sched)
        files[f"{where}/schedule.json"] = sched
        journal_edit(
            where, header=lambda h: h.update(schedule_sha256=overlay.sha(observe.encode(sched)))
        )(files)

    return edit


def before_seal(**campaign_fields):
    def edit(files):
        for name in [*files]:
            if name.startswith("qualification/") or name.startswith(("identity-", "image-")):
                del files[name]
        campaign = files["campaign.json"]
        files["paired-summary.json"] = []
        files["campaign.json"] = {
            **campaign,
            "status": "FAIL",
            "stop": "J6 failed before the seal",
            "identity_precommit_sha256": None,
            "images": None,
            "cell_ledger": {
                k: {**v, "status": "UNPERFORMED"} for k, v in campaign["cell_ledger"].items()
            },
            **campaign_fields,
        }

    return edit


def test_evidence_packet(tmp_path, registration):
    campaign, summary = results.read_packet(packet(tmp_path, registration))
    assert campaign["job"] == "qualification" and len(summary) == 1
    controls = packet(tmp_path / "c", registration, job="controls")
    assert len(results.read_packet(controls)[1]) == 2
    outage = packet(tmp_path / "o", registration, job="outage-2")
    assert results.read_packet(outage)[0]["pairs"][0]["repeat"] == 2


def test_verifier_rejects_identity_mismatch(tmp_path, registration):
    forged = planning.identity_precommit(
        registration,
        planning.plan(registration["campaign"], HEAD, "42", "qualification"),
        planning.screen(registration["j9a_rates"])["selected"],
    )
    forged["formulas"]["version"] = "j6-identity-v0"

    def with_precommit(files):
        raw = observe.encode(forged)
        digest = overlay.sha(raw)
        files["identity-precommit.json"] = raw
        files["identity-precommit.sha256"] = f"{digest}  identity-precommit.json".encode() + bytes(
            [10]
        )
        files["campaign.json"] = {**files["campaign.json"], "identity_precommit_sha256": digest}

    with pytest.raises(ValueError, match="differs from the registered derivation"):
        results.read_packet(packet(tmp_path / "a", registration, with_precommit))

    def wrong_digest(files):
        for row in files["paired-summary.json"]:
            for arm in ALL_ARMS:
                row[arm] = {**row[arm], "plan_sha256": "1" * 64}

    with pytest.raises(ValueError, match="differs from the sealed planned digest"):
        results.read_packet(packet(tmp_path / "b", registration, wrong_digest))
    recorded = amend("campaign.json", identity_precommit_sha256="2" * 64)
    with pytest.raises(ValueError, match="identity precommit digest drift"):
        results.read_packet(packet(tmp_path / "e", registration, recorded))
    missing = drop("identity-precommit.json", "identity-precommit.sha256")
    with pytest.raises(ValueError, match="identity precommit is missing"):
        results.read_packet(packet(tmp_path / "c", registration, missing))
    tag_only = amend("campaign.json", images=BUILT | {"worker": "worker:latest"})
    with pytest.raises(ValueError, match="built image reference drift"):
        results.read_packet(packet(tmp_path / "d", registration, tag_only))


def test_verifier_binds_the_reviewed_head_and_registration_schema(tmp_path, registration):
    other = "b" * 40
    # Internally consistent packets for head B under a registration that reviewed head A.
    with pytest.raises(ValueError, match="packet head differs from the registered reviewed head"):
        results.read_packet(packet(tmp_path / "a", registration, head=other))
    # The same packets verify when the registration names head B.
    assert results.read_packet(packet(tmp_path / "b", registration | {"head": other}, head=other))
    # A precommit that names another head cannot ride on this campaign.
    forged = planning.identity_precommit(
        registration,
        planning.plan(registration["campaign"], other, "42", "qualification"),
        planning.screen(registration["j9a_rates"])["selected"],
    )

    def foreign_precommit(files):
        raw = observe.encode(forged)
        digest = overlay.sha(raw)
        files["identity-precommit.json"] = raw
        files["identity-precommit.sha256"] = f"{digest}  identity-precommit.json".encode() + bytes(
            [10]
        )
        files["campaign.json"] = {**files["campaign.json"], "identity_precommit_sha256": digest}

    with pytest.raises(ValueError, match="precommit head differs from the registered"):
        results.read_packet(packet(tmp_path / "c", registration, foreign_precommit))
    # The retired registration schema (pre-published images, no build recipe).
    retired = {k: v for k, v in registration.items() if k != "build"} | {"images": IMAGES}
    with pytest.raises(ValueError, match="must not pin pre-published images"):
        results.read_packet(packet(tmp_path / "d", retired))
    extra = registration | {"note": "unregistered"}
    with pytest.raises(ValueError, match="keys differ from the registered schema"):
        results.read_packet(packet(tmp_path / "e", extra))
    drifted = registration | {"build": {**registration["build"], "platform": "linux/arm64"}}
    with pytest.raises(ValueError, match="build recipe shape drift"):
        results.read_packet(packet(tmp_path / "f", drifted))


MISSING = [
    ("image-build.json", "is missing image-build.json"),
    ("image-inventory.json", "is missing image-inventory.json"),
    ("qualification/equivalence.json", "is missing qualification/equivalence.json"),
    ("qualification/kafka/schedule.json", "is missing qualification/kafka/schedule.json"),
    ("qualification/pg/schedule.json", "is missing qualification/pg/schedule.json"),
    ("qualification/kafka/precommit-plan.json", "precommit-plan.json"),
    ("qualification/pg/arm.json", "is missing qualification/pg/arm.json"),
    ("qualification/kafka/dispatch.jsonl", "is missing qualification/kafka/dispatch.jsonl"),
]


@pytest.mark.parametrize(("name", "message"), MISSING)
def test_pass_packet_requires_its_supporting_evidence(tmp_path, registration, name, message):
    with pytest.raises(ValueError, match=message):
        results.read_packet(packet(tmp_path, registration, drop(name)))


def altered(files, name, mutate):
    mutate(files[name])


MISMATCHED = {
    "recipe": (
        deep("image-build.json", "recipe", "platform", value="linux/arm64"),
        "image build record differs from the registration",
    ),
    "build head": (
        amend("image-build.json", head="b" * 40),
        "image build record differs from the registration",
    ),
    "input map": (
        deep("image-build.json", "inputs", "go.mod", value="0" * 64),
        "image build record differs from the registration",
    ),
    "input hash": (
        amend("image-build.json", inputs_sha256="0" * 64),
        "image build record differs from the registration",
    ),
    "built images": (
        amend("image-build.json", images=BUILT | {"worker": BUILT["runtime"]}),
        "built image reference drift",
    ),
    "target refs": (
        deep("image-build.json", "targets", "worker", "ref", value=BUILT["runtime"]),
        "image build record differs from the registration",
    ),
    "registry index": (
        deep("image-build.json", "registry_manifests", "runtime", "media_type", value=INDEX),
        "image inventory differs from the built runtime image",
    ),
    "registry digest": (
        deep("image-build.json", "registry_manifests", "worker", "manifest_sha256", value="0" * 64),
        "image inventory differs from the built worker image",
    ),
    "registry arch": (
        deep("image-build.json", "registry_manifests", "worker", "architecture", value="arm64"),
        "image inventory differs from the built worker image",
    ),
    "node image": (
        deep("image-inventory.json", "worker", "image", value=BUILT["runtime"]),
        "image inventory differs from the built worker image",
    ),
    "node image id": (
        deep("image-inventory.json", "runtime", "manifest", "config", "digest", value="x"),
        "image inventory differs from the built runtime image",
    ),
    "node revision": (
        deep(
            "image-inventory.json",
            "runtime",
            "config",
            "config",
            "Labels",
            "org.opencontainers.image.revision",
            value="b" * 40,
        ),
        "image inventory differs from the built runtime image",
    ),
    "campaign images": (
        amend(
            "campaign.json",
            images=BUILT | {"worker": f"{planning.REGISTRY}/j6-worker@sha256:{'f' * 64}"},
        ),
        "image build record differs from the registration",
    ),
    "artifact name": (
        amend("campaign.json", artifact_name="j6-qualification-43-1"),
        "artifact name differs from its run and job",
    ),
    "schedule seed": (
        sched_edit(KAFKA, lambda sched: sched.update(seed=1)),
        "arm schedule differs from the registered derivation",
    ),
    "schedule execution": (
        sched_edit(PG, lambda sched: sched.update(execution_id="j6-other")),
        "arm schedule differs from the registered derivation",
    ),
    "schedule campaign": (
        sched_edit(PG, lambda sched: sched.update(campaign="j6-other")),
        "arm schedule differs from the registered derivation",
    ),
    "schedule cap": (
        sched_edit(KAFKA, lambda sched: sched.update(cap=1)),
        "arm schedule differs from the registered derivation",
    ),
    "schedule stop at origin": (
        sched_edit(PG, lambda sched: sched.update(stop_ns=sched["origin_ns"])),
        "arm schedule differs from the registered derivation",
    ),
    "schedule rate": (
        sched_edit(PG, lambda sched: sched.update(rate="0.5")),
        "arm schedule differs from the registered derivation",
    ),
    "schedule origin float": (
        sched_edit(KAFKA, lambda sched: sched.update(origin_ns=float(ORIGIN_NS))),
        "arm schedule differs from the registered derivation",
    ),
    "equivalence schema": (
        deep("qualification/equivalence.json", "schema", value="j6.equivalence.v0"),
        "equivalence record has the wrong schema",
    ),
    "equivalence status": (
        deep("qualification/equivalence.json", "status", value="FAIL"),
        "equivalence record is not a PASS",
    ),
    "equivalence arm id": (
        deep("qualification/equivalence.json", "arms", "pg", "execution_id", value="j6-other"),
        "equivalence record names other arms",
    ),
    "equivalence arm missing": (
        lambda files: files["qualification/equivalence.json"]["arms"].pop("kafka"),
        "equivalence record names other arms",
    ),
    "journal truncated": (
        journal_edit(KAFKA, cut=lambda data: data[: data.index(b'"event":"precommit"') - 2]),
        "sender journal is incomplete",
    ),
    "journal torn": (
        journal_edit(PG, cut=lambda data: data[:-1]),
        "sender journal is incomplete",
    ),
    "inventory is JSON null": (
        lambda files: files.__setitem__("image-inventory.json", None),
        "image-inventory.json",
    ),
    "inventory is a list": (
        lambda files: files.__setitem__("image-inventory.json", []),
        "is not a JSON object: image-inventory.json",
    ),
    "build record is JSON null": (
        lambda files: files.__setitem__("image-build.json", None),
        "is not a JSON object: image-build.json",
    ),
    "journal intents empty": (
        journal_edit(KAFKA, intents=lambda built: [{} for _ in built]),
        "sender journal does not replay",
    ),
    "journal intent differs": (
        journal_edit(
            PG,
            intents=lambda built: [
                *built[:-1],
                {**built[-1], "at_ns": built[-1]["at_ns"] + 1},
            ],
        ),
        "sender journal does not replay",
    ),
    "journal cut at the seal": (
        journal_edit(KAFKA, suffix="seal-only"),
        "sender journal does not replay",
    ),
    "journal without outcomes": (
        journal_edit(PG, suffix="no-outcomes"),
        "sender journal does not replay",
    ),
    "journal without closing seal": (
        journal_edit(KAFKA, suffix="no-close"),
        "sender journal does not replay",
    ),
    "journal schedule digest": (
        journal_edit(KAFKA, header=lambda h: h.update(schedule_sha256="0" * 64)),
        "sender journal is not bound to its schedule",
    ),
    "journal execution": (
        journal_edit(PG, header=lambda h: h.update(execution_id="j6-other")),
        "sender journal is not bound to its schedule",
    ),
    "journal plan rows": (
        journal_edit(
            KAFKA,
            header=lambda h: h["plan"]["rows"][0].update(
                scheduled_ns=h["plan"]["rows"][0]["scheduled_ns"] + 1
            ),
        ),
        "sender journal plan differs from the sealed workload",
    ),
    "journal seal digest": (
        journal_edit(PG, seal=lambda seal: seal.update(sha256="0" * 64)),
        "sender journal precommit does not seal its plan",
    ),
    "journal seal count": (
        journal_edit(KAFKA, seal=lambda seal: seal.update(count=seal["count"] - 1)),
        "sender journal precommit does not seal its plan",
    ),
    "plan record precommit": (
        journal_edit(PG, record=lambda record: record["precommit"].update(sha256="1" * 64)),
        "plan record precommit differs from the retained journal",
    ),
    "plan record": (
        deep("qualification/kafka/precommit-plan.json", "workload_sha256", value="3" * 64),
        "arm evidence differs from its sealed identity",
    ),
    "arm summary": (
        deep("qualification/pg/arm.json", "status", value="CENSORED_DRAIN"),
        "arm evidence differs from its sealed identity",
    ),
    "equivalence": (
        deep("qualification/equivalence.json", "post_run", "workload_sha256", value="3" * 64),
        "pair equivalence record differs from the sealed digest",
    ),
    "summary pairs": (
        lambda files: files.__setitem__("paired-summary.json", []),
        "summary differs from the sealed pairs",
    ),
}


@pytest.mark.parametrize("case", MISMATCHED)
def test_pass_packet_cross_checks_registration_and_observed_values(tmp_path, registration, case):
    edit, message = MISMATCHED[case]
    with pytest.raises(ValueError, match=message):
        results.read_packet(packet(tmp_path, registration, edit))


def test_failed_packets_need_only_the_evidence_they_hold(tmp_path, registration):
    quiet = drop("image-build.json", "image-inventory.json")
    campaign, _ = results.read_packet(packet(tmp_path / "a", registration, quiet, status="FAIL"))
    assert campaign["status"] == "FAIL"
    # A setup failure after a good build leaves the build record alone, and that is readable.
    built = drop("image-inventory.json")
    campaign, _ = results.read_packet(packet(tmp_path / "b", registration, built, status="FAIL"))
    assert campaign["status"] == "FAIL"
    with pytest.raises(ValueError, match="is missing image-inventory.json"):
        results.read_packet(packet(tmp_path / "b2", registration, built))
    # The node inventory is written after the build record, so it cannot stand alone.
    inventory_only = drop("image-build.json")
    with pytest.raises(ValueError, match="inventory without its build record"):
        results.read_packet(packet(tmp_path / "b3", registration, inventory_only, status="FAIL"))
    wrong_roles = deep("image-inventory.json", "extra", value=dict(BUILT))
    with pytest.raises(ValueError, match="inventory roles differ"):
        results.read_packet(packet(tmp_path / "b4", registration, wrong_roles, status="FAIL"))
    # Each record that is present is still checked against the registration.
    stale = deep("image-build.json", "registry_manifests", "runtime", "architecture", value="arm64")
    with pytest.raises(ValueError, match="image inventory differs from the built runtime"):
        results.read_packet(
            packet(
                tmp_path / "b5",
                registration,
                lambda f: (drop("image-inventory.json")(f), stale(f)),
                status="FAIL",
            )
        )
    # A present but malformed member is not the missing optional one.
    for member in ("image-inventory.json", "image-build.json"):
        with pytest.raises(ValueError, match=f"is not a JSON object: {member}"):
            results.read_packet(
                packet(
                    tmp_path / f"n-{member}",
                    registration,
                    lambda files, member=member: files.__setitem__(member, None),
                    status="FAIL",
                )
            )
    with pytest.raises(ValueError, match="image build record differs"):
        results.read_packet(
            packet(
                tmp_path / "c",
                registration,
                deep("image-build.json", "recipe", "platform", value="x"),
                status="FAIL",
            )
        )


def test_failed_before_seal_form(tmp_path, registration):
    campaign, summary = results.read_packet(packet(tmp_path / "a", registration, before_seal()))
    assert campaign["identity_precommit_sha256"] is None and summary == []
    report = results.results([(campaign, summary)])
    assert report["invalid_or_unperformed"]["qualification"] == "J6 failed before the seal"
    refused = {
        "claims PASS": before_seal(status="PASS"),
        "reports pairs": lambda files: (
            before_seal()(files),
            files.__setitem__("paired-summary.json", [{"cell": "qualification"}]),
        ),
        "performed arm": lambda files: (
            before_seal()(files),
            files.__setitem__(
                "campaign.json",
                {
                    **files["campaign.json"],
                    "cell_ledger": {
                        k: {**v, "status": "PASS"}
                        for k, v in files["campaign.json"]["cell_ledger"].items()
                    },
                },
            ),
        ),
        "wrong identity": before_seal(run_id="43", artifact_name="j6-qualification-43-1"),
        "wrong pairs": lambda files: (
            before_seal()(files),
            files.__setitem__(
                "campaign.json",
                {
                    **files["campaign.json"],
                    "pairs": [{**files["campaign.json"]["pairs"][0], "seed": 1}],
                },
            ),
        ),
        "holds a seal": lambda files: (
            before_seal()(files),
            files.__setitem__("identity-precommit.json", b"{}"),
        ),
        "holds an image record": lambda files: (
            before_seal()(files),
            files.__setitem__("image-build.json", {}),
        ),
    }
    for number, (label, edit) in enumerate(refused.items()):
        with pytest.raises(ValueError, match="failed-before-seal record"):
            results.read_packet(packet(tmp_path / f"r{number}", registration, edit))
        assert label


def test_cap_stop_packet_keeps_its_seal_and_reads_back(tmp_path, monkeypatch, registration):
    cap = 150_000
    monkeypatch.setattr(hosted, "PACKET_CAP", cap)
    monkeypatch.setattr(results, "PACKET_CAP", cap)

    def oversized(files):
        stream = b"".join(
            hashlib.sha256(bytes([i % 251, i // 251])).digest() for i in range(12_000)
        )
        files["samples.bin"] = stream

    with pytest.raises(ValueError, match="compressed evidence budget stop"):
        packet(tmp_path, registration, oversized)
    destination = tmp_path / "packet.zip"
    assert destination.stat().st_size <= cap
    with zipfile.ZipFile(destination) as archive:
        members = {name.rsplit("/", 1)[-1] for name in archive.namelist()}
    assert {"identity-precommit.json", "identity-precommit.sha256", "image-build.json"} <= members
    assert "samples.bin" not in members and "packet-stop.json" in members
    campaign, summary = results.read_packet(destination)
    assert campaign["status"] == "FAIL" and summary == []
    assert campaign["stop"] == "J6 compressed evidence budget stop"
    report = results.results([(campaign, summary)])
    assert report["invalid_or_unperformed"]["qualification"] == campaign["stop"]
    # A packet that never sealed has no identity members to keep and still reads back.
    unsealed = packet(tmp_path / "u", registration, before_seal())
    assert results.read_packet(unsealed)[0]["identity_precommit_sha256"] is None


def test_compressed_packet_cap(tmp_path, monkeypatch):
    monkeypatch.setattr(hosted, "PACKET_CAP", 1000)
    evidence = tmp_path / "evidence"
    root = evidence / hosted.EVIDENCE / "j6-offline"
    root.mkdir(parents=True)
    for name in ("campaign.json", "cleanup.json", "paired-summary.json"):
        observe.write(root / name, {})
    (root / "samples.json").write_bytes(bytes(range(256)) * 100)
    with pytest.raises(ValueError, match="compressed evidence budget stop"):
        hosted.package(evidence, tmp_path / "packet.zip", root)


def test_workflow_tooling_has_no_fixture_commands():
    wf = (Path(__file__).resolve().parents[1] / ".github/workflows/j6.yml").read_text(
        encoding="utf-8"
    )
    tooling, rest = wf.split("  build-smoke:", 1)
    smoke_job, hosted_job = rest.split("  hosted:", 1)
    assert "github.event_name == 'pull_request'" in tooling
    assert "scripts/j6_plan.py dry-run" in tooling
    assert "scripts/j6_hosted.py" not in tooling and "docker " not in tooling
    assert (
        "github.run_attempt == 1" in hosted_job
        and "github.workflow_sha == inputs.reviewed_head" in hosted_job
    )
    assert "max-parallel: 1" in hosted_job and "fail-fast: true" in hosted_job
    # The image-route smoke is out of campaign: PR or tooling only, bounded, no hosted job.
    assert "github.event_name == 'pull_request' || inputs.mode == 'tooling'" in smoke_job
    assert f"timeout-minutes: {smoke.JOB_CAP_SECONDS // 60}" in smoke_job
    assert "scripts/j6_smoke.py" in smoke_job
    assert "j6_hosted.py" not in smoke_job and "matrix" not in smoke_job
    assert "workflow_dispatch'" not in smoke_job.split("steps:")[0].replace(
        "inputs.mode == 'tooling'", ""
    )


def test_registration_carries_a_build_recipe_not_prepublished_images(registration):
    assert admit(registration)["selected"]["outage"] == 150
    with pytest.raises(ValueError, match="must not pin pre-published images"):
        admit(registration | {"images": IMAGES})
    with pytest.raises(ValueError, match="must not pin pre-published images"):
        admit({k: v for k, v in registration.items() if k != "build"} | {"images": IMAGES})


def test_build_recipe_and_inputs_are_pinned(registration):
    for field, value, message in (
        ("inputs_sha256", "0" * 64, "build recipe or input hash mismatch"),
        ("platform", "linux/arm64", "build recipe shape drift"),
    ):
        registration["build"][field] = value
        with pytest.raises(ValueError, match=message):
            admit(registration)
        registration["build"] = planning.build_registration()
    inputs = planning.build_inputs()
    assert {"deploy/j6/Dockerfile", "go.mod", "go.sum", "requirements-worker.txt"} <= set(inputs)
    assert any(name.startswith("cmd/j6-witness/") for name in inputs)
    assert any(name.startswith("python/workers/") for name in inputs)
    assert planning.build_registration()["targets"] == {"runtime": "runtime", "worker": "worker"}


def test_built_images_are_job_local_digests_only():
    assert planning.built_images(BUILT) == BUILT
    for bad in (
        BUILT | {"worker": "localhost:5001/j6-worker:candidate"},
        BUILT | {"worker": f"registry.example/j6/worker@sha256:{'c' * 64}"},
        BUILT | {"worker": BUILT["runtime"]},
        {"runtime": BUILT["runtime"]},
    ):
        with pytest.raises(ValueError, match="built image reference drift"):
            planning.built_images(bad)


def fake_registry(*, kind=OCI, architecture="amd64", head=HEAD):
    """Manifests and config blobs as a job-local registry would serve them, keyed by repository."""
    served = {}
    for role in ("runtime", "worker"):
        config = observe.encode(
            {
                "os": "linux",
                "architecture": architecture,
                "config": {"Labels": {"org.opencontainers.image.revision": head}},
                "role": role,
            }
        )
        if kind == INDEX:
            manifest = {"schemaVersion": 2, "mediaType": kind, "manifests": [{"digest": "x"}]}
        else:
            manifest = {
                "schemaVersion": 2,
                "mediaType": kind,
                "config": {"digest": "sha256:" + overlay.sha(config), "size": len(config)},
                "layers": [{"digest": "sha256:" + "9" * 64, "size": 1}],
            }
        raw = observe.encode(manifest)
        served[f"j6-{role}"] = {"manifest": raw, "config": config, "kind": kind}
    return served


def build_fake(monkeypatch, commands, *, served=None, current=HEAD):
    served = served or fake_registry()

    def fake(*args, **kwargs):
        commands.append((args, kwargs))
        if args[:2] == ("docker", "inspect"):
            name = args[-1].split("/")[1].split(":")[0]
            return (
                f'["localhost:5001/{name}@sha256:{overlay.sha(served[name]["manifest"])}"]'.encode()
            )
        if args[:2] == ("docker", "version"):
            return b'{"Server": {"Version": "28.0.4"}}'
        return b""

    def fetch(name, kind, digest):
        entry = served[name]
        return (entry["manifest"], entry["kind"]) if kind == "manifests" else (entry["config"], "")

    def git(*args):
        return (current if args == ("rev-parse", "HEAD") else "tree").encode() + bytes([10])

    monkeypatch.setattr(cluster_module, "command", fake)
    monkeypatch.setattr(cluster_module, "registry_fetch", fetch)
    monkeypatch.setattr(cluster_module, "git", git)
    monkeypatch.setattr(cluster_module, "has_git", lambda: True)
    return served


def test_build_runs_before_setup_and_records_digests(monkeypatch, tmp_path):
    cluster = cluster_module.Cluster(tmp_path, "42")
    commands = []
    served = build_fake(monkeypatch, commands)
    images, record = cluster.build(HEAD, planning.build_registration())
    assert images == {
        role: f"localhost:5001/j6-{role}@sha256:{overlay.sha(served[f'j6-{role}']['manifest'])}"
        for role in BUILT
    }
    assert record["images"] == images and record["head"] == HEAD
    assert record["inputs_sha256"] == planning.build_registration()["inputs_sha256"]
    assert record["inputs"] == input_map() and record["tree"] == "tree"
    assert {r: m["media_type"] for r, m in record["registry_manifests"].items()} == {
        "runtime": OCI,
        "worker": OCI,
    }
    assert cluster.registry_started and cluster.registry == "j6-42-registry"
    argv = [args for args, _ in commands]
    assert argv[0][:3] == ("docker", "run", "-d") and "127.0.0.1:5001:5000" in argv[0]
    builds = [(a, k) for a, k in commands if a[:2] == ("docker", "build")]
    assert [a[a.index("--target") + 1] for a, _ in builds] == ["runtime", "worker"]
    for build, kwargs in builds:
        assert "--provenance=false" in build and "--platform=linux/amd64" in build
        assert build[build.index("--build-arg") + 1] == f"REVISION={HEAD}"
        assert build[build.index("-f") + 1] == "deploy/j6/Dockerfile"
        assert kwargs["cwd"] == tmp_path / "context", "J6 built outside the staged context"
    pushes = [a for a in argv if a[:2] == ("docker", "push")]
    assert len(pushes) == 2 and argv.index(pushes[0]) > argv.index(builds[0][0])
    with pytest.raises(ValueError, match="build recipe or input hash drift"):
        cluster.build(HEAD, {**planning.build_registration(), "inputs_sha256": "0" * 64})


def test_build_context_is_the_hashed_committed_bytes(monkeypatch, tmp_path):
    cluster = cluster_module.Cluster(tmp_path, "42")
    build_fake(monkeypatch, [])
    cluster.build(HEAD, planning.build_registration())
    on_disk = {
        p.relative_to(tmp_path / "context").as_posix(): overlay.sha(p.read_bytes())
        for p in (tmp_path / "context").rglob("*")
        if p.is_file()
    }
    assert on_disk == input_map(), "J6 built something other than what it hashed"
    # A staging that differs from the registered hash stops before any container starts.
    other = cluster_module.Cluster(tmp_path / "other", "43")
    (tmp_path / "other").mkdir()
    monkeypatch.setattr(cluster_module, "stage_context", lambda _dest: {"go.mod": "0" * 64})
    with pytest.raises(ValueError, match="staged build context differs"):
        other.build(HEAD, planning.build_registration())
    assert not other.registry_started


def test_build_refuses_a_checkout_that_is_not_the_reviewed_head(monkeypatch, tmp_path):
    cluster = cluster_module.Cluster(tmp_path, "42")
    commands = []
    build_fake(monkeypatch, commands, current="b" * 40)
    with pytest.raises(ValueError, match="not the reviewed head"):
        cluster.build(HEAD, planning.build_registration())
    assert not cluster.registry_started and not commands


@pytest.mark.parametrize(
    ("options", "message"),
    [
        ({"kind": INDEX}, "not a single-platform image manifest"),
        ({"kind": "application/vnd.oci.artifact.manifest.v1+json"}, "single-platform"),
        ({"architecture": "arm64"}, "not linux/amd64"),
    ],
)
def test_build_requires_a_single_platform_manifest(monkeypatch, tmp_path, options, message):
    cluster = cluster_module.Cluster(tmp_path, "42")
    build_fake(monkeypatch, [], served=fake_registry(**options))
    with pytest.raises(ValueError, match=message):
        cluster.build(HEAD, planning.build_registration())


def test_platform_manifest_binds_the_reference_digest():
    served = fake_registry()

    def fetch(name, kind, _digest):
        entry = served[name]
        return (entry["manifest"], entry["kind"]) if kind == "manifests" else (entry["config"], "")

    ref = f"localhost:5001/j6-runtime@sha256:{overlay.sha(served['j6-runtime']['manifest'])}"
    seen = cluster_module.platform_manifest(fetch, ref)
    assert seen["media_type"] == OCI and seen["architecture"] == "amd64"
    with pytest.raises(ValueError, match="differs from its digest reference"):
        cluster_module.platform_manifest(fetch, f"localhost:5001/j6-runtime@sha256:{'0' * 64}")
    swapped = dict(served)
    swapped["j6-runtime"] = served["j6-runtime"] | {"config": b"{}"}

    def tampered(name, kind, digest):
        entry = swapped[name]
        return (entry["manifest"], entry["kind"]) if kind == "manifests" else (entry["config"], "")

    with pytest.raises(ValueError, match="image config differs from its digest"):
        cluster_module.platform_manifest(tampered, ref)


def tracked_tree(tmp_path, *, crlf):
    root = tmp_path / "tree"
    files = {
        "deploy/j6/Dockerfile": "FROM scratch\nCOPY go.mod ./\n",
        ".dockerignore": ".git\ntests\n",
        "go.mod": "module example\n\ngo 1.27\n",
        "go.sum": "",
        "requirements-worker.txt": "psycopg==3.2\n",
        "cmd/a/main.go": "package main\n",
        "internal/b/b.go": "package b\n",
        "migrations/000001.sql": "SELECT 1;\n",
        "python/workers/j6.py": "VALUE = 1\n",
    }
    for name, text in files.items():
        (root / name).parent.mkdir(parents=True, exist_ok=True)
        (root / name).write_bytes(text.encode())
    run = [
        "git",
        "-c",
        "core.autocrlf=false",
        "-c",
        "user.name=t",
        "-c",
        "user.email=t@example.test",
    ]
    for args in (["init", "-q"], ["add", "-A"], ["commit", "-q", "-m", "x", "--no-gpg-sign"]):
        subprocess.run([*run, *args], cwd=root, check=True, capture_output=True)
    lf = {name: overlay.sha(text.encode()) for name, text in sorted(files.items())}
    if crlf:
        for name, text in files.items():
            (root / name).write_bytes(text.replace("\n", "\r\n").encode())
    return root, lf, files


def test_build_input_hash_is_independent_of_checkout_line_endings(monkeypatch, tmp_path):
    root, lf, files = tracked_tree(tmp_path, crlf=True)
    monkeypatch.setattr(planning, "ROOT", root)
    assert planning.has_git()
    assert planning.build_inputs() == lf, "J6 build input hash depends on the checkout"
    registered = planning.build_registration()["inputs_sha256"]
    assert registered == overlay.sha(overlay.encode(lf))
    # A checkout with uncommitted or stray files does not change what is registered or built.
    (root / "cmd/a/stray.go").write_text("package stray\n")
    (root / "go.mod").write_bytes(b"module changed\n")
    assert planning.build_registration()["inputs_sha256"] == registered
    staged = planning.stage_context(tmp_path / "ctx")
    assert staged == lf and (tmp_path / "ctx/go.mod").read_bytes() == files["go.mod"].encode()
    assert not (tmp_path / "ctx/cmd/a/stray.go").exists()


def test_exported_tree_without_git_hashes_the_same_bytes(monkeypatch, tmp_path):
    root, lf, files = tracked_tree(tmp_path, crlf=False)
    exported = tmp_path / "export"
    shutil.copytree(root, exported, ignore=shutil.ignore_patterns(".git"))
    (exported / "python/__pycache__").mkdir()
    (exported / "python/__pycache__/j6.cpython-312.pyc").write_bytes(b"cache")
    monkeypatch.setattr(planning, "ROOT", exported)
    assert not planning.has_git()
    assert planning.build_inputs() == lf
    assert planning.stage_context(tmp_path / "ctx") == lf
    monkeypatch.setattr(planning, "ROOT", root)
    assert planning.build_registration() == {
        **planning.BUILD,
        "inputs_sha256": overlay.sha(overlay.encode(lf)),
    }
    missing = tmp_path / "missing"
    shutil.copytree(exported, missing)
    (missing / "go.sum").unlink()
    monkeypatch.setattr(planning, "ROOT", missing)
    with pytest.raises(ValueError, match="build input is missing: go.sum"):
        planning.build_inputs()
    subprocess.run(["git", "rm", "-q", "go.sum"], cwd=root, check=True, capture_output=True)
    subprocess.run(
        ["git", "-c", "user.name=t", "-c", "user.email=t@example.test", "commit", "-q", "-m", "y"],
        cwd=root,
        check=True,
        capture_output=True,
    )
    monkeypatch.setattr(planning, "ROOT", root)
    with pytest.raises(ValueError, match="build input is missing: go.sum"):
        planning.build_inputs()


def test_registration_schema_is_shared_with_the_offline_verifier(registration):
    assert planning.check_registration(registration)["selected"]["outage"] == 150
    bad = {
        "images": registration | {"images": IMAGES},
        "keys": {k: v for k, v in registration.items() if k != "pins"},
        "head": registration | {"head": "A" * 40},
        "campaign": registration | {"campaign": "other"},
        "review": registration | {"review": " "},
        "build": registration | {"build": {**registration["build"], "registry": "example"}},
        "build hash": registration | {"build": {**registration["build"], "inputs_sha256": "z"}},
        "pins": registration | {"pins": {**registration["pins"], "extra": "0" * 64}},
        "pin value": registration | {"pins": {**registration["pins"], "harness_sha256": "q"}},
        "rates": registration | {"j9a_rates": registration["j9a_rates"][:2]},
    }
    for label, value in bad.items():
        with pytest.raises(ValueError, match="J6"):
            planning.check_registration(value)
        assert label
    with pytest.raises(ValueError, match="registration"):
        admit(registration | {"build": {**registration["build"], "targets": {}}})


def test_smoke_asserts_single_platform_images_pulled_by_digest(registration):
    files = evidence(registration)
    build, inventory = files["image-build.json"], files["image-inventory.json"]
    rows = smoke.check(BUILT, build, inventory)
    assert rows["runtime"]["image_id"] == CONFIG_ID["runtime"]
    assert rows["worker"]["registry_media_type"] == OCI
    broken = [
        (deep("image-build.json", "registry_manifests", "runtime", "media_type", value=INDEX)),
        (deep("image-build.json", "registry_manifests", "worker", "architecture", value="arm64")),
        (deep("image-inventory.json", "worker", "image", value=BUILT["runtime"])),
        (deep("image-inventory.json", "runtime", "manifest", "config", "digest", value="x")),
    ]
    for edit in broken:
        mutated = json.loads(
            json.dumps({k: files[k] for k in ("image-build.json", "image-inventory.json")})
        )
        edit(mutated)
        with pytest.raises(ValueError, match="smoke image check failed"):
            smoke.check(BUILT, mutated["image-build.json"], mutated["image-inventory.json"])
    with pytest.raises(ValueError, match="exactly two images"):
        smoke.check({"runtime": BUILT["runtime"]}, build, inventory)


def test_teardown_removes_the_job_local_registry(monkeypatch, tmp_path):
    cluster = cluster_module.Cluster(tmp_path, "42")
    cluster.registry_started = True
    present = {"j6-42-registry"}
    removed = []

    def fake(*args, **_kwargs):
        if args[:3] == ("docker", "ps", "-a"):
            return ("".join(f"{name}" + chr(10) for name in sorted(present))).encode()
        if args[:3] == ("docker", "rm", "-fv"):
            removed.append(args[-1])
            present.discard(args[-1])
        return b""

    monkeypatch.setattr(cluster_module, "command", fake)
    result = cluster.teardown()
    assert removed == ["j6-42-registry"] and result["verified"] and not result["containers"]
    present.add("j6-42-registry")
    monkeypatch.setattr(cluster, "remove_registry", lambda: None)
    assert cluster.teardown()["containers"] == ["j6-42-registry"], "J6 hid a retained registry"


def pair_fixture():
    return {
        "workload_id": "ae3285b4c77fee494f9422ed0eb1c585",
        "seed": 1461273306,
        "namespace": "j6-ae3285b4c77fee494f9422ed0eb1c585",
    }


def test_planned_rows_match_the_j2_pure_plan_bytes():
    # Digests of the Go dur053.Plan rows (arm pure) captured with the same inputs.
    golden = {
        "2.00": "515db091554171d7a6210e4cabb412bee6e9b4445b2ba347bb0bbe6ba29d6f0f",
        "1.25": "e9c37c415a06fbc8f2402a7c347554f3747db67045d27f88d1b9ce1122e59854",
        "0.75": "85a3753a893f956b59cc570212e2ee11cd205cc993c76b4c2ecc66fda1fb9952",
    }
    for rate, digest in golden.items():
        rows = planning.planned_rows(pair_fixture(), 300, rate)
        assert observe.comparable_plan(rows) == digest, (
            f"J6 planned rows differ from the Go plan at {rate}"
        )
        assert overlay.sha(overlay.encode(rows)) == digest


def test_identity_is_a_function_of_prefix_run_and_head(registration):
    grid = planning.screen(registration["j9a_rates"])["selected"]

    def sealed(head=HEAD, run="42", job="controls", prefix="j6-offline"):
        campaign = planning.plan(prefix, head, run, job)
        return planning.identity_precommit(registration | {"campaign": prefix}, campaign, grid)

    first = sealed()
    assert first == sealed() and planning.check_precommit(first, registration)
    assert first["pairs"][1]["cell"] == "kill-at-ack" and first["pairs"][1]["count"] == 300
    assert first["pairs"][0]["count"] == 420 and len(first["pairs"][0]["planned_sha256"]) == 64
    for other in (sealed(run="43"), sealed(head="b" * 40), sealed(prefix="j6-other")):
        assert other["pairs"][0]["workload_id"] != first["pairs"][0]["workload_id"]
        assert other["pairs"][0]["planned_sha256"] != first["pairs"][0]["planned_sha256"]
    with pytest.raises(ValueError, match="differs from the registered derivation"):
        planning.check_precommit(first | {"run_id": "43"}, registration)


def job_fixture(monkeypatch, tmp_path, registration):
    monkeypatch.setenv("J6_STARTED", str(int(time.time())))

    class Cluster:
        def __init__(self, *_args):
            self.events = []

        namespace = None

        def build(self, head, recipe):
            self.events.append("build")
            raise RuntimeError("stop at build")

        def teardown(self):
            self.events.append("teardown")
            return {"verified": True, "errors": [], "containers": [], "volumes": []}

    monkeypatch.setattr(hosted, "Cluster", Cluster)
    campaign = planning.plan(registration["campaign"], HEAD, "42", "qualification")
    args = SimpleNamespace(output=tmp_path / "out", scratch=tmp_path / "scratch")
    selected = planning.screen(registration["j9a_rates"])
    return hosted.Job(args, registration, selected, campaign, None), campaign


def test_precommit_is_sealed_and_hashed_before_the_first_build_or_offer(
    monkeypatch, tmp_path, registration
):
    job, campaign = job_fixture(monkeypatch, tmp_path, registration)
    seen = []

    def build(head, recipe):
        raw = (job.path / "identity-precommit.json").read_bytes()
        seen.append(raw)
        sidecar = (job.path / "identity-precommit.sha256").read_bytes()
        assert sidecar == f"{overlay.sha(raw)}  identity-precommit.json".encode() + bytes([10])
        assert job.identity["sha256"] == overlay.sha(raw)
        raise RuntimeError("stop at build")

    job.cluster.build = build
    with pytest.raises(RuntimeError, match="stop at build"):
        job.run()
    assert len(seen) == 1
    assert (
        planning.check_precommit(json.loads(seen[0]), registration)["campaign_id"]
        == (campaign["campaign_id"])
    )
    run = inspect.getsource(hosted.Job.run)
    assert run.index("self.seal_identity()") < run.index("cluster.build(")
    assert run.index("cluster.build(") < run.index("cluster.setup(")
    arm = inspect.getsource(hosted.Job.episode)
    assert arm.index("self.check_identity(") < arm.index("subprocess.Popen(")
    assert arm.index("subprocess.Popen(") < arm.index("self.check_plan(")


def test_run_arm_cannot_offer_without_a_sealed_precommit(monkeypatch, tmp_path, registration):
    job, campaign = job_fixture(monkeypatch, tmp_path, registration)
    pair = campaign["pairs"][0]
    arm = pair["arms"][0]
    sched = planning.schedule(campaign["campaign_id"], pair, arm, job.grid, 1)
    with pytest.raises(ValueError, match="not sealed before the offer"):
        job.check_identity(pair, arm, sched)
    job.seal_identity()
    job.check_identity(pair, arm, sched)
    planned = planning.planned_rows(pair, sched["count"], sched["rate"])
    job.check_plan(pair, planned)
    with pytest.raises(ValueError, match="sender plan differs"):
        job.check_plan(pair, [planned[0] | {"scheduled_ns": 1}, *planned[1:]])
    with pytest.raises(ValueError, match="differs from the sealed identity"):
        job.check_identity(pair, pair["arms"][1], sched)
    with pytest.raises(ValueError, match="differs from the sealed identity"):
        job.check_identity(pair, arm, sched | {"seed": sched["seed"] + 1})
    (job.path / "identity-precommit.json").write_bytes(
        (job.path / "identity-precommit.json").read_bytes() + b" "
    )
    with pytest.raises(ValueError, match="changed after sealing"):
        job.check_identity(pair, arm, sched)


def finish(job, monkeypatch, error):
    """Finalize and package as `main` does, with the checkout's git history stubbed."""
    monkeypatch.setattr(hosted, "command", lambda *_args, **_kwargs: b"f" * 40 + bytes([10]))
    job.finalize(error)
    archive = job.args.output.parent / "j6.zip"
    hosted.package(job.args.output, archive, job.path)
    return archive


def failing_setup(monkeypatch, tmp_path, registration, reason):
    """A job whose build succeeds and whose node setup then fails, run through `Job.run`."""
    job, campaign = job_fixture(monkeypatch, tmp_path, registration)
    record = evidence(registration)["image-build.json"]
    job.cluster.build = lambda head, recipe: (dict(BUILT), record)

    def setup(images, head):
        raise RuntimeError(reason)

    job.cluster.setup = setup
    with pytest.raises(RuntimeError, match=reason):
        job.run()
    assert [p.name for p in job.path.iterdir() if p.name.startswith("image-")] == [
        "image-build.json"
    ]
    return job


def test_setup_failure_after_a_build_reads_back_as_a_failed_packet(
    monkeypatch, tmp_path, registration
):
    reason = "J6 kind node creation failed"
    job = failing_setup(monkeypatch, tmp_path / "a", registration, reason)
    campaign, summary = results.read_packet(finish(job, monkeypatch, ValueError(reason)))
    assert campaign["status"] == "FAIL" and campaign["stop"] == reason and summary == []
    assert campaign["images"] == BUILT
    report = results.results([(campaign, summary)])
    assert report["invalid_or_unperformed"]["qualification"] == reason
    # The same failure whose packet then exceeds the byte cap keeps its build record.
    cap = 150_000
    monkeypatch.setattr(hosted, "PACKET_CAP", cap)
    monkeypatch.setattr(results, "PACKET_CAP", cap)
    job = failing_setup(monkeypatch, tmp_path / "b", registration, reason)
    stream = b"".join(hashlib.sha256(bytes([i % 251, i // 251])).digest() for i in range(12_000))
    (job.path / "samples.bin").write_bytes(stream)
    with pytest.raises(ValueError, match="compressed evidence budget stop"):
        finish(job, monkeypatch, ValueError(reason))
    campaign, summary = results.read_packet(tmp_path / "b" / "j6.zip")
    assert campaign["status"] == "FAIL" and summary == []
    assert campaign["stop"] == "J6 compressed evidence budget stop"
    assert campaign["earlier_stop"] == reason
    assert (
        results.results([(campaign, summary)])["invalid_or_unperformed"]["qualification"]
        == (campaign["stop"])
    )


@pytest.mark.parametrize("point", ["sidecar-write", "json-publish"])
def test_interrupted_seal_publication_leaves_no_partial_seal(
    monkeypatch, tmp_path, registration, point
):
    job, _ = job_fixture(monkeypatch, tmp_path, registration)
    armed = {"on": True}
    real_write, real_replace = Path.write_bytes, hosted.os.replace

    def write_bytes(self, data):
        if armed["on"] and self.name == "identity-precommit.sha256.partial":
            raise InterruptedError("J6 runner signaled its stop")
        return real_write(self, data)

    def replace(source, target):
        if armed["on"] and Path(target).name == "identity-precommit.json":
            raise InterruptedError("J6 runner signaled its stop")
        return real_replace(source, target)

    if point == "sidecar-write":
        monkeypatch.setattr(Path, "write_bytes", write_bytes)
    else:
        monkeypatch.setattr(hosted.os, "replace", replace)
    with pytest.raises(InterruptedError):
        job.run()
    armed["on"] = False
    assert job.identity is None
    left = sorted(p.name for p in job.path.glob("identity-precommit.*"))
    assert (
        left
        == {
            "sidecar-write": ["identity-precommit.json.partial"],
            "json-publish": ["identity-precommit.json.partial", "identity-precommit.sha256"],
        }[point]
    ), "the interruption left a different partial state than the one under test"
    assert not (job.path / "identity-precommit.json").exists()
    archive = finish(job, monkeypatch, InterruptedError("J6 runner signaled its stop"))
    assert not list(job.path.glob("identity-precommit.*"))
    campaign, summary = results.read_packet(archive)
    assert campaign["identity_precommit_sha256"] is None and summary == []
    assert campaign["status"] == "FAIL" and campaign["stop"] == "J6 runner signaled its stop"
    assert job.cluster.events == ["teardown"]


def smoke_run(monkeypatch, tmp_path, *, build=None, teardown=None, work_seconds=None, setup=None):
    """Run `j6_smoke.main` with a fake cluster and report what it did."""
    seen = {"teardown": 0}

    class FakeCluster:
        images = {}
        setup_diagnostics = None
        # The real step recorder, so the post-setup steps are recorded as a hosted run records them.
        step = cluster_module.Cluster.step

        def __init__(self, *_args):
            seen["cluster"] = self
            self.setup_steps = []

        def build(self, head, recipe):
            return build()

        def reset_namespace(self):
            seen.setdefault("order", []).append("reset-namespace")
            return {}

        def database(self, inventory, witness_password):
            seen.setdefault("order", []).append("database")
            seen.setdefault("databases", []).append((inventory, witness_password))
            return {"database_oid": str(16384 + len(seen["databases"]))}

        def broker(self, execution, group_password):
            seen.setdefault("order", []).append("broker")
            seen.setdefault("brokers", []).append((execution, group_password))
            return "172.18.255.253", None

        def setup(self, images, head):
            return setup(self, images, head) if setup else None

        def teardown(self):
            seen["teardown"] += 1
            return teardown() if teardown else {"verified": True, "errors": []}

    monkeypatch.setattr(smoke, "Cluster", FakeCluster)
    monkeypatch.setattr(
        smoke,
        "subprocess",
        SimpleNamespace(run=lambda *_a, **_k: SimpleNamespace(stdout="f" * 40 + chr(10))),
    )
    output = tmp_path / "out" / "smoke.json"
    argv = ["--scratch", str(tmp_path / "scratch"), "--output", str(output)]
    if work_seconds is not None:
        argv += ["--work-seconds", str(work_seconds)]
    code = smoke.main(argv)
    return code, seen, json.loads(output.read_bytes()), tmp_path / "scratch"


def interrupted_build(exc):
    def build():
        raise exc

    return build


@pytest.mark.parametrize("exc", [KeyboardInterrupt(), SystemExit(2), RuntimeError("docker died")])
def test_smoke_tears_down_and_reports_after_any_stop_during_the_build(monkeypatch, tmp_path, exc):
    code, seen, report, scratch = smoke_run(monkeypatch, tmp_path, build=interrupted_build(exc))
    assert code == 1 and seen["teardown"] == 1 and not scratch.exists()
    assert report["status"] == "FAIL" and report["cleanup"]["verified"]
    assert report["error"].startswith(type(exc).__name__)
    assert report["campaign_ledger"] == "not counted"


@pytest.mark.parametrize("name", ["SIGINT", "SIGTERM"])
def test_smoke_signals_stop_the_work_and_still_clean_up(monkeypatch, tmp_path, name):
    before = signal.getsignal(signal.SIGTERM), signal.getsignal(signal.SIGINT)
    code, seen, report, _ = smoke_run(
        monkeypatch, tmp_path, build=lambda: signal.raise_signal(getattr(signal, name))
    )
    assert code == 1 and seen["teardown"] == 1 and report["status"] == "FAIL"
    assert report["error"] == f"SmokeStop: J6 smoke stopped by {name}"
    assert (signal.getsignal(signal.SIGTERM), signal.getsignal(signal.SIGINT)) == before


def test_smoke_report_survives_a_failing_or_unverified_teardown(monkeypatch, tmp_path):
    def raising():
        raise OSError("kind delete failed")

    code, seen, report, _ = smoke_run(
        monkeypatch, tmp_path / "a", build=interrupted_build(KeyboardInterrupt()), teardown=raising
    )
    assert code == 1 and seen["teardown"] == 1 and report["status"] == "FAIL"
    assert report["cleanup"]["verified"] is False
    assert "kind delete failed" in report["cleanup"]["errors"][0]
    code, _, report, _ = smoke_run(
        monkeypatch,
        tmp_path / "b",
        build=interrupted_build(KeyboardInterrupt()),
        teardown=lambda: {"verified": False, "errors": ["residual container"]},
    )
    assert code == 1 and report["status"] == "FAIL"
    # An unverified teardown fails the smoke even when the work itself finished.
    code, _, report, _ = smoke_run(
        monkeypatch,
        tmp_path / "c",
        build=interrupted_build(RuntimeError("x")),
        teardown=lambda: {"verified": False, "errors": []},
    )
    assert report["status"] == "FAIL" and report["error"] == "RuntimeError: x"


def test_smoke_signal_during_teardown_does_not_abort_it(monkeypatch, tmp_path):
    def teardown():
        signal.raise_signal(signal.SIGTERM)
        return {"verified": True, "errors": []}

    code, seen, report, _ = smoke_run(
        monkeypatch,
        tmp_path,
        build=interrupted_build(RuntimeError("stop")),
        teardown=teardown,
    )
    assert seen["teardown"] == 1 and report["cleanup"]["verified"] and code == 1


def test_smoke_handler_raises_only_inside_the_work(monkeypatch):
    state = {"stop": None}
    handle = smoke.stop_handler(state)
    handle(signal.SIGTERM, None)
    assert state["stop"] == "SIGTERM", "J6 smoke handler did not record a stop outside the work"
    here = sys._getframe()
    handle(signal.SIGINT, here)  # this test is not the work: recorded, not raised
    assert state["stop"] == "SIGTERM"
    raised = []

    def inner():
        try:
            handle(signal.SIGINT, sys._getframe())
        except smoke.SmokeStop as err:
            raised.append(str(err))

    def fake_work(*_args):
        inner()  # a call under the work is inside it

    monkeypatch.setattr(smoke, "work", fake_work)
    fake_work()
    assert raised == ["J6 smoke stopped by SIGTERM"]


def test_smoke_stop_at_handler_installation_skips_the_work_but_cleans_up(monkeypatch, tmp_path):
    started = []
    installed = signal.signal

    def install(sig, handler):
        previous = installed(sig, handler)
        if getattr(handler, "__name__", "") == "handle" and sig == signal.SIGTERM:
            handler(sig, sys._getframe(1))  # the stop lands as the last handler is installed
        return previous

    monkeypatch.setattr(signal, "signal", install)
    code, seen, report, scratch = smoke_run(
        monkeypatch, tmp_path, build=lambda: started.append(1) or ({}, {})
    )
    assert not started, "J6 smoke started its work after a stop at installation"
    assert code == 1 and seen["teardown"] == 1 and not scratch.exists()
    assert report["status"] == "FAIL" and report["cleanup"]["verified"]
    assert report["error"] == "SmokeStop: J6 smoke stopped by SIGTERM before the work began"


def test_smoke_stop_after_the_work_returns_still_cleans_up_and_reports(monkeypatch, tmp_path):
    returned = []

    def finished_work(_cluster, _head, report, _state):
        report["images"] = {}
        returned.append(True)

    monkeypatch.setattr(smoke, "work", finished_work)

    def deliver(frame, event, _arg):
        # The first line `main` runs after the work returned takes the stop.
        if frame.f_code is smoke.main.__code__ and returned:
            returned.clear()
            signal.getsignal(signal.SIGTERM)(signal.SIGTERM, frame)
        return deliver if event == "call" else None

    def tracer(frame, event, _arg):
        return deliver if frame.f_code is smoke.main.__code__ else None

    sys.settrace(tracer)
    try:
        code, seen, report, scratch = smoke_run(monkeypatch, tmp_path, build=lambda: ({}, {}))
    finally:
        sys.settrace(None)
    assert not returned, "J6 smoke test never delivered the stop after the work"
    assert code == 1 and seen["teardown"] == 1 and not scratch.exists()
    assert report["status"] == "FAIL" and report["cleanup"]["verified"]
    assert report["error"] == "SmokeStop: J6 smoke stopped by SIGTERM outside the work"


def stop_after_finish_line(marker):
    """Trace hook: deliver SIGTERM on the first line `finish` runs after `marker`'s line."""
    lines, first = inspect.getsourcelines(smoke.finish)
    target = first + next(i for i, line in enumerate(lines) if marker in line)
    seen = []

    def local(frame, event, _arg):
        if event == "line":
            if seen == [target]:
                seen.append(frame.f_lineno)
                signal.getsignal(signal.SIGTERM)(signal.SIGTERM, frame)
            elif frame.f_lineno == target and not seen:
                seen.append(target)
        return local

    def tracer(frame, _event, _arg):
        return local if frame.f_code is smoke.finish.__code__ else None

    return seen, tracer


def finished_work_stub(monkeypatch):
    def finished_work(_cluster, _head, report, _state):
        report["images"] = {}

    monkeypatch.setattr(smoke, "work", finished_work)


def test_smoke_stop_after_the_status_read_is_rewritten_as_fail(monkeypatch, tmp_path):
    finished_work_stub(monkeypatch)
    seen_lines, tracer = stop_after_finish_line('stop = state["stop"]')
    sys.settrace(tracer)
    try:
        code, seen, report, scratch = smoke_run(monkeypatch, tmp_path, build=lambda: ({}, {}))
    finally:
        sys.settrace(None)
    assert len(seen_lines) == 2, "J6 smoke test never delivered the stop after the read"
    assert code == 1 and seen["teardown"] == 1 and not scratch.exists()
    assert report["status"] == "FAIL", "J6 smoke report passed after a stop at finalization"
    assert report["stop"] == "SIGTERM" and report["cleanup"]["verified"]
    assert report["error"] == "SmokeStop: J6 smoke stopped by SIGTERM outside the work"


def test_smoke_stop_after_the_last_check_still_exits_nonzero(monkeypatch, tmp_path):
    finished_work_stub(monkeypatch)
    seen_lines, tracer = stop_after_finish_line('if state["stop"] == stop')
    sys.settrace(tracer)
    try:
        code, seen, _report, scratch = smoke_run(monkeypatch, tmp_path, build=lambda: ({}, {}))
    finally:
        sys.settrace(None)
    assert len(seen_lines) == 2, "J6 smoke test never delivered the stop after the last check"
    assert code == 1 and seen["teardown"] == 1 and not scratch.exists()


def test_smoke_stop_during_teardown_after_successful_work_fails(monkeypatch, tmp_path):
    finished_work_stub(monkeypatch)

    def teardown():
        signal.raise_signal(signal.SIGTERM)
        return {"verified": True, "errors": []}

    code, seen, report, scratch = smoke_run(
        monkeypatch, tmp_path, build=lambda: ({}, {}), teardown=teardown
    )
    assert code == 1 and seen["teardown"] == 1 and not scratch.exists()
    assert report["status"] == "FAIL", "J6 smoke report passed after a stop during teardown"
    assert report["stop"] == "SIGTERM" and report["cleanup"]["verified"]
    assert report["error"] == "SmokeStop: J6 smoke stopped by SIGTERM outside the work"


def test_smoke_without_a_stop_still_passes(monkeypatch, tmp_path):
    finished_work_stub(monkeypatch)
    code, seen, report, _ = smoke_run(monkeypatch, tmp_path, build=lambda: ({}, {}))
    assert code == 0 and seen["teardown"] == 1 and report["status"] == "PASS"
    assert "stop" not in report and "error" not in report


def test_smoke_work_budget_leaves_cleanup_time_inside_the_job_cap():
    wf = (Path(__file__).resolve().parents[1] / ".github/workflows/j6.yml").read_text(
        encoding="utf-8"
    )
    smoke_job = wf.split("  build-smoke:", 1)[1].split("  hosted:", 1)[0]
    assert f"timeout-minutes: {smoke.JOB_CAP_SECONDS // 60}" in smoke_job
    # What follows the work budget: the steps before the script (about two minutes),
    # the setup diagnostics, teardown (about four minutes at worst) and the upload.
    reserve = smoke.JOB_CAP_SECONDS - smoke.WORK_SECONDS
    assert reserve >= 2 * 60 + cluster_module.DIAGNOSTIC_BUDGET + 4 * 60 + 60
    # The report is uploaded however the smoke step ended.
    upload = smoke_job.split("Retain the smoke record", 1)[1]
    assert "if: always()" in upload.split("uses:", 1)[0] and "smoke.json" in upload


@pytest.mark.skipif(not hasattr(signal, "setitimer"), reason="POSIX interval timers")
def test_smoke_work_budget_interrupts_a_blocked_step(monkeypatch, tmp_path):
    def slow():
        time.sleep(30)

    started = time.monotonic()
    code, seen, report, _ = smoke_run(monkeypatch, tmp_path, build=slow, work_seconds=1)
    assert time.monotonic() - started < 20 and code == 1 and seen["teardown"] == 1
    assert report["error"] == "SmokeStop: J6 smoke stopped by SIGALRM"
    assert signal.getitimer(signal.ITIMER_REAL)[0] == 0


def test_pull_request_filter_covers_every_staged_build_input():
    wf = (Path(__file__).resolve().parents[1] / ".github/workflows/j6.yml").read_text(
        encoding="utf-8"
    )
    block = wf.split("  pull_request:", 1)[1].split("  workflow_dispatch:", 1)[0]
    filters = [line.strip()[2:].strip("'") for line in block.splitlines() if "- '" in line]

    def covered(path):
        return (
            path in filters
            or f"{path}/**" in filters
            or any(f.endswith("/**") and path.startswith(f[:-2]) for f in filters)
        )

    inputs = [*planning.BUILD_PATHS, "deploy/k8s/kind-cluster.yaml", "deploy/k8s/tools.lock.json"]
    assert [path for path in inputs if not covered(path)] == []
    assert not covered("docs/unrelated.md")


# ---------------------------------------------------------------------------
# R532: a failed J6 command or setup is diagnosable, redacted and bounded.
# ---------------------------------------------------------------------------


def completed(args, code=0, out=b"", err=b""):
    return subprocess.CompletedProcess(args, code, out, err)


def leaks(text, secret, width=8):
    """Whether any run of `width` characters of the secret, even a partial one, appears."""
    return any(secret[i : i + width] in text for i in range(len(secret) - width + 1))


def test_command_failure_names_the_arguments_and_redacts_secrets(monkeypatch, tmp_path):
    cluster = cluster_module.Cluster(tmp_path, "42")
    password = cluster.password
    monkeypatch.setattr(subprocess, "run", lambda args, **_k: completed(args, 125, b"", b"boom"))
    args = (
        ("docker", "run", "-d", "--name", cluster.postgres, "--network", "kind")
        + ("-e", "POSTGRES_USER=durable", "-e", "POSTGRES_PASSWORD=" + password)
        + ("-e", "API_TOKEN=tok-value-1", "-e", "MY_SECRET=sec-value-1")
        + ("-e", "SIGNING_KEY=key-value-1", "-e", "KAFKA_HEAP_OPTS=-Xms512m -Xmx1g")
        + ("--signing-key=flag-value-1", "pass:openssl-pw-1", f"postgres://durable:{password}@h/db")
        + ("--opts", f"x{password}y")
        + ("registry/postgres@sha256:" + "a" * 64,)
    )
    with pytest.raises(cluster_module.CommandError) as caught:
        cluster_module.command(*args)
    text = str(caught.value)
    assert isinstance(caught.value, ValueError) and caught.value.returncode == 125
    assert text.startswith("J6 command failed (125): docker run -d --name j6-42-postgres")
    for kept in ("POSTGRES_USER=durable", "KAFKA_HEAP_OPTS=", "registry/postgres@sha256:"):
        assert kept in text
    for gone in (password, "tok-value-1", "sec-value-1", "key-value-1", "flag-value-1"):
        assert gone not in text, "J6 command error printed a secret"
    assert "openssl-pw-1" not in text
    for masked in (
        "POSTGRES_PASSWORD=<redacted>",
        "API_TOKEN=<redacted>",
        "--signing-key=<redacted>",
    ):
        assert masked in text
    assert "pass:<redacted>" in text and "postgres://durable:<redacted>@h/db" in text


def test_command_failure_keeps_bounded_tails_of_stderr_and_stdout(monkeypatch, tmp_path):
    cluster = cluster_module.Cluster(tmp_path, "42")
    password = cluster.password
    limit = cluster_module.TAIL_BYTES
    err = b"S" * 10_000 + b"last-stderr-line"
    out = b"first-stdout-line" + b"O" * 10_000 + b"last-stdout-line"
    monkeypatch.setattr(subprocess, "run", lambda args, **_k: completed(args, 1, out, err))
    with pytest.raises(cluster_module.CommandError) as caught:
        cluster_module.command("kubectl", "apply", "-f", "-")
    text = str(caught.value)
    assert "last-stderr-line" in text and "last-stdout-line" in text
    assert "first-stdout-line" not in text and "earlier bytes omitted" in text
    assert len(text) < 2 * (limit + 100) + 200
    assert len(caught.value.stderr_tail) <= limit + 64
    # A secret cut by the tail boundary must not survive as a fragment.
    straddling = b"x" * (limit - 10) + password.encode() + b"y" * 30
    monkeypatch.setattr(subprocess, "run", lambda args, **_k: completed(args, 1, straddling, b""))
    with pytest.raises(cluster_module.CommandError) as caught:
        cluster_module.command("kubectl", "get")
    assert not leaks(str(caught.value), password)
    # The argument list is bounded too.
    with pytest.raises(cluster_module.CommandError) as caught:
        cluster_module.command("sh", "-c", "z" * 6000)
    assert "chars omitted" in str(caught.value) and len(str(caught.value)) < 2 * limit + 2500


def test_command_timeout_is_informative_and_never_prints_the_raw_arguments(monkeypatch, tmp_path):
    cluster = cluster_module.Cluster(tmp_path, "42")
    password = cluster.password

    def slow(args, **_kwargs):
        raise subprocess.TimeoutExpired(
            args, 5, output=b"partial-out", stderr=b"partial-err " + password.encode()
        )

    monkeypatch.setattr(subprocess, "run", slow)
    with pytest.raises(subprocess.TimeoutExpired) as caught:
        cluster_module.command("docker", "run", "-e", "POSTGRES_PASSWORD=" + password, timeout=5)
    text = str(caught.value)
    assert isinstance(caught.value, cluster_module.CommandTimeout)
    assert text.startswith("J6 command timed out after 5 s: docker run -e ")
    assert "POSTGRES_PASSWORD=<redacted>" in text
    assert "partial-out" in text and "partial-err" in text
    assert not leaks(text, password) and not leaks(repr(caught.value.cmd), password)
    # The raw exception holds the argument list, so it is not chained.
    assert caught.value.__cause__ is None and caught.value.__suppress_context__
    # Existing callers that catch the standard types keep catching them.
    assert isinstance(caught.value, subprocess.SubprocessError)
    monkeypatch.setattr(subprocess, "run", lambda args, **_k: completed(args, 1))
    with pytest.raises(ValueError, match=r"J6 command failed \(1\): docker ps"):
        cluster_module.command("docker", "ps")


SETUP_HEAD = "f" * 40


def scripted_capture(args, *, timeout, merge, out_bytes, err_bytes, limit=None):
    """`run_capped` over the scripted process runner (the real one is tested with real children)."""
    stderr = subprocess.STDOUT if merge else subprocess.PIPE
    try:
        result = subprocess.run(
            args, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=stderr, timeout=timeout
        )
    except subprocess.TimeoutExpired as err:
        return cluster_module.Captured(
            None, err.stdout or b"", err.stderr or b"", reason=f"timed out after {timeout:g} s"
        )
    return cluster_module.Captured(result.returncode, result.stdout or b"", result.stderr or b"")


def setup_cluster(monkeypatch, tmp_path, script=None, calls=None):
    """A real `Cluster.setup` over a scripted process runner: no Docker, kind or network."""
    tmp_path.mkdir(parents=True, exist_ok=True)
    cluster = cluster_module.Cluster(tmp_path / "scratch", "42")
    cluster.scratch.mkdir()
    calls = [] if calls is None else calls

    def runner(args, **kwargs):
        calls.append((tuple(args), kwargs))
        if script is not None and (result := script(tuple(args), kwargs)) is not None:
            return result
        if "inspect" in args:
            return completed(args, 0, b'[{"State": {"StartedAt": "t0"}}]')
        if "psql" in args:
            return completed(args, 0, b"1\n")
        return completed(args)

    node = {"NetworkSettings": {"Networks": {"kind": {"Gateway": "127.0.0.1"}}}}
    checker = tmp_path / "checker.json"
    checker.write_bytes(json.dumps({"sha256": overlay.sha(b"checker")}).encode())
    monkeypatch.setattr(subprocess, "run", runner)
    monkeypatch.setattr(cluster_module, "run_capped", scripted_capture)
    monkeypatch.setitem(sys.modules, "yaml", SimpleNamespace(safe_load_all=lambda _raw: [{"a": 1}]))
    monkeypatch.setattr(cluster_module, "CHECKER", checker)
    built_from = []

    def build_checker(target, head):
        built_from.append(head)
        Path(target).write_bytes(b"checker")

    monkeypatch.setattr(cluster_module, "build_checker", build_checker)
    cluster.checker_built_from = built_from
    monkeypatch.setattr(cluster_module, "download", lambda _e, path: path.write_bytes(b"x"))
    monkeypatch.setattr(cluster_module, "lock_addon_images", lambda _docs, _pinned: [])
    monkeypatch.setattr(cluster_module, "configure_calico", lambda _docs, _config: None)
    monkeypatch.setattr(
        cluster_module, "Terminations", lambda *_a: SimpleNamespace(close=lambda: None)
    )
    monkeypatch.setattr(cluster, "prepare_tools", lambda: None)
    monkeypatch.setattr(cluster, "create_node", lambda: ({}, node))
    monkeypatch.setattr(cluster, "pull_images", lambda images, head: None)
    return cluster, calls


def kubectl_verb(args):
    return args[args.index("--context") + 2] if args and args[0].endswith("kubectl") else None


def test_setup_runs_every_step_in_order_and_records_its_time(monkeypatch, tmp_path):
    cluster, calls = setup_cluster(monkeypatch, tmp_path)
    cluster.setup(BUILT, SETUP_HEAD)
    assert [row["step"] for row in cluster.setup_steps] == list(smoke.SETUP_STEPS)
    assert all(row["status"] == "ok" and row["seconds"] >= 0 for row in cluster.setup_steps)
    assert cluster.setup_diagnostics is None
    order = [kubectl_verb(args) for args, _ in calls if kubectl_verb(args)]
    assert order == ["apply", "rollout", "wait"]
    run = [i for i, (args, _) in enumerate(calls) if args[:2] == ("docker", "run")]
    pulls = [i for i, (args, _) in enumerate(calls) if args[:2] == ("docker", "pull")]
    wait = [i for i, (args, _) in enumerate(calls) if kubectl_verb(args) == "wait"]
    assert len(pulls) == 2 and len(run) == 1 and wait[0] < min(pulls) < run[0]


def failing_apply(password):
    """Fail the Calico apply and give every diagnostic probe its own bounded oddity."""

    def script(args, _kwargs):
        verb = kubectl_verb(args)
        if verb == "apply":
            err = b"E" * 5000 + password.encode() + b" error: calico-failure-line"
            return completed(args, 1, b"O" * 5000 + b"apply-stdout-tail", err)
        if "jsonpath={.status}" in args:
            return completed(args, 0, b"D" * 60_000 + b"status-tail " + password.encode())
        if verb == "get" and "events" in args:
            raise subprocess.TimeoutExpired(args, 15, output=b"partial-events")
        if args[:2] == ("docker", "exec") and "crictl" in args:
            raise FileNotFoundError("docker is gone")
        return None

    return script


def run_failing_setup(monkeypatch, tmp_path):
    holder = {}

    def script(args, kwargs):
        return failing_apply(holder["cluster"].password)(args, kwargs)

    # The patches end with the setup, so later steps of a test can run git again.
    with monkeypatch.context() as patched:
        cluster, calls = setup_cluster(patched, tmp_path, script)
        holder["cluster"] = cluster
        with pytest.raises(cluster_module.CommandError) as caught:
            cluster.setup(BUILT, SETUP_HEAD)
    return cluster, caught.value, calls


def test_setup_failure_keeps_bounded_redacted_diagnostics(monkeypatch, tmp_path):
    cluster, error, calls = run_failing_setup(monkeypatch, tmp_path)
    password = cluster.password
    text = str(error)
    assert "apply -f -" in text and "(1)" in text and "calico-failure-line" in text
    assert "apply-stdout-tail" in text and not leaks(text, password)
    diag = cluster.setup_diagnostics
    assert diag["schema"] == planning.DIAGNOSTICS_SCHEMA and diag["error_type"] == "CommandError"
    assert diag["error"] == cluster_module.bounded(error)
    statuses = {row["step"]: row["status"] for row in diag["steps"]}
    assert statuses["calico-apply"] == "FAILED" and "calico-rollout" not in statuses
    assert [row["name"] for row in diag["commands"]] == [
        "pods",
        "nodes",
        "calico-daemonset",
        "calico-pods",
        "calico-logs",
        "events",
        "containers",
        "node-crictl",
        "node-kubelet",
        "postgres-log",
    ]
    rows = {row["name"]: row for row in diag["commands"]}
    # Output is capped to its tail, and the tail is what is kept.
    describe = rows["calico-daemonset"]["stdout"]
    assert len(describe) <= cluster_module.DIAGNOSTIC_STDOUT_BYTES + 64, (
        "J6 diagnostic output was not capped"
    )
    assert describe.startswith("[") and "status-tail" in describe
    assert "timed out after 15 s" in rows["events"]["error"]
    assert rows["events"]["stdout"] == "partial-events"
    assert "FileNotFoundError" in rows["node-crictl"]["error"]
    assert "daemonset/calico-node" in rows["calico-daemonset"]["args"]
    assert rows["pods"]["args"].endswith("get pods -A -o wide")
    assert rows["nodes"]["args"].endswith("get nodes -o wide")
    assert "custom-columns=NAME:.metadata.name,PHASE:.status.phase" in rows["calico-pods"]["args"]
    assert rows["calico-daemonset"]["args"].endswith(
        "get daemonset/calico-node -o 'jsonpath={.status}'"
    )
    assert (
        "get events -A --sort-by=.lastTimestamp -o custom-columns=LAST:" in rows["events"]["args"]
    )
    assert "journalctl -u kubelet" in rows["node-kubelet"]["args"]
    assert rows["postgres-log"]["args"].startswith("docker logs --tail 50 j6-42-postgres")
    assert not leaks(json.dumps(diag), password)
    # Every probe ran with a timeout no longer than the per-command bound.
    probes = [kw for args, kw in calls if "jsonpath={.status}" in args or "crictl" in args]
    assert probes and all(kw["timeout"] <= cluster_module.DIAGNOSTIC_TIMEOUT for kw in probes)
    assert all(kw["stdin"] == subprocess.DEVNULL for _, kw in calls[-10:])
    text = cluster_module.render_diagnostics(diag)
    assert "step calico-apply: FAILED" in text and "--- calico-daemonset:" in text
    assert "status-tail" in text and not leaks(text, password)


def test_diagnostics_never_mask_the_original_error(monkeypatch, tmp_path):
    cluster, calls = setup_cluster(monkeypatch, tmp_path)

    def boom(_error):
        raise RuntimeError("diagnostics broke")

    monkeypatch.setattr(cluster, "diagnose", boom)
    monkeypatch.setattr(
        subprocess,
        "run",
        lambda args, **_k: completed(args, 1 if kubectl_verb(tuple(args)) == "apply" else 0),
    )
    with pytest.raises(cluster_module.CommandError, match=r"J6 command failed \(1\)"):
        cluster.setup(BUILT, SETUP_HEAD)
    assert cluster.setup_diagnostics["diagnostics_error"] == "RuntimeError: diagnostics broke"
    assert cluster.setup_diagnostics["commands"] == []
    # The fallback record still renders for the job log.
    assert "diagnostics broke" in cluster_module.render_diagnostics(cluster.setup_diagnostics)


def test_diagnostics_budget_bounds_the_probes(monkeypatch, tmp_path):
    monkeypatch.setattr(cluster_module, "DIAGNOSTIC_BUDGET", 0)
    cluster, error, calls = run_failing_setup(monkeypatch, tmp_path)
    assert isinstance(error, cluster_module.CommandError)
    rows = cluster.setup_diagnostics["commands"]
    assert rows and all("budget exhausted" in row["error"] for row in rows)
    assert not any("jsonpath={.status}" in args for args, _ in calls)


def test_a_runner_stop_skips_the_probes_and_a_pre_cluster_failure_has_none(monkeypatch, tmp_path):
    def stop(args, _kwargs):
        if kubectl_verb(args) == "apply":
            raise InterruptedError("J6 runner signaled its stop")

    cluster, calls = setup_cluster(monkeypatch, tmp_path, stop)
    with pytest.raises(InterruptedError):
        cluster.setup(BUILT, SETUP_HEAD)
    assert cluster.setup_diagnostics is None
    assert not any("jsonpath={.status}" in args or "crictl" in args for args, _ in calls)
    assert cluster.setup_steps[-1] == {
        "step": "calico-apply",
        "status": "FAILED",
        "seconds": cluster.setup_steps[-1]["seconds"],
    }
    # A failure before the node exists leaves nothing to inspect.
    cluster, calls = setup_cluster(monkeypatch, tmp_path / "pre")

    def no_tools():
        raise ValueError("J6 tool digest mismatch: kind")

    monkeypatch.setattr(cluster, "prepare_tools", no_tools)
    with pytest.raises(ValueError, match="tool digest"):
        cluster.setup(BUILT, SETUP_HEAD)
    assert cluster.setup_diagnostics is None and cluster.setup_steps[0]["status"] == "FAILED"
    assert not any("jsonpath={.status}" in args for args, _ in calls)


def sample_diagnostics():
    return {
        "schema": planning.DIAGNOSTICS_SCHEMA,
        "error": "J6 command failed (1): kubectl apply",
        "error_type": "CommandError",
        "steps": [{"step": "calico-apply", "status": "FAILED", "seconds": 1.5}],
        "commands": [
            {"name": "pods", "args": "kubectl get pods -A", "returncode": 0, "stdout": "ok"},
            {"name": "events", "args": "kubectl get events", "error": "timed out after 15 s"},
        ],
    }


def with_diagnostics(value, name="setup-diagnostics.json"):
    return lambda files: files.__setitem__(name, value)


def test_failed_packet_with_setup_diagnostics_reads_back_and_a_pass_needs_none(
    tmp_path, registration
):
    campaign, _ = results.read_packet(
        packet(tmp_path / "a", registration, with_diagnostics(sample_diagnostics()), status="FAIL")
    )
    assert campaign["status"] == "FAIL"
    campaign, _ = results.read_packet(packet(tmp_path / "b", registration))
    assert campaign["status"] == "PASS"
    refused = {
        "a passing packet": (
            with_diagnostics(sample_diagnostics()),
            {},
            "passing packet holds setup diagnostics",
        ),
        "an unsealed packet": (
            lambda files: (
                before_seal()(files),
                with_diagnostics(sample_diagnostics())(files),
            ),
            {},
            "failed-before-seal record",
        ),
        "a wrong schema": (
            with_diagnostics(sample_diagnostics() | {"schema": "other"}),
            {"status": "FAIL"},
            "setup diagnostics are malformed",
        ),
        "a non-text error": (
            with_diagnostics(sample_diagnostics() | {"error": 3}),
            {"status": "FAIL"},
            "setup diagnostics are malformed",
        ),
        "an oversized error": (
            with_diagnostics(
                sample_diagnostics() | {"error": "e" * (planning.DIAGNOSTIC_FIELD_CHARS + 1)}
            ),
            {"status": "FAIL"},
            "setup diagnostics are malformed",
        ),
        "malformed steps": (
            with_diagnostics(sample_diagnostics() | {"steps": [{"seconds": 1}]}),
            {"status": "FAIL"},
            "setup diagnostics are malformed",
        ),
        "too many commands": (
            with_diagnostics(
                sample_diagnostics()
                | {"commands": [{"name": f"c{i}"} for i in range(planning.DIAGNOSTIC_COMMANDS + 1)]}
            ),
            {"status": "FAIL"},
            "setup diagnostics are malformed",
        ),
        "an oversized output": (
            with_diagnostics(
                sample_diagnostics()
                | {
                    "commands": [
                        {"name": "x", "stdout": "o" * (planning.DIAGNOSTIC_FIELD_CHARS + 1)}
                    ]
                }
            ),
            {"status": "FAIL"},
            "unbounded, unknown or non-text field",
        ),
        "a non-text output": (
            with_diagnostics(sample_diagnostics() | {"commands": [{"name": "x", "stdout": 7}]}),
            {"status": "FAIL"},
            "unbounded, unknown or non-text field",
        ),
        "a nameless command": (
            with_diagnostics(sample_diagnostics() | {"commands": [{"args": "kubectl"}]}),
            {"status": "FAIL"},
            "unbounded, unknown or non-text field",
        ),
        "a non-object member": (
            with_diagnostics(None),
            {"status": "FAIL"},
            "is not a JSON object: setup-diagnostics.json",
        ),
    }
    for number, (label, (edit, options, message)) in enumerate(refused.items()):
        with pytest.raises(ValueError, match=message):
            results.read_packet(packet(tmp_path / f"r{number}", registration, edit, **options))
        assert label


def test_setup_failure_retains_command_text_and_diagnostics_in_the_packet(
    monkeypatch, tmp_path, registration
):
    cluster, error, _ = run_failing_setup(monkeypatch, tmp_path / "real")
    job, _ = job_fixture(monkeypatch, tmp_path / "job", registration)
    record = evidence(registration)["image-build.json"]
    job.cluster.build = lambda head, recipe: (dict(BUILT), record)

    def setup(images, head):
        job.cluster.setup_diagnostics = cluster.setup_diagnostics
        raise error

    job.cluster.setup = setup
    with pytest.raises(cluster_module.CommandError):
        job.run()
    archive = finish(job, monkeypatch, error)
    campaign, summary = results.read_packet(archive)
    assert campaign["status"] == "FAIL" and summary == []
    assert campaign["stop"] == cluster_module.bounded(error) == job.stop
    assert "apply -f -" in campaign["stop"] and "calico-failure-line" in campaign["stop"]
    assert not leaks(campaign["stop"], cluster.password)
    with zipfile.ZipFile(archive) as packed:
        names = {name.rsplit("/", 1)[-1] for name in packed.namelist()}
        member = next(n for n in packed.namelist() if n.endswith("/setup-diagnostics.json"))
        kept = json.loads(packed.read(member))
        index = json.loads(
            packed.read(next(n for n in packed.namelist() if n.endswith("index.json")))
        )
    assert "setup-diagnostics.json" in names and "setup-diagnostics.json" in index["files"]
    assert kept == cluster.setup_diagnostics
    # The ledger keeps one short line per unperformed arm; the full text is the stop.
    reasons = [row["reason"] for row in campaign["cell_ledger"].values()]
    assert reasons and all("\n" not in r and len(r) <= 560 for r in reasons)
    page = results.markdown([(campaign, summary)])
    assert page.count("calico-failure-line") == 1
    assert "- qualification — J6 command failed (1): " in page
    assert "        stderr (last 2000 bytes):" in page


def test_a_job_without_a_setup_failure_writes_no_setup_diagnostics(
    monkeypatch, tmp_path, registration
):
    job = failing_setup(monkeypatch, tmp_path, registration, "J6 kind node creation failed")
    archive = finish(job, monkeypatch, ValueError("J6 kind node creation failed"))
    with zipfile.ZipFile(archive) as packed:
        assert not [n for n in packed.namelist() if n.endswith("setup-diagnostics.json")]


def test_the_stop_reason_is_bounded_wherever_it_is_recorded(monkeypatch, tmp_path, registration):
    job = failing_setup(monkeypatch, tmp_path / "a", registration, "J6 stop")
    huge = ValueError("first line\n" + "x" * 50_000)
    campaign, summary = results.read_packet(finish(job, monkeypatch, huge))
    assert len(campaign["stop"]) <= cluster_module.STOP_CHARS + 40, "J6 stop reason was unbounded"
    assert "chars omitted" in campaign["stop"] and job.stop == campaign["stop"]
    assert all(len(row["reason"]) <= 560 for row in campaign["cell_ledger"].values())
    # A packet written by an older or other tool is bounded again when it is rendered.
    long = {**campaign, "stop": "head\n" + "y" * 40_000}
    page = results.markdown([(long, summary)])
    assert len(page) < 20_000, "J6 results.md printed an unbounded stop reason"
    assert "- qualification — head" in page


def test_arm_credentials_are_registered_and_masked_in_later_errors(monkeypatch, tmp_path):
    credentials = hosted.new_credentials()
    assert set(credentials) == {"pg", "kafka", "observer", "permit", "delivery"}
    assert len(set(credentials.values())) == 5
    for value in credentials.values():
        assert value in cluster_module.SECRETS, "J6 arm credential was not registered"
        assert cluster_module.redact(f"x {value} y") == "x <redacted> y"
    monkeypatch.setattr(subprocess, "run", lambda args, **_k: completed(args, 1, b"", b"nope"))
    with pytest.raises(cluster_module.CommandError) as caught:
        cluster_module.command("kubectl", "--token", credentials["observer"], "get")
    assert credentials["observer"] not in str(caught.value)
    assert "credentials = new_credentials()" in inspect.getsource(hosted.Job.reset)


def test_main_prints_the_bounded_stop_and_the_diagnostics_to_the_job_log():
    source = inspect.getsource(hosted.main)
    assert "job.stop" in source and "render_diagnostics(" in source
    assert "setup_diagnostics" in source


def test_cap_stop_packet_keeps_the_setup_diagnostics(tmp_path, monkeypatch, registration):
    cap = 150_000
    monkeypatch.setattr(hosted, "PACKET_CAP", cap)
    monkeypatch.setattr(results, "PACKET_CAP", cap)

    def oversized(files):
        stream = b"".join(
            hashlib.sha256(bytes([i % 251, i // 251])).digest() for i in range(12_000)
        )
        files["samples.bin"] = stream
        files["setup-diagnostics.json"] = sample_diagnostics()

    with pytest.raises(ValueError, match="compressed evidence budget stop"):
        packet(tmp_path, registration, oversized, status="FAIL")
    with zipfile.ZipFile(tmp_path / "packet.zip") as archive:
        members = {name.rsplit("/", 1)[-1] for name in archive.namelist()}
    assert "setup-diagnostics.json" in members and "samples.bin" not in members
    assert results.read_packet(tmp_path / "packet.zip")[0]["status"] == "FAIL"


def smoke_inventory(registration):
    files = evidence(registration, head=SETUP_HEAD)
    record = {**files["image-build.json"], "docker": {"Server": {"Version": "27.0"}}}
    return record, files["image-inventory.json"]


def smoke_setup_run(monkeypatch, tmp_path, registration, *, steps=None, fail=None, unfinished=None):
    """Run `j6_smoke.main` through its real `work` with a fake cluster that has only `setup`."""
    record, inventory = smoke_inventory(registration)
    names = list(smoke.SETUP_STEPS) if steps is None else steps
    calls = []

    def setup(cluster, images, head):
        calls.append(("setup", head))
        cluster.setup_steps = [{"step": n, "status": "ok", "seconds": 1.5} for n in names]
        if unfinished:
            cluster.setup_steps[unfinished]["status"] = "FAILED"
        if fail is not None:
            cluster.setup_steps[-1]["status"] = "FAILED"
            cluster.setup_diagnostics = fail[1]
            raise fail[0]
        cluster.images = inventory

    return smoke_run(
        monkeypatch,
        tmp_path,
        build=lambda: (dict(BUILT), record),
        setup=lambda cluster, images, head: setup(cluster, images, head),
    ) + (calls,)


def test_smoke_runs_the_shared_setup_and_records_every_step(monkeypatch, tmp_path, registration):
    code, seen, report, _, calls = smoke_setup_run(monkeypatch, tmp_path, registration)
    assert code == 0 and report["status"] == "PASS", "J6 smoke did not pass its shared setup"
    assert calls == [("setup", SETUP_HEAD)]
    expected_steps = [*smoke.SETUP_STEPS, *smoke.POST_SETUP_STEPS]
    assert [row["step"] for row in report["setup_steps"]] == expected_steps
    assert report["images"]["runtime"]["node_revision"] == SETUP_HEAD
    assert "setup_diagnostics" not in report and seen["teardown"] == 1
    # The fake cluster has no create_node, pull_images or prepare_tools: the smoke reaches
    # the node only through the shared `Cluster.setup`.
    source = inspect.getsource(smoke.work)
    assert "cluster.setup(" in source
    for private in ("create_node(", "pull_images(", "prepare_tools("):
        assert private not in source


def test_smoke_fails_when_a_setup_step_did_not_run(monkeypatch, tmp_path, registration):
    refused = "J6 smoke accepted an incomplete setup"
    steps = [n for n in smoke.SETUP_STEPS if n != "postgres-ready"]
    code, seen, report, _, _ = smoke_setup_run(monkeypatch, tmp_path, registration, steps=steps)
    assert code == 1 and report["status"] == "FAIL" and seen["teardown"] == 1, refused
    assert "did not run every setup step" in report["error"]
    reordered = list(reversed(smoke.SETUP_STEPS))
    code, _, report, _, _ = smoke_setup_run(
        monkeypatch, tmp_path / "b", registration, steps=reordered
    )
    assert code == 1 and "did not run every setup step" in report["error"], refused
    # Every step is present, but one did not finish.
    code, _, report, _, _ = smoke_setup_run(monkeypatch, tmp_path / "c", registration, unfinished=6)
    assert code == 1 and "did not run every setup step" in report["error"], refused


def test_smoke_setup_failure_writes_the_diagnostics_into_smoke_json(
    monkeypatch, tmp_path, registration, capsys
):
    cluster, error, _ = run_failing_setup(monkeypatch, tmp_path / "real")
    code, seen, report, scratch, _ = smoke_setup_run(
        monkeypatch,
        tmp_path / "smoke",
        registration,
        steps=["tools", "checker", "kind-node"],
        fail=(error, cluster.setup_diagnostics),
    )
    assert code == 1 and report["status"] == "FAIL" and seen["teardown"] == 1
    assert not scratch.exists() and report["cleanup"]["verified"]
    assert report["setup_diagnostics"] == cluster.setup_diagnostics
    assert report["setup_steps"][-1]["status"] == "FAILED"
    assert "apply -f -" in report["error"] and "calico-failure-line" in report["error"]
    assert not leaks(json.dumps(report), cluster.password)
    log = capsys.readouterr().out
    assert "--- calico-daemonset:" in log and "status-tail" in log
    assert log.count("status-tail") == 1, "the diagnostics are printed once, as text"


def test_smoke_job_runs_the_hosted_toolchain_and_the_same_environment_step():
    wf = (Path(__file__).resolve().parents[1] / ".github/workflows/j6.yml").read_text(
        encoding="utf-8"
    )
    smoke_job = wf.split("  build-smoke:", 1)[1].split("  hosted:", 1)[0]
    hosted_job = wf.split("  hosted:", 1)[1]
    assert "fetch-depth: 0" in smoke_job and "actions/setup-go@v5" in smoke_job
    assert ".venv/bin/python scripts/j6_smoke.py" in smoke_job
    heading = "      - name: Install the locked Python environment and YAML reader"

    def environment_step(job):
        return job.split(heading, 1)[1].split("      - name:", 1)[0]

    assert environment_step(smoke_job) == environment_step(hosted_job)
    assert "go-version: '1.27.4'" in smoke_job and "version: '0.9.5'" in smoke_job


# ---------------------------------------------------------------------------
# R535-R541: public logs, so redaction, capture, the reader, atomic writes,
# the smoke budget, readiness errors and CRI add-on pulls are all tested.
# ---------------------------------------------------------------------------


def representations(secret):
    data = secret.encode()
    padded = base64.b64encode(data).decode()
    return {
        "raw": secret,
        "base64": padded,
        "base64url": base64.urlsafe_b64encode(data).decode(),
        "unpadded": padded.rstrip("="),
        "hex": data.hex(),
        "quoted": urllib.parse.quote(secret, safe=""),
    }


def no_material(text, secret, width=8):
    """No representation of the secret, and no run of `width` characters of one, appears."""
    return not any(leaks(text, form, width) for form in representations(secret).values())


def test_every_registered_representation_of_a_secret_is_masked(monkeypatch, tmp_path):
    secret = cluster_module.register_secret("q??>>>??>>>" + "9" * 12)
    for name, form in representations(secret).items():
        for text in (f"x {form} y", f"APP_DSN=postgres://u:{form}@h/db", form * 2):
            assert no_material(cluster_module.scrub(text), secret), name
            assert form not in cluster_module.redact(text), name
    # The Kubernetes Secret `data` is registered when the Secret is created.
    cluster = cluster_module.Cluster(tmp_path, "42")
    cluster.namespace = "ns"
    seen = []
    value = b"value-1234567890-abcdef"
    monkeypatch.setattr(
        subprocess, "run", lambda args, **k: seen.append(k["input"]) or completed(args)
    )
    cluster.secret("runtime-database", {"dsn": value})
    shown = base64.b64encode(value).decode()
    assert shown.encode() in seen[0]
    assert no_material(cluster_module.scrub(f"data: {shown}"), value.decode())


def test_the_node_reader_bearer_token_is_registered(monkeypatch, tmp_path):
    class Server:
        socket = object()
        server_port = 1

        def __init__(self, *_args):
            pass

        def serve_forever(self):
            pass

    context = SimpleNamespace(
        load_cert_chain=lambda *_a: None, wrap_socket=lambda sock, server_side: sock
    )
    monkeypatch.setattr(cluster_module, "tls_files", lambda directory, ip: directory)
    monkeypatch.setattr(cluster_module, "ThreadingHTTPServer", Server)
    monkeypatch.setattr(
        cluster_module, "ssl", SimpleNamespace(SSLContext=lambda _p: context, PROTOCOL_TLS_SERVER=0)
    )
    reader = cluster_module.Terminations(cluster_module.Cluster(tmp_path, "42"), "127.0.0.1")
    assert reader.token in cluster_module.SECRETS
    text = f"Authorization: Bearer {reader.token}"
    assert no_material(cluster_module.scrub(text), reader.token)
    assert reader.token not in cluster_module.describe(["curl", "-H", text])


def test_credentials_are_masked_by_shape_even_when_unregistered():
    cases = (
        "APP_DSN=postgres://app:hunter2hunter2@db:5432/x?sslmode=disable",
        "dsn: postgresql://u:s3cretpassw0rd@h/d",
        "connecting to postgres://app:hunter2hunter2@db:5432/x as app",
        "Authorization: Bearer abcdefghijklmnop0123456789",
        'password: "plain-text-secret-1"',
        '{"api_key": "AKIAEXAMPLEEXAMPLE1"}',
    )
    for text in cases:
        masked = cluster_module.scrub(text)
        for leaked in ("hunter2hunter2", "s3cretpassw0rd", "abcdefghijklmnop", "plain-text"):
            assert leaked not in masked
        assert "AKIAEXAMPLE" not in masked and cluster_module.REDACTED in masked
    # An ordinary failure keeps its meaning.
    plain = "psql: error: connection refused on port 5432"
    assert cluster_module.scrub(plain) == plain


def test_a_partial_credential_before_a_timeout_is_not_published(tmp_path):
    cluster = cluster_module.Cluster(tmp_path, "42")
    password = cluster.password
    code = (
        "import os,sys,time;sys.stdout.write('starting ' + os.environ['PARTIAL']);"
        "sys.stdout.flush();time.sleep(30)"
    )
    for shown in (password[:19], password[:5]):
        with pytest.raises(subprocess.TimeoutExpired) as caught:
            cluster_module.command(
                sys.executable, "-c", code, timeout=1, env={**os.environ, "PARTIAL": shown}
            )
        text = str(caught.value)
        assert "starting" in text and not leaks(text, password, 4) and shown not in text


def test_a_secret_cut_by_the_start_of_the_retained_window_is_not_published():
    secret = cluster_module.register_secret("r" + "4b1" * 8)
    kept = cluster_module.tail(
        (secret[-5:] + " and the rest of the line").encode(), 2000, dropped=9
    )
    assert secret[-5:] not in kept and "and the rest of the line" in kept
    assert "[9 earlier bytes omitted]" in kept


def probe_script(password, dsn):
    def script(args, _kwargs):
        if args[:2] == ("docker", "logs"):
            return completed(
                args,
                0,
                b"2026-12-05 LOG: ready\n"
                + f"connection authorized: user=durable password={password}\n".encode()
                + f"FATAL: password authentication failed\nAPP_DSN={dsn}\n".encode(),
            )
        if "journalctl" in " ".join(args):
            return completed(args, 0, f"kubelet: env TOKEN={password}\nkubelet: sync ok\n".encode())
        if "events" in args:
            return completed(args, 0, b"LAST REASON\n1m BackOff\n2m Secret volume token missing\n")
        if "jsonpath={.status}" in args:
            return completed(args, 0, b'{"numberReady":0}')
        return None

    return script


def test_sensitive_probes_publish_allowlisted_fields_and_filtered_lines(monkeypatch, tmp_path):
    holder = {}

    def script(args, kwargs):
        if kubectl_verb(args) == "apply":
            return completed(args, 1, b"", b"calico apply failed")
        return probe_script(holder["cluster"].password, holder["dsn"])(args, kwargs)

    cluster, calls = setup_cluster(monkeypatch, tmp_path, script)
    holder["cluster"] = cluster
    holder["dsn"] = f"postgres://durable:{cluster.password}@10.0.0.2/db"
    with pytest.raises(cluster_module.CommandError):
        cluster.setup(BUILT, SETUP_HEAD)
    diag = cluster.setup_diagnostics
    published = json.dumps(diag) + cluster_module.render_diagnostics(diag)
    assert no_material(published, cluster.password) and "durable:" not in published
    rows = {row["name"]: row for row in diag["commands"]}
    assert "LOG: ready" in rows["postgres-log"]["stdout"]
    assert cluster_module.WITHHELD in rows["postgres-log"]["stdout"]
    assert "kubelet: sync ok" in rows["node-kubelet"]["stdout"]
    assert cluster_module.WITHHELD in rows["node-kubelet"]["stdout"]
    assert "BackOff" in rows["events"]["stdout"]
    # No probe can print a container environment, arguments or a Secret.
    every = " ".join(" ".join(args) for args, _ in calls)
    assert " describe " not in every and "get secret" not in every and "-o yaml" not in every
    assert "-o json" not in every.split("get events", 1)[-1]


@pytest.mark.parametrize("stream", ["stdout", "stderr"])
def test_a_failing_command_never_prints_an_echoed_credential(monkeypatch, tmp_path, stream):
    cluster = cluster_module.Cluster(tmp_path, "42")
    secret = cluster.password
    echoed = f"APP_DSN=postgres://app:{secret}@h/db {base64.b64encode(secret.encode()).decode()}"
    out, err = (echoed.encode(), b"") if stream == "stdout" else (b"", echoed.encode())
    monkeypatch.setattr(subprocess, "run", lambda args, **_k: completed(args, 2, out, err))
    with pytest.raises(cluster_module.CommandError) as caught:
        cluster_module.command("child")
    assert no_material(str(caught.value), secret)


def test_credentials_reach_no_failure_sink_of_a_hosted_job(monkeypatch, tmp_path, registration):
    job = failing_setup(monkeypatch, tmp_path, registration, "J6 stop")
    secret = cluster_module.register_secret("q" + "7f3" * 8)
    shown = representations(secret)
    dsn = f"postgres://u:{secret}@h/db"
    error = RuntimeError(f"connect failed {dsn} {shown['base64']} {shown['hex']}")
    job.cluster.setup_diagnostics = {
        "schema": planning.DIAGNOSTICS_SCHEMA,
        "error": cluster_module.bounded(error),
        "error_type": "RuntimeError",
        "steps": [],
        "commands": [{"name": "x", "args": "x", "stdout": f"leak {dsn} {shown['base64']}"}],
    }
    job.cluster.teardown = lambda: (_ for _ in ()).throw(
        ValueError(f"teardown failed {secret[:14]}")
    )
    job.screen = {**job.screen, "note": f"unscrubbed {dsn}"}
    finish(job, monkeypatch, error)
    # Every file of the packet, the stop, the diagnostics and the teardown error included.
    sinks = [p for p in job.path.rglob("*") if p.is_file()]
    assert {"setup-diagnostics.json", "campaign.json", "cleanup.json", "results.md"} <= {
        p.name for p in sinks
    }
    assert "teardown failed" in (job.path / "cleanup.json").read_text(encoding="utf-8")
    for path in sinks:
        assert no_material(path.read_text(encoding="utf-8", errors="replace"), secret), path.name


def test_the_teardown_error_is_scrubbed_in_every_hosted_sink(monkeypatch, tmp_path, registration):
    job = failing_setup(monkeypatch, tmp_path, registration, "J6 stop")
    secret = cluster_module.register_secret("z" + "9a4" * 8)
    dsn = f"postgres://u:{secret}@h/db"
    job.cluster.teardown = lambda: {"verified": False, "errors": [f"teardown {dsn}"]}
    archive = finish(job, monkeypatch, ValueError(f"stop {dsn} {representations(secret)['hex']}"))
    campaign, _summary = results.read_packet(archive)
    assert no_material(campaign["stop"], secret) and "stop" in campaign["stop"]
    with zipfile.ZipFile(archive) as packed:
        for name in packed.namelist():
            assert no_material(packed.read(name).decode("utf-8", "replace"), secret), name
    assert not no_material(f"teardown {dsn}", secret), "the sink check must be able to fail"


def test_the_smoke_report_and_log_hold_no_credential(monkeypatch, tmp_path, capsys):
    secret = cluster_module.register_secret("k" + "5d2" * 8)
    dsn = f"postgres://u:{secret}@h/db"

    def setup(cluster, _images, _head):
        # Whole forms in the diagnostics, a partial one (a cut stream) in the exception.
        cluster.setup_diagnostics = {
            "schema": planning.DIAGNOSTICS_SCHEMA,
            "error": "e",
            "error_type": "RuntimeError",
            "steps": [],
            "commands": [{"name": "x", "args": "x", "stdout": f"leak {dsn}"}],
        }
        raise RuntimeError(f"setup failed {secret[:12]} {representations(secret)['base64'][:14]}")

    def teardown():
        raise ValueError(f"teardown failed {secret[2:16]}")

    code, _seen, report, _scratch = smoke_run(
        monkeypatch, tmp_path, build=lambda: ({}, {}), setup=setup, teardown=teardown
    )
    log = capsys.readouterr().out
    assert code == 1
    for text in (json.dumps(report), log, (tmp_path / "out" / "smoke.json").read_text("utf-8")):
        assert no_material(text, secret), "a credential reached the smoke report or log"
    assert "setup failed" in report["error"] and "teardown failed" in json.dumps(report)


def test_teardown_errors_are_scrubbed(monkeypatch, tmp_path):
    cluster = cluster_module.Cluster(tmp_path, "42")
    cluster.registry_started = True
    secret = cluster_module.register_secret("t" + "8c6" * 8)

    def remove():
        raise ValueError(f"cannot remove {secret[:14]}")

    monkeypatch.setattr(cluster, "remove_registry", remove)
    monkeypatch.setattr(subprocess, "run", lambda args, **_k: completed(args))
    result = cluster.teardown()
    assert "cannot remove" in result["errors"][0] and no_material(result["errors"][0], secret)


def test_main_scrubs_the_stop_it_prints():
    assert 'redact(f"J6 stopped:' in inspect.getsource(hosted.main)


# R536 ----------------------------------------------------------------------


def child(code, **options):
    return cluster_module.run_capped(
        [sys.executable, "-c", code],
        **{"timeout": 20, "merge": False, "out_bytes": 16000, "err_bytes": 2000} | options,
    )


def test_capture_is_bounded_in_memory_and_stops_a_noisy_child():
    code = "import sys;w=sys.stdout.buffer.write;[w(b'x'*65536) for _ in range(64)]"
    tracemalloc.start()
    try:
        started = time.monotonic()
        got = child(code)
        peak = tracemalloc.get_traced_memory()[1]
    finally:
        tracemalloc.stop()
    assert got.reason and "output over" in got.reason and got.returncode is None
    assert len(got.stdout) <= 16000 + cluster_module.CAPTURE_MARGIN + 2 * cluster_module.READ_CHUNK
    assert got.dropped[0] > 0 and peak < 400_000, f"peak traced memory {peak} bytes"
    assert time.monotonic() - started < 15
    probed = cluster_module.tail(got.stdout, 16000, cut=True, dropped=got.dropped[0])
    assert len(probed) < 17_000


def test_capture_kills_a_child_past_its_deadline_and_keeps_what_it_wrote():
    started = time.monotonic()
    got = child("import sys,time;print('early');sys.stdout.flush();time.sleep(25)", timeout=1)
    assert got.reason == "timed out after 1 s" and got.returncode is None
    assert b"early" in got.stdout and time.monotonic() - started < 15


def test_capture_returns_the_exit_code_and_both_streams():
    got = child("import sys;print('out');print('err',file=sys.stderr);sys.exit(3)")
    assert (got.returncode, got.reason) == (3, None)
    assert got.stdout.strip() == b"out" and got.stderr.strip() == b"err"
    merged = child("import sys;print('out');print('err',file=sys.stderr)", merge=True)
    assert b"out" in merged.stdout and b"err" in merged.stdout and merged.stderr == b""


def test_capture_kills_the_child_when_a_stop_lands_while_waiting(monkeypatch):
    seen, killed = [], []
    real = subprocess.Popen

    class Recording(real):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            seen.append(self)

        def kill(self):
            killed.append(self.pid)
            super().kill()

    def stop(_seconds):
        raise InterruptedError("J6 runner signaled its stop")

    monkeypatch.setattr(cluster_module.subprocess, "Popen", Recording)
    monkeypatch.setattr(cluster_module.time, "sleep", stop)
    with pytest.raises(InterruptedError):
        child("import time;time.sleep(25)")
    assert killed == [seen[0].pid], "the child outlived the stop"
    assert seen[0].poll() is not None


# R537 ----------------------------------------------------------------------


def test_the_reader_bounds_and_types_every_diagnostics_field(tmp_path, registration):
    big = sample_diagnostics()
    big["steps"] = [{"step": "s" * 100_000, "status": "bogus", "seconds": -1}] * 20
    big["commands"] = [
        {"name": "n" * 30_000, "returncode": [1], "args": "a" * 30_000, "stdout": "o" * 30_000}
    ] * 16
    big["diagnostics_error"] = ["not", "text"]
    step = {"step": "a", "status": "ok", "seconds": 1}
    field = "unbounded, unknown or non-text field"
    refused = {
        "an oversized member": (big, "exceeds its size limit"),
        "a 100,000-character step name": (
            sample_diagnostics() | {"steps": [step | {"step": "s" * 100_000}]},
            "malformed",
        ),
        "an invalid step status": (
            sample_diagnostics() | {"steps": [step | {"status": "bogus"}]},
            "malformed",
        ),
        "a negative duration": (
            sample_diagnostics() | {"steps": [step | {"seconds": -1}]},
            "malformed",
        ),
        "a boolean duration": (
            sample_diagnostics() | {"steps": [step | {"seconds": True}]},
            "malformed",
        ),
        "an extra step key": (
            sample_diagnostics() | {"steps": [step | {"extra": "x"}]},
            "malformed",
        ),
        "too many steps": (
            sample_diagnostics() | {"steps": [step] * (planning.DIAGNOSTIC_STEPS + 1)},
            "malformed",
        ),
        "a 30,000-character command name": (
            sample_diagnostics() | {"commands": [{"name": "n" * 30_000}]},
            field,
        ),
        "a list return code": (
            sample_diagnostics() | {"commands": [{"name": "x", "returncode": [1]}]},
            field,
        ),
        "a boolean return code": (
            sample_diagnostics() | {"commands": [{"name": "x", "returncode": True}]},
            field,
        ),
        "an unknown command key": (
            sample_diagnostics() | {"commands": [{"name": "x", "env": "A=B"}]},
            field,
        ),
        "a list diagnostics_error": (
            sample_diagnostics() | {"diagnostics_error": ["x"]},
            "malformed",
        ),
        "an unknown top-level key": (sample_diagnostics() | {"environment": "x"}, "malformed"),
        "a missing steps list": (
            {k: v for k, v in sample_diagnostics().items() if k != "steps"},
            "malformed",
        ),
    }
    for number, (_label, (value, message)) in enumerate(refused.items()):
        with pytest.raises(ValueError, match=message):
            results.read_packet(
                packet(
                    tmp_path / f"r{number}", registration, with_diagnostics(value), status="FAIL"
                )
            )
    # The size is read from the archive header before the member is decoded.
    source = inspect.getsource(results.verify_identity)
    assert source.index("file_size <= limit") < source.index("archive.read(member)")
    accepted = sample_diagnostics() | {
        "diagnostics_error": "x",
        "commands": [{"name": "c", "returncode": 0, "dropped_bytes": 12, "stdout": "ok"}],
    }
    results.read_packet(
        packet(tmp_path / "ok", registration, with_diagnostics(accepted), status="FAIL")
    )


# R538 ----------------------------------------------------------------------


@pytest.mark.parametrize("failure", ["write", "replace", "unencodable"])
def test_a_diagnostics_write_failure_never_blocks_teardown_or_the_packet(
    monkeypatch, tmp_path, registration, failure
):
    job = failing_setup(monkeypatch, tmp_path, registration, "J6 stop")
    job.cluster.setup_diagnostics = sample_diagnostics()
    real_write, real_replace = Path.write_bytes, os.replace

    def write_bytes(self, data):
        if self.name.startswith("setup-diagnostics.json"):
            raise OSError(28, "No space left on device")
        return real_write(self, data)

    def replace(src, dst):
        if str(dst).endswith("setup-diagnostics.json"):
            raise PermissionError("denied")
        return real_replace(src, dst)

    if failure == "write":
        monkeypatch.setattr(Path, "write_bytes", write_bytes)
    elif failure == "replace":
        monkeypatch.setattr(hosted.os, "replace", replace)
    else:
        job.cluster.setup_diagnostics = {"schema": object()}
    archive = finish(job, monkeypatch, ValueError("the original setup failure"))
    assert job.cluster.events[-1] == "teardown"
    campaign, _summary = results.read_packet(archive)
    assert campaign["status"] == "FAIL" and "the original setup failure" in campaign["stop"]
    assert campaign["diagnostics_write_error"]
    assert not list(job.path.glob("setup-diagnostics.json*"))


def test_a_successful_diagnostics_write_is_atomic_and_complete(tmp_path):
    path = tmp_path / "setup-diagnostics.json"
    assert hosted.write_best_effort(path, sample_diagnostics()) is None
    assert json.loads(path.read_bytes()) == sample_diagnostics()
    assert not list(tmp_path.glob("*.partial"))


# R539 ----------------------------------------------------------------------


def test_the_smoke_reserve_covers_every_cleanup_step_from_the_job_start():
    wf = (Path(__file__).resolve().parents[1] / ".github/workflows/j6.yml").read_text(
        encoding="utf-8"
    )
    smoke_job = wf.split("  build-smoke:", 1)[1].split("  hosted:", 1)[0]
    assert f"timeout-minutes: {smoke.JOB_CAP_SECONDS // 60}" in smoke_job
    reserve = smoke.JOB_CAP_SECONDS - smoke.WORK_SECONDS
    assert smoke.RESERVE_SECONDS == (
        cluster_module.DIAGNOSTIC_BUDGET
        + smoke.TEARDOWN_WORST_SECONDS
        + smoke.UPLOAD_RESERVE_SECONDS
        + smoke.SLACK_RESERVE_SECONDS
    )
    assert reserve >= smoke.RESERVE_SECONDS, (
        f"cleanup reserve {reserve} s < {smoke.RESERVE_SECONDS}"
    )
    # The budget runs from the job's start: the first step records it, before the checkout.
    steps = smoke_job.split("    steps:", 1)[1]
    assert steps.index("J6_JOB_STARTED=$(date +%s)") < steps.index("actions/checkout")
    assert "work_budget(os.environ" in inspect.getsource(smoke.main)


def test_the_work_budget_counts_from_the_job_start():
    now = 1_800_000_000
    assert smoke.work_budget({}, now) == smoke.WORK_SECONDS
    assert smoke.work_budget({"J6_JOB_STARTED": str(now - 150)}, now) == smoke.WORK_SECONDS - 150
    with pytest.raises(ValueError, match="job start is not plausible"):
        smoke.work_budget({"J6_JOB_STARTED": str(now - 5000)}, now)
    with pytest.raises(ValueError, match="job start is not plausible"):
        smoke.work_budget({"J6_JOB_STARTED": str(now + 60)}, now)
    # A job that is already past its work budget still gets one second, then stops.
    assert smoke.work_budget({"J6_JOB_STARTED": str(now - 1700)}, now) == 1


def test_teardown_command_timeouts_fit_the_smoke_reserve(monkeypatch, tmp_path):
    """Every teardown command that can hang hangs for its full timeout."""
    cluster = cluster_module.Cluster(tmp_path, "42")
    cluster.bootstrap_started = cluster.registry_started = cluster.kind_network_created = True
    timeouts = []

    def runner(args, **kwargs):
        timeouts.append(kwargs["timeout"])
        if args[:2] == ("docker", "ps"):
            names = (cluster.registry, cluster.postgres, cluster.kafka)
            return completed(args, 0, "".join(f"{name}\n" for name in names).encode())
        if args[:3] == ("docker", "volume", "ls"):
            return completed(args, 0, f"{cluster.pg_volume}\n".encode())
        if args[:3] == ("docker", "network", "ls"):
            return completed(args, 0, b"kind\n")
        raise subprocess.TimeoutExpired(args, kwargs["timeout"])

    monkeypatch.setattr(subprocess, "run", runner)
    result = cluster.teardown()
    assert not result["verified"] and len(result["errors"]) >= 4
    assert sum(timeouts) <= smoke.TEARDOWN_WORST_SECONDS, f"worst case {sum(timeouts)} s"
    assert sum(timeouts) >= smoke.TEARDOWN_WORST_SECONDS - 20, "the documented worst case drifted"
    assert max(timeouts) <= cluster_module.KIND_DELETE_SECONDS


@pytest.mark.parametrize("kind", ["smoke-signal", "runner-signal"])
def test_a_signal_during_the_first_probe_stops_all_further_probing(monkeypatch, tmp_path, kind):
    stop = (
        smoke.SmokeStop("J6 smoke stopped by SIGTERM", diagnose=False)
        if kind == "smoke-signal"
        else InterruptedError("J6 runner signaled its stop")
    )
    probes = []

    def script(args, _kwargs):
        if kubectl_verb(args) == "apply":
            return completed(args, 1, b"", b"apply failed")

    cluster, _ = setup_cluster(monkeypatch, tmp_path, script)

    def capture(args, **_kwargs):
        probes.append(args)
        raise stop

    monkeypatch.setattr(cluster_module, "run_capped", capture)
    with pytest.raises(type(stop)):
        cluster.setup(BUILT, SETUP_HEAD)
    assert len(probes) == 1, "probing went on after a stop"
    assert cluster.setup_diagnostics["commands"] == []
    assert "probing stopped" in cluster.setup_diagnostics["diagnostics_error"]


def test_a_signal_stop_skips_probing_but_the_work_deadline_keeps_its_diagnostics(
    monkeypatch, tmp_path
):
    outcomes = {}
    for label, stop in (
        ("signal", smoke.SmokeStop("stopped by SIGTERM", diagnose=False)),
        ("deadline", smoke.SmokeStop("stopped by SIGALRM", diagnose=True)),
    ):

        def script(args, _kwargs, stop=stop):
            if kubectl_verb(args) == "apply":
                raise stop

        cluster, _ = setup_cluster(monkeypatch, tmp_path / label, script)
        with pytest.raises(smoke.SmokeStop):
            cluster.setup(BUILT, SETUP_HEAD)
        outcomes[label] = cluster.setup_diagnostics
    assert outcomes["signal"] is None
    assert len(outcomes["deadline"]["commands"]) == 10


def test_the_smoke_handler_marks_only_the_deadline_for_diagnostics():
    handler = smoke.stop_handler({"stop": None})
    frame = SimpleNamespace(f_code=smoke.work.__code__, f_back=None)
    with pytest.raises(smoke.SmokeStop) as caught:
        handler(signal.SIGTERM, frame)
    assert caught.value.diagnose is False
    if hasattr(signal, "SIGALRM"):
        with pytest.raises(smoke.SmokeStop) as caught:
            handler(signal.SIGALRM, frame)
        assert caught.value.diagnose is True


# R540 ----------------------------------------------------------------------


def test_the_last_postgres_readiness_error_survives_the_wait(monkeypatch, tmp_path):
    def script(args, _kwargs):
        if "psql" in args:
            return completed(args, 127, b"", b"OCI runtime: psql-vanished-marker password=hunter2x")

    monkeypatch.setattr(cluster_module, "READINESS_SECONDS", 1)
    cluster, _ = setup_cluster(monkeypatch, tmp_path, script)
    with pytest.raises(ValueError, match="bounded wait expired") as caught:
        cluster.setup(BUILT, SETUP_HEAD)
    text = str(caught.value)
    assert "last PostgreSQL readiness error" in text and "psql-vanished-marker" in text
    assert "(127)" in text and "hunter2x" not in text
    assert "psql-vanished-marker" in cluster.setup_diagnostics["error"]
    assert cluster.setup_steps[-1]["step"] == "postgres-ready"


def test_a_readiness_timeout_is_kept_and_retried(monkeypatch, tmp_path):
    def script(args, kwargs):
        if "psql" in args:
            raise subprocess.TimeoutExpired(args, kwargs["timeout"], stderr=b"hung-psql-marker")

    monkeypatch.setattr(cluster_module, "READINESS_SECONDS", 1)
    cluster, _ = setup_cluster(monkeypatch, tmp_path, script)
    with pytest.raises(ValueError, match="hung-psql-marker"):
        cluster.setup(BUILT, SETUP_HEAD)


# R541 ----------------------------------------------------------------------

ADDONS = (
    "docker.io/calico/cni:v3.29.3@sha256:" + "5" * 64,
    "docker.io/calico/node:v3.29.3@sha256:" + "6" * 64,
)


def crictl_call(args):
    return args[:2] == ("docker", "exec") and "crictl" in args


def addon_cluster(monkeypatch, tmp_path, script=None):
    cluster, calls = setup_cluster(monkeypatch, tmp_path, script)
    monkeypatch.setattr(cluster_module, "lock_addon_images", lambda _docs, _pinned: list(ADDONS))
    monkeypatch.setattr(cluster_module.time, "sleep", lambda _s: None)
    return cluster, calls


def test_every_addon_image_is_pulled_through_cri_and_confirmed(monkeypatch, tmp_path):
    cluster, calls = addon_cluster(monkeypatch, tmp_path)
    cluster.setup(BUILT, SETUP_HEAD)
    verbs = [(a[a.index("crictl") + 1], a[-1]) for a, _ in calls if crictl_call(a)]
    for image in ADDONS:
        assert verbs.index(("pull", image)) < verbs.index(("inspecti", image))
    assert not any("ctr" in args and image in args for args, _ in calls for image in ADDONS)
    assert [row["step"] for row in cluster.setup_steps] == list(smoke.SETUP_STEPS)


def test_a_missing_addon_image_stops_setup_with_a_diagnosable_error(monkeypatch, tmp_path):
    def script(args, _kwargs):
        if "inspecti" in args and ADDONS[1] in args:
            return completed(args, 1, b"", b"FATA image not found: " + ADDONS[1].encode())

    cluster, calls = addon_cluster(monkeypatch, tmp_path, script)
    with pytest.raises(cluster_module.CommandError, match="inspecti") as caught:
        cluster.setup(BUILT, SETUP_HEAD)
    assert "image not found" in str(caught.value)
    assert {r["step"]: r["status"] for r in cluster.setup_steps}["addon-images"] == "FAILED"
    assert not any(kubectl_verb(args) == "apply" for args, _ in calls)
    assert cluster.setup_diagnostics["error_type"] == "CommandError"


def test_a_transient_addon_pull_error_is_retried_and_a_hard_one_is_not(monkeypatch, tmp_path):
    attempts = []

    def flaky(args, _kwargs):
        if crictl_call(args) and "pull" in args and ADDONS[0] in args:
            attempts.append(args)
            if len(attempts) < 3:
                return completed(args, 1, b"", b"toomanyrequests: rate limit")

    cluster, _ = addon_cluster(monkeypatch, tmp_path, flaky)
    cluster.setup(BUILT, SETUP_HEAD)
    assert len(attempts) == 3
    attempts.clear()

    def hard(args, _kwargs):
        if crictl_call(args) and "pull" in args and ADDONS[0] in args:
            attempts.append(args)
            return completed(args, 1, b"", b"manifest unknown")

    cluster, _ = addon_cluster(monkeypatch, tmp_path / "hard", hard)
    with pytest.raises(cluster_module.CommandError, match="manifest unknown"):
        cluster.setup(BUILT, SETUP_HEAD)
    assert len(attempts) == 1


def test_application_images_must_be_known_to_the_cri_store(monkeypatch, tmp_path):
    cluster = cluster_module.Cluster(tmp_path / "scratch", "42")
    seen = []
    inspected = {"count": 0}
    config = "sha256:" + "c" * 64

    def runner(args, **_kwargs):
        seen.append(args)
        if "inspecti" in args:
            inspected["count"] += 1
            return completed(args, 0 if inspected["count"] > 2 else 1, b"", b"not yet")
        if "content" in args and "get" in args:
            labels = {"org.opencontainers.image.revision": SETUP_HEAD}
            body = (
                {"config": {"Labels": labels}}
                if args[-1] == config
                else {"config": {"digest": config}}
            )
            return completed(args, 0, json.dumps(body).encode())
        return completed(args)

    monkeypatch.setattr(subprocess, "run", runner)
    monkeypatch.setattr(cluster_module.time, "sleep", lambda _s: None)
    cluster.pull_images(BUILT, SETUP_HEAD)
    assert sum("inspecti" in args for args in seen) >= 3
    # An image that never reaches the CRI store stops setup.
    monkeypatch.setattr(cluster_module, "CRI_REGISTRATION_SECONDS", 0.2)
    monkeypatch.setattr(
        subprocess, "run", lambda args, **k: completed(args, 1 if "inspecti" in args else 0)
    )
    with pytest.raises(ValueError, match="bounded wait expired") as caught:
        cluster.pull_images(BUILT, SETUP_HEAD)
    assert "not in the CRI image store: " + BUILT["runtime"] in str(caught.value)


# R547 ----------------------------------------------------------------------


def pg_isready_call(args):
    return args[:2] == ("docker", "exec") and "pg_isready" in args


def socket_select(args, kwargs):
    return "psql" in args and kwargs.get("input") == b"SELECT 1;"


def test_postgres_readiness_needs_tcp_even_when_the_socket_answers(monkeypatch, tmp_path):
    """The image's temporary init server answers on the Unix socket and refuses TCP."""

    def script(args, _kwargs):
        if pg_isready_call(args):
            return completed(args, 2, b"127.0.0.1:5432 - no response")

    monkeypatch.setattr(cluster_module, "READINESS_SECONDS", 1)
    cluster, calls = setup_cluster(monkeypatch, tmp_path, script)
    with pytest.raises(ValueError, match="bounded wait expired") as caught:
        cluster.setup(BUILT, SETUP_HEAD)
    text = str(caught.value)
    assert "last PostgreSQL readiness error" in text and "no response" in text, (
        "J6 readiness passed or lost its reason while TCP was refused"
    )
    assert not [args for args, kwargs in calls if socket_select(args, kwargs)], (
        "J6 readiness ran the socket query while TCP was refused"
    )
    assert cluster.setup_steps[-1] == {
        "step": "postgres-ready",
        "status": "FAILED",
        "seconds": cluster.setup_steps[-1]["seconds"],
    }


def test_postgres_readiness_passes_after_tcp_and_the_socket_both_answer(monkeypatch, tmp_path):
    refused = {"left": 3}

    def script(args, _kwargs):
        if pg_isready_call(args) and refused["left"]:
            refused["left"] -= 1
            return completed(args, 2, b"no response")

    monkeypatch.setattr(cluster_module.time, "sleep", lambda _s: None)
    cluster, calls = setup_cluster(monkeypatch, tmp_path, script)
    cluster.setup(BUILT, SETUP_HEAD)
    assert [row["step"] for row in cluster.setup_steps] == list(smoke.SETUP_STEPS)
    assert cluster.setup_diagnostics is None
    ready = [
        ("tcp" if pg_isready_call(args) else "socket")
        for args, kwargs in calls
        if pg_isready_call(args) or socket_select(args, kwargs)
    ]
    # Three refusals, then two consecutive passes, each a TCP check and then the socket query.
    assert ready == ["tcp"] * 3 + ["tcp", "socket", "tcp", "socket"]
    probe = next(args for args, _ in calls if pg_isready_call(args))
    assert probe == (
        "docker",
        "exec",
        cluster.postgres,
        "pg_isready",
        "-h",
        "127.0.0.1",
        "-p",
        "5432",
        "-U",
        "durable",
        "-d",
        "postgres",
    )


def test_postgres_readiness_needs_consecutive_successes(monkeypatch, tmp_path):
    """One lucky poll between failures is not readiness: a pass, a refusal, then two passes."""
    answers = iter([0, 2, 0, 0])

    def script(args, _kwargs):
        if pg_isready_call(args):
            return completed(args, next(answers), b"")

    monkeypatch.setattr(cluster_module.time, "sleep", lambda _s: None)
    cluster, calls = setup_cluster(monkeypatch, tmp_path, script)
    cluster.setup(BUILT, SETUP_HEAD)
    assert sum(pg_isready_call(args) for args, _ in calls) == 4, (
        "J6 readiness accepted a single success"
    )


def test_a_failing_socket_query_still_fails_readiness_after_tcp_answers(monkeypatch, tmp_path):
    def script(args, kwargs):
        if socket_select(args, kwargs):
            return completed(args, 2, b"", b"socket-gone-marker")

    monkeypatch.setattr(cluster_module, "READINESS_SECONDS", 1)
    cluster, _ = setup_cluster(monkeypatch, tmp_path, script)
    with pytest.raises(ValueError, match="socket-gone-marker"):
        cluster.setup(BUILT, SETUP_HEAD)


MIGRATION_VERSIONS = "\n".join(str(row["version"]) for row in overlay.migrations())


def database_script(*, fail_reset=None):
    """psql answers for `Cluster.database`, with a new database id per reset."""
    seen = {"resets": 0}

    def script(args, kwargs):
        if not (args[:2] == ("docker", "exec") and "psql" in args):
            return None
        sql = (kwargs.get("input") or b"").decode()
        if "DROP DATABASE" in sql:
            seen["resets"] += 1
            if fail_reset == seen["resets"]:
                return completed(
                    args,
                    2,
                    b"",
                    b'psql: error: connection to server on socket "/var/run/postgresql/'
                    b'.s.PGSQL.5432" failed: No such file or directory',
                )
        if "schema_migrations" in sql:
            return completed(args, 0, MIGRATION_VERSIONS.encode() + b"\n")
        if "count(*)" in sql:
            return completed(args, 0, b"0\n" * 8)
        if "pg_database" in sql:
            return completed(args, 0, str(16384 + seen["resets"]).encode() + b"\n")
        return None

    return script, seen


def real_smoke_run(monkeypatch, tmp_path, registration, script, docker=None):
    """`j6_smoke.main` over a real `Cluster` and a scripted process runner.

    `docker` models the Docker network and container rules the broker depends on; the
    default is a `kind` network that carries a user-configured subnet.
    """
    record, inventory = smoke_inventory(registration)
    recipe = planning.build_registration()  # reads git, which the scripted runner would answer
    docker = docker or FakeDocker(networks={"kind": {"subnet": "172.18.0.0/16"}})

    def combined(args, kwargs):
        answer = script(args, kwargs)
        return answer if answer is not None else docker(args, kwargs)

    cluster, calls = setup_cluster(monkeypatch, tmp_path / "real", combined)
    cluster.docker = docker
    cluster.kind_network = {
        "subnet": "172.18.0.0/16",
        "gateway": "172.18.0.1",
        "mtu": 1500,
        "occupied": [],
    }
    monkeypatch.setattr(smoke, "build_registration", lambda: recipe)
    cluster.build = lambda head, recipe: (dict(BUILT), record)
    monkeypatch.setattr(
        cluster, "pull_images", lambda images, head: cluster.images.update(inventory)
    )
    monkeypatch.setattr(smoke, "Cluster", lambda *_a: cluster)
    monkeypatch.setattr(
        smoke,
        "subprocess",
        SimpleNamespace(run=lambda *_a, **_k: SimpleNamespace(stdout=SETUP_HEAD + chr(10))),
    )
    monkeypatch.setattr(cluster_module.time, "sleep", lambda _s: None)
    output = tmp_path / "out" / "smoke.json"
    code = smoke.main(
        [
            "--scratch",
            str(tmp_path / "smoke-scratch"),
            "--output",
            str(output),
            "--work-seconds",
            "600",
        ]
    )
    return code, json.loads(output.read_bytes()), cluster, calls


def test_smoke_runs_the_post_setup_database_operations_and_records_each_step(
    monkeypatch, tmp_path, registration
):
    script, seen = database_script()
    code, report, cluster, calls = real_smoke_run(monkeypatch, tmp_path, registration, script)
    assert report["status"] == "PASS" and code == 0, report.get("error")
    assert [row["step"] for row in report["setup_steps"]] == [
        *smoke.SETUP_STEPS,
        *smoke.POST_SETUP_STEPS,
    ]
    assert {row["status"] for row in report["setup_steps"]} == {"ok"}
    assert seen["resets"] == 2, "J6 smoke did not reset the arm database twice"
    # Setup comes first; after the PostgreSQL start the smoke runs the broker and nothing else
    # that starts a container, pulls an image or needs an engine pod.
    run = next(i for i, (args, _) in enumerate(calls) if args[:2] == ("docker", "run"))
    drops = [
        i for i, (_, kwargs) in enumerate(calls) if b"DROP DATABASE" in (kwargs.get("input") or b"")
    ]
    assert len(drops) == 2 and run < drops[0] < drops[1]
    after = [args for args, _ in calls[run + 1 :]]
    assert not [args for args in after if kubectl_verb(args)]
    assert not [args for args in after if args[:2] == ("docker", "pull")]
    started = [args for args in after if args[:2] == ("docker", "run")]
    assert len(started) == 1 and cluster.kafka in started[0], "J6 smoke started something but Kafka"
    kafka_run = next(
        i
        for i, (args, _) in enumerate(calls)
        if args[:2] == ("docker", "run") and cluster.kafka in args
    )
    assert kafka_run > drops[1], "J6 smoke started the broker before the database resets"
    assert "setup_diagnostics" not in report


def test_smoke_skipping_the_post_setup_steps_fails_the_smoke(monkeypatch, tmp_path, registration):
    script, _ = database_script()
    monkeypatch.setattr(smoke, "post_setup", lambda cluster: None)
    code, report, _, _ = real_smoke_run(monkeypatch, tmp_path, registration, script)
    assert code == 1 and report["status"] == "FAIL", "J6 smoke accepted a missing post-setup step"
    assert "did not run every post-setup step" in report["error"]


def test_a_failing_post_setup_step_leaves_a_diagnosable_failed_smoke(
    monkeypatch, tmp_path, registration, capsys
):
    script, seen = database_script(fail_reset=1)
    code, report, cluster, _ = real_smoke_run(monkeypatch, tmp_path, registration, script)
    assert code == 1 and report["status"] == "FAIL"
    steps = {row["step"]: row["status"] for row in report["setup_steps"]}
    assert steps["postgres-ready"] == "ok" and steps["reset-namespace"] == "ok"
    assert steps["database-reset"] == "FAILED" and "database-recreate" not in steps
    assert "No such file or directory" in report["error"] and "psql" in report["error"]
    diag = report["setup_diagnostics"]
    assert diag["schema"] == planning.DIAGNOSTICS_SCHEMA and diag["error_type"] == "CommandError"
    assert [row["name"] for row in diag["commands"]][-1] == "postgres-log"
    assert {row["step"] for row in diag["steps"]} >= {"postgres-ready", "database-reset"}
    assert report["cleanup"]["verified"], "J6 smoke did not tear down after a post-setup failure"
    assert "--- postgres-log:" in capsys.readouterr().out
    assert seen["resets"] == 1


def test_a_runner_signal_during_a_post_setup_step_skips_the_probes(
    monkeypatch, tmp_path, registration
):
    script, _ = database_script()
    cluster_stop = smoke.SmokeStop("J6 smoke stopped by SIGTERM", diagnose=False)

    def raising(args, kwargs):
        if b"DROP DATABASE" in (kwargs.get("input") or b""):
            raise cluster_stop
        return script(args, kwargs)

    code, report, _, _ = real_smoke_run(monkeypatch, tmp_path, registration, raising)
    assert code == 1 and report["status"] == "FAIL"
    assert "setup_diagnostics" not in report, "J6 smoke probed after a runner stop"
    assert report["error"] == "SmokeStop: J6 smoke stopped by SIGTERM"


# R548 ----------------------------------------------------------------------

NO_IP_MESSAGE = (
    "docker: Error response from daemon: user specified IP address is supported only "
    "when connecting to networks with user configured subnets"
)


class FakeDocker:
    """The Docker and kind rules that the kind network and the broker depend on.

    The rule that failed `j6-q3` is modelled exactly: `docker run --ip` is refused (exit
    125) on a network whose subnet was not configured by the user, which is the kind that
    `kind create cluster` makes when none exists. Containers, networks and their members
    are tracked, so removing a network that still has a member fails as Docker does.
    """

    def __init__(self, networks=None, node=None):
        self.networks = {}
        self.containers = {}
        self.node = node
        self.events = []
        for name, spec in (networks or {}).items():
            self.add_network(name, **spec)

    def add_network(self, name, subnet, user=True, options=None):
        net = ipaddress.ip_network(subnet)
        self.networks[name] = {
            "Name": name,
            "Id": "id-" + name,
            "Options": options or {},
            "IPAM": {"Config": [{"Subnet": subnet, "Gateway": str(next(net.hosts()))}]},
            "user": user,
            "members": {},
        }

    def subnet(self, name):
        return ipaddress.ip_network(self.networks[name]["IPAM"]["Config"][0]["Subnet"])

    def attach(self, network, name, ip=None):
        members = self.networks[network]["members"]
        net = self.subnet(network)
        taken = set(members.values()) | {self.networks[network]["IPAM"]["Config"][0]["Gateway"]}
        ip = ip or next(str(host) for host in net.hosts() if str(host) not in taken)
        members[name] = ip
        self.containers[name] = network
        return ip

    def detach(self, name):
        network = self.containers.pop(name, None)
        if network in self.networks:
            self.networks[network]["members"].pop(name, None)

    def describe(self, name):
        net = self.networks[name]
        listing = {
            k: {"Name": k, "IPv4Address": f"{v}/{self.subnet(name).prefixlen}"}
            for k, v in net["members"].items()
        }
        return {k: v for k, v in net.items() if k not in ("user", "members")} | {
            "Containers": listing
        }

    def network(self, args):
        verb = args[2]
        if verb == "ls":
            names = [
                n["Name"] if args[4] == "{{.Name}}" else n["Id"] for n in self.networks.values()
            ]
            return completed(args, 0, "".join(f"{n}\n" for n in names).encode())
        if verb == "inspect":
            found = [
                self.describe(n["Name"])
                for n in self.networks.values()
                if n["Name"] in args[3:] or n["Id"] in args[3:]
            ]
            if not found:
                return completed(args, 1, b"[]", b"Error: No such network: " + args[-1].encode())
            return completed(args, 0, json.dumps(found).encode())
        if verb == "create":
            name = args[-1]
            if name in self.networks:
                return completed(args, 1, b"", b"network with name already exists")
            options = dict(
                item.split("=", 1)
                for flag, item in zip(args, args[1:], strict=False)
                if flag == "-o"
            )
            self.add_network(
                name,
                args[args.index("--subnet") + 1],
                options={k: v for k, v in options.items() if k.endswith("driver.mtu")},
            )
            assert (
                self.networks[name]["IPAM"]["Config"][0]["Gateway"]
                == args[args.index("--gateway") + 1]
            )
            self.events.append(("network-create", name))
            return completed(args, 0, b"id\n")
        if verb == "rm":
            name = args[3]
            if self.networks[name]["members"]:
                return completed(
                    args, 1, b"", b"error while removing network: has active endpoints"
                )
            del self.networks[name]
            self.events.append(("network-rm", name))
            return completed(args, 0, b"kind\n")
        return None

    def run(self, args):
        name = args[args.index("--name") + 1]
        network = args[args.index("--network") + 1]
        ip = args[args.index("--ip") + 1] if "--ip" in args else None
        if ip and not self.networks[network]["user"]:
            return completed(args, 125, b"", NO_IP_MESSAGE.encode())
        if ip and (
            ipaddress.ip_address(ip) not in self.subnet(network)
            or ip in self.networks[network]["members"].values()
        ):
            return completed(args, 125, b"", b"Invalid address " + ip.encode())
        self.attach(network, name, ip)
        self.events.append(("run", name, network, ip))
        return completed(args, 0, b"container-id\n")

    def __call__(self, args, kwargs):
        if args[:2] == ("docker", "network"):
            return self.network(args)
        if args[0] == "openssl":
            for flag, path in zip(args, args[1:], strict=False):
                if flag in ("-keyout", "-out"):
                    Path(path).write_bytes(b"pem")
            return completed(args)
        if args[:2] == ("docker", "run"):
            return self.run(args)
        if args[:2] == ("docker", "ps"):
            return completed(args, 0, "".join(f"{n}\n" for n in self.containers).encode())
        if args[:3] == ("docker", "rm", "-fv"):
            self.detach(args[3])
            self.events.append(("rm", args[3]))
            return completed(args)
        if args[:3] == ("docker", "volume", "ls"):
            return completed(args)
        if args[0].endswith("kind") and args[1:3] == ("create", "cluster"):
            if "kind" not in self.networks:
                self.add_network("kind", "172.31.0.0/16", user=False)
            self.attach("kind", self.node)
            self.events.append(("kind-create", self.node))
            return completed(args)
        if args[0].endswith("kind") and args[1:3] == ("delete", "cluster"):
            self.detach(self.node)
            self.events.append(("kind-delete", self.node))
            return completed(args)
        if args[:2] == ("docker", "inspect") and args[2] == self.node:
            network = self.containers[self.node]
            info = {
                "Image": "sha256:" + "9" * 64,
                "NetworkSettings": {
                    "Networks": {
                        network: {
                            "Gateway": self.networks[network]["IPAM"]["Config"][0]["Gateway"],
                            "IPAddress": self.networks[network]["members"][self.node],
                        }
                    }
                },
            }
            return completed(args, 0, json.dumps([info]).encode())
        if args[:3] == ("docker", "image", "inspect"):
            digest = cluster_module.image_digest(cluster_module.LOCK["node"])
            return completed(args, 0, json.dumps([{"RepoDigests": ["node@" + digest]}]).encode())
        return None


def docker_cluster(monkeypatch, tmp_path, docker):
    """A real `Cluster` whose Docker and kind commands are answered by `docker`."""
    cluster = cluster_module.Cluster(tmp_path / "scratch", "42")
    cluster.scratch.mkdir(parents=True)
    docker.node = cluster.node
    calls = []

    def runner(args, **kwargs):
        calls.append(tuple(args))
        answer = docker(tuple(args), kwargs)
        return answer if answer is not None else completed(args)

    monkeypatch.setattr(subprocess, "run", runner)
    return cluster, calls


def calls_of(calls, *prefix):
    return [i for i, args in enumerate(calls) if args[: len(prefix)] == prefix]


def kind_create_index(calls):
    return next(
        i for i, args in enumerate(calls) if args[0].endswith("kind") and args[1] == "create"
    )


def test_the_kind_network_is_created_with_an_explicit_subnet_before_kind_runs(
    monkeypatch, tmp_path
):
    docker = FakeDocker()
    cluster, calls = docker_cluster(monkeypatch, tmp_path, docker)
    cluster.create_node()
    made = calls_of(calls, "docker", "network", "create")
    assert len(made) == 1, "J6 did not create the kind network before kind"
    assert made[0] < kind_create_index(calls), "J6 created the kind network after kind"
    assert calls[made[0]][3:] == (
        "-d",
        "bridge",
        "--subnet",
        "172.18.0.0/16",
        "--gateway",
        "172.18.0.1",
        "-o",
        "com.docker.network.bridge.enable_ip_masquerade=true",
        "-o",
        "com.docker.network.driver.mtu=1500",
        "kind",
    )
    assert docker.networks["kind"]["user"] is True
    assert cluster.kind_network == {
        "subnet": "172.18.0.0/16",
        "gateway": "172.18.0.1",
        "mtu": 1500,
        "occupied": [],
    }
    assert cluster.kind_network_created and not cluster.existing_kind_network
    assert cluster.bootstrap_started


def test_the_kind_subnet_avoids_existing_networks_and_follows_the_bridge_mtu(monkeypatch, tmp_path):
    docker = FakeDocker(
        networks={
            "bridge": {
                "subnet": "172.17.0.0/16",
                "user": False,
                "options": {"com.docker.network.driver.mtu": "1400"},
            },
            "other": {"subnet": "172.18.0.0/16"},
            "third": {"subnet": "172.19.1.0/24"},
        }
    )
    cluster, calls = docker_cluster(monkeypatch, tmp_path, docker)
    cluster.create_node()
    made = calls[calls_of(calls, "docker", "network", "create")[0]]
    assert made[made.index("--subnet") + 1] == "172.20.0.0/16"
    assert made[made.index("--gateway") + 1] == "172.20.0.1"
    assert "com.docker.network.driver.mtu=1400" in made
    assert cluster.kind_network["occupied"] == ["172.17.0.0/16", "172.18.0.0/16", "172.19.1.0/24"]
    assert docker.subnet("kind") == ipaddress.ip_network("172.20.0.0/16")


def test_no_free_private_subnet_stops_before_kind_with_a_clear_error(monkeypatch, tmp_path):
    docker = FakeDocker(
        networks={"wide": {"subnet": "172.16.0.0/12"}, "other": {"subnet": "10.200.0.0/13"}}
    )
    cluster, calls = docker_cluster(monkeypatch, tmp_path, docker)
    with pytest.raises(ValueError, match="no free private /16 for the kind network"):
        cluster.create_node()
    assert not calls_of(calls, "docker", "network", "create")
    assert not [args for args in calls if args[0].endswith("kind")]
    assert not cluster.kind_network_created


def test_an_existing_kind_network_is_reused_and_never_created_or_removed(monkeypatch, tmp_path):
    docker = FakeDocker(networks={"kind": {"subnet": "172.22.0.0/16", "user": False}})
    cluster, calls = docker_cluster(monkeypatch, tmp_path, docker)
    cluster.create_node()
    assert not calls_of(calls, "docker", "network", "create"), "J6 recreated an existing network"
    assert cluster.existing_kind_network and not cluster.kind_network_created
    assert cluster.kind_network is None
    result = cluster.teardown()
    assert "kind" in docker.networks, "J6 teardown removed a kind network it did not create"
    assert not calls_of(calls, "docker", "network", "rm")
    assert result["verified"], result


def test_teardown_removes_the_kind_network_it_created_after_the_node_and_broker(
    monkeypatch, tmp_path
):
    docker = FakeDocker()
    cluster, calls = docker_cluster(monkeypatch, tmp_path, docker)
    cluster.create_node()
    cluster.broker("exec-1", "group-password-1")
    result = cluster.teardown()
    assert result["verified"], result
    assert "kind" not in docker.networks, "J6 left the kind network it created"
    events = [event[:2] for event in docker.events]
    assert events.index(("rm", cluster.kafka)) < events.index(("kind-delete", cluster.node))
    assert events.index(("kind-delete", cluster.node)) < events.index(("network-rm", "kind"))


def test_a_network_that_cannot_be_removed_is_a_diagnosable_unverified_teardown(
    monkeypatch, tmp_path
):
    docker = FakeDocker()
    cluster, _ = docker_cluster(monkeypatch, tmp_path, docker)
    cluster.create_node()
    docker.attach("kind", "j6-stranger")
    result = cluster.teardown()
    assert not result["verified"] and "active endpoints" in " ".join(result["errors"])


def test_the_broker_takes_its_static_address_inside_the_created_subnet(monkeypatch, tmp_path):
    docker = FakeDocker()
    cluster, calls = docker_cluster(monkeypatch, tmp_path, docker)
    cluster.create_node()
    address, _ = cluster.broker("exec-1", "group-password-1")
    run = calls[calls_of(calls, "docker", "run")[0]]
    assert run[run.index("--network") + 1] == "kind" and run[run.index("--ip") + 1] == address
    assert ipaddress.ip_address(address) in ipaddress.ip_network(cluster.kind_network["subnet"])
    assert address not in (
        cluster.kind_network["gateway"],
        docker.networks["kind"]["members"][cluster.node],
    )
    assert ("run", cluster.kafka, "kind", address) in docker.events


def test_without_the_created_network_the_broker_start_is_refused_as_in_j6_q3(monkeypatch, tmp_path):
    """The failure that R548 records: kind's own network has no user-configured subnet."""
    docker = FakeDocker()
    cluster, _ = docker_cluster(monkeypatch, tmp_path, docker)
    monkeypatch.setattr(cluster, "create_kind_network", lambda: None)
    cluster.create_node()
    assert docker.networks["kind"]["user"] is False
    with pytest.raises(cluster_module.CommandError, match="user configured subnets") as caught:
        cluster.broker("exec-1", "group-password-1")
    assert "--ip" in str(caught.value) and "docker run" in str(caught.value)


def test_the_smoke_runs_the_broker_and_records_the_step_and_the_network(
    monkeypatch, tmp_path, registration
):
    script, seen = database_script()
    code, report, cluster, calls = real_smoke_run(monkeypatch, tmp_path, registration, script)
    assert report["status"] == "PASS" and code == 0, report.get("error")
    steps = {row["step"]: row for row in report["setup_steps"]}
    assert "broker-start" in steps, "J6 smoke did not start the broker"
    assert steps["broker-start"]["status"] == "ok" and steps["broker-start"]["seconds"] >= 0
    assert [row["step"] for row in report["setup_steps"]][-1] == "broker-start"
    address = report["broker"]["address"]
    assert ("run", cluster.kafka, "kind", address) in cluster.docker.events, (
        "J6 smoke did not start the broker"
    )
    # The broker is torn down with the rest, and the smoke never reaches the engine pods.
    assert cluster.kafka not in cluster.docker.containers and report["cleanup"]["verified"]
    topics = [args for args, _ in calls if "--create" in args and "--topic" in args]
    assert len(topics) == len(cluster_module.TOPICS)


def test_a_failing_broker_start_leaves_a_diagnosable_failed_smoke(
    monkeypatch, tmp_path, registration, capsys
):
    # kind's own network (no user-configured subnet): the refusal that j6-q3 recorded.
    docker = FakeDocker(networks={"kind": {"subnet": "172.18.0.0/16", "user": False}})
    script, _ = database_script()
    code, report, cluster, _ = real_smoke_run(monkeypatch, tmp_path, registration, script, docker)
    assert code == 1 and report["status"] == "FAIL"
    steps = {row["step"]: row["status"] for row in report["setup_steps"]}
    assert steps["database-recreate"] == "ok" and steps["broker-start"] == "FAILED"
    assert "user configured subnets" in report["error"] and "--ip" in report["error"]
    diag = report["setup_diagnostics"]
    names = [row["name"] for row in diag["commands"]]
    assert names[-3:] == ["postgres-log", "kafka-log", "kind-network"], names
    assert diag["error_type"] == "CommandError"
    assert report["cleanup"]["verified"], "J6 smoke did not tear down after a broker failure"
    log = capsys.readouterr().out
    assert "--- kafka-log:" in log and "--- kind-network:" in log


# ---------------------------------------------------------------------------
# R549: a pod that restarted or is not Ready leaves its last termination and the tail of
# its previous log in the packet and the stop text; the zero-restart rule is unchanged.
# ---------------------------------------------------------------------------

RESTART_LISTING = (
    "api-6d8f\tRunning\ttrue\t0\n"
    "witness-5b7c\tRunning\ttrue\t1\n"
    "consumer-9a1e\tPending\t\t\n"
    "task-2c4d\tRunning\ttrue true\t0 0\n"
)


def restart_status(restarts, message="start failed"):
    return json.dumps(
        [
            {
                "name": "witness",
                "ready": True,
                "restartCount": restarts,
                "imageID": "docker.io/library/witness@sha256:" + "a" * 64,
                "containerID": "containerd://" + "b" * 64,
                "state": {"running": {"startedAt": "2026-12-05T10:00:10Z"}},
                "lastState": {
                    "terminated": {
                        "reason": "Error",
                        "exitCode": 1,
                        "message": message,
                        "startedAt": "2026-12-05T10:00:00Z",
                        "finishedAt": "2026-12-05T10:00:05Z",
                        "containerID": "containerd://" + "c" * 64,
                    }
                },
            }
        ]
    ).encode()


def restart_script(password, *, listing=RESTART_LISTING, logs=None, seen=None):
    def script(args, _kwargs):
        if seen is not None:
            seen.append(args)
        if "get" in args and "pods" in args:
            return completed(args, 0, listing.encode())
        if "get" in args and "pod" in args and "witness-5b7c" in args:
            return completed(
                args,
                0,
                restart_status(
                    1,
                    "start failed for " + password + chr(10) + "authorization header was rejected",
                ),
            )
        if "get" in args and "pod" in args and "consumer-9a1e" in args:
            waiting = [{"name": "consumer", "ready": False, "restartCount": 0}]
            waiting[0]["state"] = {"waiting": {"reason": "ImagePullBackOff"}}
            return completed(args, 0, json.dumps(waiting).encode())
        if "logs" in args:
            if logs is not None:
                return logs(args)
            body = (
                b"J6 witness startup database attempt 1 failed, retrying in 500ms: refused\n"
                b"witness: SASL authentication failed\n"
                b"config password=" + password.encode() + b"\n"
                b"dial tcp 10.0.0.9:9093: i/o timeout " + password.encode() + b"\n"
            )
            return completed(args, 0, body)
        return None

    return script


def restart_cluster(monkeypatch, tmp_path, **options):
    holder, seen = {}, []

    def script(args, kwargs):
        return restart_script(holder["cluster"].password, seen=seen, **options)(args, kwargs)

    cluster, calls = setup_cluster(monkeypatch, tmp_path, script)
    holder["cluster"] = cluster
    cluster.namespace = "j6-q4"
    return cluster, seen


def test_a_restarted_pod_yields_its_last_termination_and_previous_log(monkeypatch, tmp_path):
    cluster, seen = restart_cluster(monkeypatch, tmp_path)
    record = cluster.restart_evidence()
    assert record["schema"] == planning.RESTARTS_SCHEMA
    by_pod = {row["pod"]: row for row in record["pods"]}
    # Healthy pods are not listed; a restarted pod is listed first.
    assert set(by_pod) == {"witness-5b7c", "consumer-9a1e"}, (
        "J6 restart evidence skipped a restarted pod"
    )
    assert record["pods"][0]["pod"] == "witness-5b7c"
    witness = by_pod["witness-5b7c"]
    assert witness["container"] == "witness" and witness["restart_count"] == 1
    assert witness["ready"] is True and witness["phase"] == "Running"
    assert witness["terminated"]["reason"] == "Error", "J6 restart evidence lost lastState"
    assert witness["terminated"]["exit_code"] == 1, "J6 restart evidence lost the exit code"
    assert witness["terminated"]["started_at"] == "2026-12-05T10:00:00Z"
    assert witness["terminated"]["finished_at"] == "2026-12-05T10:00:05Z"
    assert "SASL authentication failed" in witness["previous_log"], (
        "J6 restart evidence lost the previous container's log"
    )
    # A pod that never restarted has no previous log to ask for.
    waiting = by_pod["consumer-9a1e"]
    assert waiting["waiting_reason"] == "ImagePullBackOff" and "previous_log" not in waiting
    logs = [args for args in seen if "logs" in args]
    assert len(logs) == 1 and "--tail=200" in logs[0]
    assert "--previous" in logs[0], "J6 restart evidence did not read the previous container log"
    assert all(not any(a == "describe" for a in args) for args in seen)
    # Fields are an allowlist: container and image identifiers are not copied.
    assert "containerd://" not in json.dumps(record) and "sha256:" not in json.dumps(record)


def test_restart_evidence_redacts_secrets_in_messages_and_previous_logs(monkeypatch, tmp_path):
    cluster, _ = restart_cluster(monkeypatch, tmp_path)
    record = cluster.restart_evidence()
    text = json.dumps(record) + "\n".join(cluster_module.restart_summary(record))
    assert not leaks(text, cluster.password), "J6 restart evidence leaked a credential"
    assert cluster_module.REDACTED in text
    witness = record["pods"][0]
    assert cluster_module.REDACTED in witness["terminated"]["message"]
    assert "authorization header" not in witness["terminated"]["message"], (
        "J6 restart evidence published a credential-like message line"
    )
    assert cluster_module.WITHHELD in witness["terminated"]["message"]
    assert "i/o timeout" in witness["previous_log"]
    # A line that looks like a credential is replaced, not published, even in a message.
    assert cluster_module.WITHHELD in witness["previous_log"]
    assert "password=" not in witness["previous_log"]
    assert cluster_module.withhold(cluster_module.clip("token=abc12345", 100)) == (
        cluster_module.WITHHELD
    )


def test_restart_summary_names_the_pod_reason_exit_code_and_last_log_line(monkeypatch, tmp_path):
    cluster, _ = restart_cluster(monkeypatch, tmp_path)
    lines = cluster_module.restart_summary(cluster.restart_evidence())
    assert lines[0].startswith("J6 pod witness-5b7c container witness: phase Running")
    assert "restarts 1" in lines[0] and "reason Error, exit code 1" in lines[0]
    assert "last log line: dial tcp 10.0.0.9:9093: i/o timeout" in lines[0]
    assert "waiting ImagePullBackOff" in lines[1]
    assert all(len(line) <= cluster_module.RESTART_SUMMARY_CHARS for line in lines)


def test_restart_evidence_is_none_for_healthy_pods_and_records_a_failed_listing(
    monkeypatch, tmp_path
):
    healthy = "api-6d8f\tRunning\ttrue\t0\ntask-2c4d\tRunning\ttrue true\t0 0\n"
    cluster, seen = restart_cluster(monkeypatch, tmp_path / "a", listing=healthy)
    assert cluster.restart_evidence() is None
    assert len(seen) == 1, "J6 restart evidence probed a healthy namespace"

    def script(args, _kwargs):
        return completed(args, 1, b"", b"the server is down")

    broken, _ = setup_cluster(monkeypatch, tmp_path / "b", script)
    broken.namespace = "j6-q4"
    record = broken.restart_evidence()
    assert record["pods"] == [] and "the server is down" in record["error"]


def test_a_missing_previous_log_is_recorded_not_raised(monkeypatch, tmp_path):
    def gone(args):
        return completed(args, 1, b'previous terminated container "witness" not found')

    cluster, _ = restart_cluster(monkeypatch, tmp_path, logs=gone)
    row = cluster.restart_evidence()["pods"][0]
    assert row["previous_log"] == "" and "not found" in row["log_error"]
    assert row["terminated"]["exit_code"] == 1


def test_restart_evidence_is_bounded_in_rows_and_text(monkeypatch, tmp_path):
    listing = "".join(f"pod-{i}\tRunning\ttrue\t2\n" for i in range(40))

    def status(args, kwargs):
        if "jsonpath={.status.containerStatuses}" in args:
            return completed(args, 0, restart_status(2, "m" * 3_900))
        return None

    holder = {}

    def script(args, kwargs):
        if (got := status(args, kwargs)) is not None:
            return got
        return restart_script(
            holder["cluster"].password,
            listing=listing,
            logs=lambda a: completed(a, 0, b"x" * 400_000),
        )(args, kwargs)

    cluster, _ = setup_cluster(monkeypatch, tmp_path, script)
    holder["cluster"] = cluster
    cluster.namespace = "j6-q4"
    record = cluster.restart_evidence()
    assert len(record["pods"]) == planning.RESTART_ROWS
    for row in record["pods"]:
        assert len(row["terminated"]["message"]) <= planning.RESTART_MESSAGE_CHARS
        assert len(row["previous_log"]) <= planning.DIAGNOSTIC_FIELD_CHARS
    assert len(json.dumps(record)) < planning.DIAGNOSTIC_MEMBER_BYTES
    results.verify_restarts(record)


def test_restart_evidence_stops_at_its_time_budget(monkeypatch, tmp_path):
    cluster, seen = restart_cluster(monkeypatch, tmp_path)
    clock = iter([0.0])
    monkeypatch.setattr(cluster_module.time, "monotonic", lambda: next(clock, 1000.0))
    record = cluster.restart_evidence()
    assert record["pods"] == [] and "budget exhausted" in record["error"]
    assert not seen, "J6 restart evidence ran a command past its time budget"


def restarted_job(monkeypatch, tmp_path, registration, **options):
    """A failed job whose cluster still has a restarted witness pod when it stops."""
    job = failing_setup(monkeypatch, tmp_path / "job", registration, "J6 pod identity")
    cluster, seen = restart_cluster(monkeypatch, tmp_path / "real", **options)
    job.cluster.namespace = cluster.namespace
    job.cluster.restart_evidence = functools.partial(
        cluster_module.Cluster.restart_evidence, cluster
    )
    return job, cluster, seen


def test_a_restart_is_in_the_packet_and_the_stop_text(monkeypatch, tmp_path, registration):
    job, cluster, _ = restarted_job(monkeypatch, tmp_path, registration)
    error = ValueError("RUNNING_POD_IDENTITY: ('kafka', 'witness', 51521225)")
    campaign, summary = results.read_packet(finish(job, monkeypatch, error))
    assert campaign["status"] == "FAIL"
    lines = campaign["stop"].split("\n")
    assert lines[0] == "RUNNING_POD_IDENTITY: ('kafka', 'witness', 51521225)"
    assert any(
        "pod witness-5b7c container witness" in line and "reason Error, exit code 1" in line
        for line in lines[1:]
    ), "J6 stop text lacks the restart summary"
    assert not leaks(campaign["stop"], cluster.password)
    # The ledger keeps the first line of the stop only.
    reasons = [row["reason"] for row in campaign["cell_ledger"].values()]
    assert reasons and all("\n" not in r and r.startswith("RUNNING_POD_IDENTITY") for r in reasons)
    with zipfile.ZipFile(job.args.output.parent / "j6.zip") as packed:
        member = next(n for n in packed.namelist() if n.endswith("/pod-restarts.json"))
        kept = json.loads(packed.read(member))
        index = json.loads(
            packed.read(next(n for n in packed.namelist() if n.endswith("index.json")))
        )
    assert "pod-restarts.json" in index["files"]
    assert kept["pods"][0]["pod"] == "witness-5b7c" and kept["pods"][0]["restart_count"] == 1
    assert kept["pods"][0]["terminated"]["exit_code"] == 1
    assert "SASL authentication failed" in kept["pods"][0]["previous_log"]
    assert not leaks(json.dumps(kept), cluster.password)


def test_restart_evidence_is_not_captured_before_a_cluster_exists(
    monkeypatch, tmp_path, registration
):
    job, _, seen = restarted_job(monkeypatch, tmp_path, registration)
    job.cluster.namespace = None
    campaign, _ = results.read_packet(finish(job, monkeypatch, ValueError("J6 pod identity")))
    assert not seen and campaign["stop"] == "J6 pod identity"
    assert not (job.path / "pod-restarts.json").exists()


def test_restart_evidence_is_not_captured_for_a_run_without_an_error(
    monkeypatch, tmp_path, registration
):
    job, _, seen = restarted_job(monkeypatch, tmp_path, registration)
    monkeypatch.setattr(hosted, "command", lambda *_a, **_k: b"f" * 40 + bytes([10]))
    job.finalize(None)
    assert not seen, "J6 captured restart evidence for a run that passed its checks"
    assert not (job.path / "pod-restarts.json").exists()


def test_a_failing_restart_capture_never_blocks_teardown_or_the_packet(
    monkeypatch, tmp_path, registration
):
    job = failing_setup(monkeypatch, tmp_path, registration, "J6 pod identity")
    job.cluster.namespace = "j6-q4"

    def broken():
        raise OSError("kubectl vanished")

    job.cluster.restart_evidence = broken
    campaign, _ = results.read_packet(finish(job, monkeypatch, ValueError("J6 pod identity")))
    assert campaign["status"] == "FAIL" and campaign["stop"] == "J6 pod identity"
    assert "kubectl vanished" in campaign["restart_evidence_error"]
    assert "teardown" in job.cluster.events


def sample_restarts():
    return {
        "schema": planning.RESTARTS_SCHEMA,
        "pods": [
            {
                "pod": "witness-5b7c",
                "container": "witness",
                "phase": "Running",
                "ready": True,
                "restart_count": 1,
                "terminated": {
                    "reason": "Error",
                    "exit_code": 1,
                    "message": "m",
                    "started_at": "2026-12-05T10:00:00Z",
                    "finished_at": "2026-12-05T10:00:05Z",
                },
                "previous_log": "SASL authentication failed",
            }
        ],
    }


def test_the_reader_accepts_restart_evidence_only_on_a_failed_bounded_packet(
    tmp_path, registration
):
    campaign, _ = results.read_packet(
        packet(
            tmp_path / "ok",
            registration,
            with_diagnostics(sample_restarts(), "pod-restarts.json"),
            status="FAIL",
        )
    )
    assert campaign["status"] == "FAIL"
    long = "x" * (planning.DIAGNOSTIC_FIELD_CHARS + 1)
    bad = sample_restarts()
    refused = {
        "a passing packet": (
            sample_restarts(),
            {},
            "passing packet holds pod restart evidence",
        ),
        "a wrong schema": (
            sample_restarts() | {"schema": "other"},
            {"status": "FAIL"},
            "pod restart evidence is malformed",
        ),
        "an unknown member key": (
            sample_restarts() | {"extra": 1},
            {"status": "FAIL"},
            "pod restart evidence is malformed",
        ),
        "too many rows": (
            sample_restarts() | {"pods": sample_restarts()["pods"] * (planning.RESTART_ROWS + 1)},
            {"status": "FAIL"},
            "pod restart evidence is malformed",
        ),
        "an unknown row key": (
            {**bad, "pods": [{**bad["pods"][0], "env": "x"}]},
            {"status": "FAIL"},
            "unbounded, unknown or non-text field",
        ),
        "an oversized log": (
            {**bad, "pods": [{**bad["pods"][0], "previous_log": long}]},
            {"status": "FAIL"},
            "unbounded, unknown or non-text field",
        ),
        "a non-integer exit code": (
            {
                **bad,
                "pods": [
                    {
                        **bad["pods"][0],
                        "terminated": {**bad["pods"][0]["terminated"], "exit_code": "1"},
                    }
                ],
            },
            {"status": "FAIL"},
            "unbounded, unknown or non-text field",
        ),
        "an unknown terminated key": (
            {
                **bad,
                "pods": [
                    {**bad["pods"][0], "terminated": {**bad["pods"][0]["terminated"], "env": 1}}
                ],
            },
            {"status": "FAIL"},
            "unbounded, unknown or non-text field",
        ),
        "a non-boolean ready": (
            {**bad, "pods": [{**bad["pods"][0], "ready": "yes"}]},
            {"status": "FAIL"},
            "unbounded, unknown or non-text field",
        ),
        "a negative restart count": (
            {**bad, "pods": [{**bad["pods"][0], "restart_count": -1}]},
            {"status": "FAIL"},
            "unbounded, unknown or non-text field",
        ),
    }
    for number, (label, (value, options, message)) in enumerate(refused.items()):
        with pytest.raises(ValueError, match=message):
            results.read_packet(
                packet(
                    tmp_path / f"r{number}",
                    registration,
                    with_diagnostics(value, "pod-restarts.json"),
                    **options,
                )
            )
        assert label
    with pytest.raises(ValueError, match="failed-before-seal record"):
        results.read_packet(
            packet(
                tmp_path / "unsealed",
                registration,
                lambda files: (
                    before_seal()(files),
                    with_diagnostics(sample_restarts(), "pod-restarts.json")(files),
                ),
            )
        )


def test_the_cap_stop_packet_keeps_the_restart_evidence(tmp_path, monkeypatch, registration):
    cap = 150_000
    monkeypatch.setattr(hosted, "PACKET_CAP", cap)
    monkeypatch.setattr(results, "PACKET_CAP", cap)

    def oversized(files):
        stream = b"".join(
            hashlib.sha256(bytes([i % 251, i // 251])).digest() for i in range(12_000)
        )
        files["samples.bin"] = stream
        files["pod-restarts.json"] = sample_restarts()

    with pytest.raises(ValueError, match="compressed evidence budget stop"):
        packet(tmp_path, registration, oversized, status="FAIL")
    with zipfile.ZipFile(tmp_path / "packet.zip") as archive:
        members = {name.rsplit("/", 1)[-1] for name in archive.namelist()}
    assert "pod-restarts.json" in members, "J6 cap stop packet dropped the restart evidence"
    assert "samples.bin" not in members
    assert results.read_packet(tmp_path / "packet.zip")[0]["status"] == "FAIL"


class ClockHarness:
    """A fake monotonic clock and witness clock for Observer.event_clock."""

    EPOCH_NS = 1_800_000_000 * 10**9

    def __init__(self, monkeypatch, *, latencies=(0.0, 0.0), overshoot=0.0):
        self.now = 100.0
        self.latencies = list(latencies)
        self.overshoot = overshoot
        self.order = []
        self.observer = observe.Observer(None, None, "token")
        self.observer.get = self.get
        monkeypatch.setattr(
            observe,
            "time",
            SimpleNamespace(monotonic=lambda: self.now, sleep=self.sleep, time_ns=lambda: 0),
        )

    def stamp(self):
        ns = self.EPOCH_NS + int(round(self.now * 10**9))
        whole, fraction = divmod(ns, 10**9)
        text = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(whole))
        return f"{text}.{fraction:09d}Z"

    def sleep(self, seconds):
        self.order.append("sleep")
        self.now += seconds + self.overshoot

    def get(self, operation, *, timeout=5.5, **query):
        assert operation == "clock"
        self.order.append("get")
        self.now += self.latencies.pop(0)
        return {"value": self.stamp()}

    def action(self):
        self.order.append("action")


def clock_failure_text(call):
    try:
        call()
    except ValueError as err:
        return str(err)
    pytest.fail("J6 event clock accepted a failing command bracket")


def test_event_clock_lower_read_follows_the_sleep_to_a_distant_target(monkeypatch):
    harness = ClockHarness(monkeypatch)
    target = harness.now + 5
    result = harness.observer.event_clock(target, harness.action, "restart-scale-up")
    assert harness.order[0] == "sleep", "J6 event clock lower read preceded the sleep"
    assert harness.order.index("get") > harness.order.index("sleep")
    lo, hi = observe.bracket(result)
    assert hi - lo <= planning.SECOND, "J6 event clock bracket spans the sleep"
    assert lo >= harness.EPOCH_NS + int(target * 10**9), "J6 event clock lower read predates target"
    assert result["monotonic"] == target
    assert result["target"] == target
    assert result["db_lower"] <= result["db_upper"]


def test_event_clock_without_a_target_skips_the_sleep(monkeypatch):
    harness = ClockHarness(monkeypatch)
    result = harness.observer.event_clock(None, harness.action)
    assert "sleep" not in harness.order
    assert result["target"] is None
    assert harness.order.count("get") == 2


def test_event_clock_names_the_command_and_values_when_the_bracket_is_wide(monkeypatch):
    harness = ClockHarness(monkeypatch, latencies=(0.0, 1.25))
    target = harness.now + 5
    text = clock_failure_text(
        lambda: harness.observer.event_clock(target, harness.action, "restart-scale-up")
    )
    assert text.startswith("J6 command clock bracket or target bound failed"), text
    assert "event=restart-scale-up" in text, "J6 event clock failure omits the event"
    assert "width_ns=1250000000" in text, "J6 event clock failure omits the bracket width"
    assert "late_s=0.000000" in text, "J6 event clock failure omits the dispatch lateness"
    assert f"db_lower={harness.stamp()[:13]}" in text
    assert "db_upper=" in text
    assert len(text) < 400


def test_event_clock_fails_when_dispatch_is_more_than_a_second_late(monkeypatch):
    harness = ClockHarness(monkeypatch, overshoot=2.0)
    target = harness.now + 5

    def named_action():
        harness.order.append("action")

    text = clock_failure_text(lambda: harness.observer.event_clock(target, named_action))
    assert "late_s=2.000000" in text, text
    assert "event=named_action" in text, "J6 event clock failure omits the default event name"
    assert "width_ns=0" in text


def test_event_clock_bounds_a_hostile_label_and_stamp_in_its_failure(monkeypatch):
    text = observe.clock_failure(
        "x" * 500, 2 * planning.SECOND, 0.5, {"db_lower": "y" * 500, "db_upper": "z" * 500}
    )
    assert len(text) < 400
    assert "late_s=0.500000" in text
    assert "late_s=none" in observe.clock_failure(
        "none", 0, None, {"db_lower": "a", "db_upper": "b"}
    )


# R551 ----------------------------------------------------------------------

CONTAINER = "c" * 64
FINISHED = "2026-12-05T20:27:36.123456789Z"


def consumer_pod(name, uid):
    return {
        "metadata": {"name": name, "uid": uid},
        "status": {"containerStatuses": [{"containerID": "containerd://" + uid[0] * 64}]},
    }


def http_error(code, body=b"observation unavailable"):
    return urllib.error.HTTPError(
        "http://w/v1/j6/termination", code, "Conflict", {}, io.BytesIO(body)
    )


class DeathObserver:
    """A fake witness: a scripted termination lookup per pod and a pod listing."""

    def __init__(self, pods, lookups, listings, age=4.8):
        self.pods, self.lookups, self.listings, self.age = pods, lookups, listings, age
        self.calls = []

    def event_clock(self, target, action, label):
        return {"monotonic": time.monotonic() - self.age, "target": target, "label": label}

    def get(self, operation, *, timeout=5.5, **query):
        self.calls.append(operation)
        if operation == "pods":
            if len(self.calls) == 1:
                return {"value": self.pods}
            return {"value": self.listings(self.calls.count("pods"))}
        if operation == "clock":
            return {"value": "2026-12-05T20:27:41.000000000Z"}
        assert operation == "termination"
        outcome = self.lookups(query["pod_uid"], self.calls.count("termination"))
        if isinstance(outcome, BaseException):
            raise outcome
        return {"value": {"exit_code": outcome, "finished_at": FINISHED, **query}}


def killed_pods():
    return [consumer_pod("consumer-a", "a" * 36), consumer_pod("consumer-b", "b" * 36)]


def run_kill(observer, pods, **options):
    cluster = SimpleNamespace(
        scale=lambda *_a: None,
        delete_consumers=lambda *_a: None,
        node_exec=lambda *_a, **_k: b"",
    )
    cluster.__dict__.update(options.pop("cluster", {}))
    try:
        return cluster, observe.kill_consumers(cluster, observer, pods, None, **options), None
    except ValueError as err:
        return cluster, None, str(err)


def test_a_death_lookup_that_fails_then_succeeds_within_five_seconds_passes():
    pods = killed_pods()
    seen = {}

    def lookups(uid, _calls):
        seen[uid] = seen.get(uid, 0) + 1
        return http_error(409) if seen[uid] < 3 else 137

    observer = DeathObserver(pods, lookups, lambda n: [] if n > 4 else pods)
    cluster, outcome, error = run_kill(observer, pods)
    assert error is None, error
    receipts = outcome[1]["receipts"]
    assert {r["value"]["exit_code"] for r in receipts.values()} == {137}
    rows = cluster.death_proofs["pods"]
    assert all(row["found"] and row["attempts"] == 3 for row in rows)
    assert all(row["last_error"] == "" and row["http_status"] is None for row in rows)
    assert cluster.death_proofs["pods_remaining"] == 0


def test_a_persistent_death_lookup_error_names_the_wait_the_pod_and_the_status():
    pods = killed_pods()
    reasons = {("a" * 36, "containerd://" + "a" * 64): "state is CONTAINER_RUNNING"}
    node_reader = SimpleNamespace(reason=lambda uid, cid: reasons.get((uid, cid), ""))
    observer = DeathObserver(
        pods,
        lambda uid, _n: 137 if uid == "a" * 36 else http_error(409, b"observation unavailable"),
        lambda _n: [],
    )
    cluster, _, error = run_kill(observer, pods, cluster={"node_reader": node_reader})
    assert error and error.startswith("J6 bounded wait expired: consumer death proof"), (
        f"J6 death wait did not name itself: {error}"
    )
    assert "pod aaaaaaaa exit 137" in error and "pod bbbbbbbb no proof after" in error, (
        f"J6 death wait lost its per-pod summary: {error}"
    )
    assert "HTTPError 409" in error and "observation unavailable" in error, (
        f"J6 death wait lost the lookup error: {error}"
    )
    assert "0 pods listed" in error
    assert len(error) < 1_800
    row = next(r for r in cluster.death_proofs["pods"] if r["pod_uid"] == "b" * 36)
    assert row["http_status"] == 409 and not row["found"] and row["attempts"] > 1
    results.verify_deaths(cluster.death_proofs)


def test_the_reader_reason_and_a_pod_listing_error_survive_an_expired_death_wait():
    pods = killed_pods()
    node_reader = SimpleNamespace(reason=lambda uid, cid: "ValueError: unrecognised finishedAt")
    observer = DeathObserver(pods, lambda *_a: TimeoutError("timed out"), lambda _n: [])
    real = observer.get

    def get(operation, **kwargs):
        if operation == "pods" and observer.calls:
            observer.calls.append(operation)
            raise urllib.error.URLError("connection refused")
        return real(operation, **kwargs)

    observer.get = get
    cluster, _, error = run_kill(observer, pods, cluster={"node_reader": node_reader})
    assert "unrecognised finishedAt" in error and "TimeoutError" in error, (
        f"J6 death wait lost the reader reason: {error}"
    )
    assert "URLError" in error and "connection refused" in error, (
        f"J6 death wait lost the pod listing error: {error}"
    )
    assert cluster.death_proofs["pods_error"].startswith("URLError")


def test_a_wrong_death_exit_code_still_fails_as_before():
    pods = killed_pods()
    observer = DeathObserver(pods, lambda *_a: 1, lambda _n: [])
    cluster, _, error = run_kill(observer, pods)
    assert error == "J6 consumer death was not the requested kill", (
        f"J6 death proof accepted a wrong exit code: {error}"
    )
    row = cluster.death_proofs["pods"][0]
    assert row["exit_code"] == 1 and not row["found"] and row["expected_exit_code"] == 137


def test_a_self_exit_consumer_must_have_exited_86():
    pods = killed_pods()
    observer = DeathObserver(pods, lambda uid, _n: 86 if uid == "a" * 36 else 137, lambda n: [])
    cluster, outcome, error = run_kill(observer, pods, self_exit="a" * 36)
    assert error is None, error
    expected = {r["pod_uid"]: r["expected_exit_code"] for r in cluster.death_proofs["pods"]}
    assert expected == {"a" * 36: 86, "b" * 36: 137}
    wrong = DeathObserver(pods, lambda *_a: 137, lambda n: [])
    _, _, error = run_kill(wrong, pods, self_exit="a" * 36)
    assert error == "J6 consumer death was not the requested kill", (
        f"J6 death proof accepted exit 137 for a self-exit consumer: {error}"
    )


def test_a_death_proof_after_the_five_second_bound_is_refused():
    pods = killed_pods()
    observer = DeathObserver(pods, lambda *_a: 137, lambda _n: [], age=5.5)
    _, outcome, error = run_kill(observer, pods)
    assert outcome is None and error and error.startswith("J6 bounded wait expired"), (
        f"J6 death proof was accepted after the five second bound: {error}"
    )


def test_an_expired_wait_reports_its_label_and_last_observation(monkeypatch):
    monkeypatch.setattr(cluster_module.time, "sleep", lambda _s: None)
    state = {"n": 0}

    def never():
        state["n"] += 1
        return None

    with pytest.raises(ValueError) as caught:
        cluster_module.wait_for(
            never,
            time.monotonic() + 0.05,
            label="the thing",
            last=lambda: f"polled {state['n']} times password=hunter2hunter2",
        )
    text = str(caught.value)
    assert text.startswith("J6 bounded wait expired: the thing"), "J6 expired wait lost its label"
    assert "; last observation: polled " in text, "J6 expired wait lost its last observation"
    assert "hunter2hunter2" not in text, "J6 expired wait leaked a credential"

    def broken():
        raise RuntimeError("boom")

    with pytest.raises(ValueError, match="bounded wait expired: x; last observation: unavailable"):
        cluster_module.wait_for(never, time.monotonic() - 1, label="x", last=broken)
    with pytest.raises(ValueError) as plain:
        cluster_module.wait_for(never, time.monotonic() - 1)
    assert str(plain.value) == "J6 bounded wait expired"


def test_every_wait_for_caller_passes_a_label():
    unlabelled = []
    for name in ("j6_cluster", "j6_hosted", "j6_observe", "j6_smoke"):
        path = Path(__file__).resolve().parents[1] / "scripts" / f"{name}.py"
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Name)
                and node.func.id == "wait_for"
                and "label" not in {k.arg for k in node.keywords}
            ):
                unlabelled.append(f"{name}.py:{node.lineno}")
    assert not unlabelled, f"J6 wait_for callers without a label: {unlabelled}"


def crictl_status(**fields):
    status = {
        "id": CONTAINER,
        "metadata": {"name": "consumer"},
        "labels": {"io.kubernetes.pod.uid": "u" * 36},
        "state": "CONTAINER_EXITED",
        "finishedAt": FINISHED,
        "exitCode": 137,
    }
    return json.dumps({"status": {**status, **fields}, "info": {}}).encode()


def node_reader(inspected):
    reader = cluster_module.Terminations.__new__(cluster_module.Terminations)
    identity = ("u" * 36, "containerd://" + CONTAINER)
    reader.known, reader.reasons = {identity: None}, {}
    reader.lock = threading.Lock()
    calls = []

    def node_exec(*args, **kwargs):
        calls.append(args)
        if isinstance(inspected, BaseException):
            raise inspected
        return inspected

    reader.cluster = SimpleNamespace(node_exec=node_exec)
    return reader, identity, calls


def test_the_node_reader_accepts_the_rfc3339_finished_time_crictl_prints():
    reader, (uid, cid), calls = node_reader(crictl_status())
    receipt = reader.read(uid, cid)
    assert receipt == {
        "pod_uid": uid,
        "container_id": cid,
        "finished_at": FINISHED,
        "exit_code": 137,
    }, "J6 node reader refused crictl's RFC 3339 finishedAt"
    assert reader.read(uid, cid) is receipt and len(calls) == 1, "J6 receipt was not cached"
    assert reader.reason(uid, cid) == ""
    nanoseconds = str(1_764_966_456_123_456_789)
    reader, (uid, cid), _ = node_reader(crictl_status(finishedAt=nanoseconds))
    assert reader.read(uid, cid)["finished_at"] == "2025-12-05T20:27:36.123456789Z"
    reader, (uid, cid), _ = node_reader(crictl_status(finishedAt="2026-12-06T04:27:36+08:00"))
    assert reader.read(uid, cid)["finished_at"] == "2026-12-05T20:27:36.000000000Z"


def test_the_node_reader_answers_no_proof_and_keeps_the_reason_for_every_refusal():
    cases = {
        "zero time": (crictl_status(finishedAt="0001-01-01T00:00:00Z"), "zero time"),
        "still running": (crictl_status(state="CONTAINER_RUNNING"), "CONTAINER_RUNNING"),
        "other pod": (crictl_status(labels={"io.kubernetes.pod.uid": "x"}), "pod uid label"),
        "other container": (crictl_status(metadata={"name": "sidecar"}), "not the consumer"),
        "other id": (crictl_status(id="d" * 64), "container id differs"),
        "no exit code": (crictl_status(exitCode=None), "exitCode"),
        "bad time": (crictl_status(finishedAt="yesterday"), "ValueError"),
        "not json": (b"time=error", "JSONDecodeError"),
        "missing key": (json.dumps({"status": {}}).encode(), "KeyError"),
        "removed": (
            cluster_module.CommandError("crictl inspect", 1, b"", b"not found"),
            "CommandError",
        ),
        "slow": (subprocess.TimeoutExpired("crictl", 2), "TimeoutExpired"),
    }
    for label, (inspected, reason) in cases.items():
        reader, (uid, cid), _ = node_reader(inspected)
        assert reader.read(uid, cid) is None, f"J6 node reader gave a receipt for {label}"
        assert reason in reader.reason(uid, cid), f"J6 node reader lost its reason for {label}"
    reader, _, calls = node_reader(crictl_status())
    assert reader.read("other", "containerd://" + CONTAINER) is None and not calls


def sample_deaths():
    return {
        "schema": planning.DEATH_SCHEMA,
        "bound_seconds": 5,
        "pods_remaining": 0,
        "pods": [
            {
                "pod_uid": "b" * 36,
                "container_id": "containerd://" + "b" * 64,
                "expected_exit_code": 137,
                "attempts": 7,
                "found": False,
                "http_status": 409,
                "last_error": "HTTPError 409 Conflict: observation unavailable",
                "reader": "ValueError: unrecognised finishedAt",
            }
        ],
    }


def test_the_death_proof_record_is_kept_on_a_failed_run_and_read_back(
    monkeypatch, tmp_path, registration
):
    job = failing_setup(monkeypatch, tmp_path, registration, "J6 bounded wait expired: death")
    job.cluster.death_proofs = sample_deaths()
    campaign, _ = results.read_packet(
        finish(job, monkeypatch, ValueError("J6 bounded wait expired: death"))
    )
    assert campaign["status"] == "FAIL"
    with zipfile.ZipFile(job.args.output.parent / "j6.zip") as packed:
        member = next(n for n in packed.namelist() if n.endswith("/death-proofs.json"))
        kept = json.loads(packed.read(member))
    assert kept["pods"][0]["http_status"] == 409 and kept["pods"][0]["attempts"] == 7


def test_a_run_without_an_error_keeps_no_death_proof_record(monkeypatch, tmp_path, registration):
    job = failing_setup(monkeypatch, tmp_path, registration, "J6 pod identity")
    job.cluster.death_proofs = sample_deaths()
    monkeypatch.setattr(hosted, "command", lambda *_a, **_k: b"f" * 40 + bytes([10]))
    job.finalize(None)
    assert not (job.path / "death-proofs.json").exists(), (
        "J6 kept a death proof record for a run that passed"
    )


def test_the_reader_accepts_death_proofs_only_on_a_failed_bounded_packet(tmp_path, registration):
    campaign, _ = results.read_packet(
        packet(
            tmp_path / "ok",
            registration,
            with_diagnostics(sample_deaths(), "death-proofs.json"),
            status="FAIL",
        )
    )
    assert campaign["status"] == "FAIL"
    base = sample_deaths()
    row = base["pods"][0]
    refused = {
        "a passing packet": (sample_deaths(), {}, "passing packet holds death proof"),
        "a wrong schema": (base | {"schema": "x"}, {"status": "FAIL"}, "attempts are malformed"),
        "an unknown member key": (base | {"x": 1}, {"status": "FAIL"}, "attempts are malformed"),
        "a loosened bound": (base | {"bound_seconds": 60}, {"status": "FAIL"}, "malformed"),
        "too many rows": (
            base | {"pods": [row] * (planning.DEATH_ROWS + 1)},
            {"status": "FAIL"},
            "attempts are malformed",
        ),
        "an unknown row key": (
            base | {"pods": [{**row, "env": "x"}]},
            {"status": "FAIL"},
            "unbounded, unknown or non-text",
        ),
        "an oversized error": (
            base | {"pods": [{**row, "last_error": "x" * (planning.DEATH_TEXT_CHARS + 1)}]},
            {"status": "FAIL"},
            "unbounded, unknown or non-text",
        ),
        "an unexpected exit code": (
            base | {"pods": [{**row, "expected_exit_code": 0}]},
            {"status": "FAIL"},
            "unbounded, unknown or non-text",
        ),
        "a non-integer status": (
            base | {"pods": [{**row, "http_status": "409"}]},
            {"status": "FAIL"},
            "unbounded, unknown or non-text",
        ),
    }
    for number, (label, (value, options, message)) in enumerate(refused.items()):
        with pytest.raises(ValueError, match=message):
            results.read_packet(
                packet(
                    tmp_path / f"r{number}",
                    registration,
                    with_diagnostics(value, "death-proofs.json"),
                    **options,
                )
            )
        assert label
    with pytest.raises(ValueError, match="failed-before-seal record"):
        results.read_packet(
            packet(
                tmp_path / "unsealed",
                registration,
                lambda files: (
                    before_seal()(files),
                    with_diagnostics(sample_deaths(), "death-proofs.json")(files),
                ),
            )
        )


def test_the_cap_stop_packet_keeps_the_death_proofs(tmp_path, monkeypatch, registration):
    cap = 150_000
    monkeypatch.setattr(hosted, "PACKET_CAP", cap)
    monkeypatch.setattr(results, "PACKET_CAP", cap)

    def oversized(files):
        stream = b"".join(
            hashlib.sha256(bytes([i % 251, i // 251])).digest() for i in range(12_000)
        )
        files["samples.bin"] = stream
        files["death-proofs.json"] = sample_deaths()

    with pytest.raises(ValueError, match="compressed evidence budget stop"):
        packet(tmp_path, registration, oversized, status="FAIL")
    with zipfile.ZipFile(tmp_path / "packet.zip") as archive:
        members = {name.rsplit("/", 1)[-1] for name in archive.namelist()}
    assert "death-proofs.json" in members, "J6 cap stop packet dropped the death proofs"
    assert "samples.bin" not in members
    assert results.read_packet(tmp_path / "packet.zip")[0]["status"] == "FAIL"


def creating_pod(name, uid):
    """A pod whose container is being created: a status row exists, `containerID` does not."""
    return {
        "metadata": {"name": name, "uid": uid},
        "status": {
            "containerStatuses": [
                {"name": "consumer", "ready": False, "state": {"waiting": {"reason": "x"}}}
            ]
        },
    }


def ready_pod(name, uid):
    pod = consumer_pod(name, uid)
    pod["status"]["containerStatuses"][0].update(name="consumer", ready=True)
    return pod


def test_a_container_without_an_id_is_not_started_for_every_reader():
    unstarted = "J6 gave a container without an ID an identity"
    assert cluster_module.pod_id(creating_pod("a", "a" * 36)) is None, unstarted
    empty = creating_pod("a", "a" * 36)
    empty["status"]["containerStatuses"][0]["containerID"] = ""
    assert cluster_module.pod_id(empty) is None, unstarted
    pending = {"metadata": {"uid": "u"}, "status": {"phase": "Pending"}}
    assert cluster_module.pod_id(pending) is None, unstarted
    started = ready_pod("b", "b" * 36)
    assert cluster_module.pod_id(started) == ("b" * 36, "containerd://" + "b" * 64)
    pods = [creating_pod("a", "a" * 36), started]
    assert hosted.containers(pods) == {cluster_module.pod_id(started)}, (
        "J6 counted an unstarted pod"
    )
    # The strict form is typed and names the pod; only identity-needing steps use it.
    with pytest.raises(cluster_module.ContainerNotStarted, match="pod a has no container ID"):
        cluster_module.started_pod_id(pods[0])
    assert cluster_module.started_pod_id(started) == cluster_module.pod_id(started)
    # The kill, the death proof and the original-pod follow never see a creating pod.
    reader = cluster_module.Terminations.__new__(cluster_module.Terminations)
    reader.lock, reader.known, reader.reasons = threading.Lock(), {}, {}
    reader.follow(pods)
    assert set(reader.known) == {cluster_module.pod_id(started)}, "J6 followed an unstarted pod"


def test_the_replacement_readiness_poll_survives_a_container_still_being_created():
    uids = ["c" * 36, "d" * 36]
    names = ["consumer-c", "consumer-d"]
    final = [ready_pod(n, u) for n, u in zip(names, uids, strict=True)]
    creating = [creating_pod(names[0], uids[0]), creating_pod(names[1], uids[1])]
    # (pods the cluster lists, pods the witness lists): still creating, a lagging witness
    # that has not seen the second container start, then both ready and agreed.
    polls = iter(
        [
            (creating, creating),
            (final, [final[0], creating[1]]),
            (final, final),
        ]
    )

    class Witness:
        def __init__(self, listed):
            self.listed = listed

        def get(self, operation, **query):
            if operation == "pods":
                return {"value": self.listed}
            if operation == "probe":
                lane = query["lane"]
                worker = f"{names[lane // 4]}:0"
                return {
                    "value": {
                        "pod_uid": uids[lane // 4],
                        "worker_id": worker,
                        "lane": lane,
                        "slot": lane // 2,
                    }
                }
            return {"value": "clock"}

    seen = []

    def poll():
        pods, listed = next(polls)
        found = observe.readiness("pg", Witness(listed), pods, [])
        seen.append(found)
        return (pods, found) if found else None

    pods, found = cluster_module.wait_for(poll, time.monotonic() + 5, interval=0, label="ready")
    assert [bool(row) for row in seen] == [False, False, True], "J6 readiness did not wait"
    assert found["pods"] == dict(zip(names, uids, strict=True))
    assert hosted.containers(pods) == {cluster_module.pod_id(p) for p in final}


def test_an_unexpected_exception_stop_names_its_type_and_the_repository_frame():
    def pod_without_an_id():
        return {"status": {}}["status"]["containerID"]

    with pytest.raises(KeyError) as caught:
        pod_without_an_id()
    text = cluster_module.stop_text(caught.value)
    first = text.split("\n", 1)[0]
    assert first.startswith("KeyError 'containerID' at tests/test_j6_hosted.py:"), (
        "J6 stop text lacks the exception type or location"
    )
    assert first.endswith(" in pod_without_an_id") and text == first, "J6 stop text lacks the frame"
    # A real J6 stop keeps its own text, and a bug away from a repository frame says so.
    assert cluster_module.stop_text(ValueError("J6 stop\nsecond")) == "J6 stop\nsecond"
    assert cluster_module.stop_text(KeyError("x")).endswith("at no traceback"), (
        "J6 invented a frame"
    )


def test_the_stop_text_of_an_unexpected_exception_is_one_bounded_scrubbed_line():
    secret = cluster_module.register_secret("q" + "7c1" * 8)
    dsn = f"postgres://u:{secret}@h/db"

    def explode():
        raise RuntimeError(f"connect {dsn} {representations(secret)['hex']}\nsecond " + "x" * 5000)

    with pytest.raises(RuntimeError) as caught:
        explode()
    text = cluster_module.stop_text(caught.value)
    assert "\n" not in text, "J6 unexpected stop text spans lines"
    assert no_material(text, secret), "J6 unexpected stop text kept a credential"
    assert text.startswith("RuntimeError connect ") and text.endswith(" in explode")
    assert len(text) < cluster_module.UNEXPECTED_MESSAGE_CHARS + 200, "J6 stop text unbounded"


def test_the_job_records_the_frame_of_an_unexpected_exception_as_its_stop(
    monkeypatch, tmp_path, registration
):
    job, _campaign = job_fixture(monkeypatch, tmp_path, registration)
    record = evidence(registration)["image-build.json"]
    job.cluster.build = lambda head, recipe: (dict(BUILT), record)

    def setup(images, head):
        hosted.containers([{"metadata": {"uid": "u"}, "status": {"containerStatuses": [{}]}}])
        return {"status": {}}["status"]["containerID"]

    job.cluster.setup = setup
    with pytest.raises(KeyError) as caught:
        job.run()
    campaign, _ = results.read_packet(finish(job, monkeypatch, caught.value))
    assert campaign["status"] == "FAIL"
    assert campaign["stop"].startswith("KeyError 'containerID' at tests/test_j6_hosted.py:"), (
        "J6 job stop lacks the exception type or location"
    )
    assert campaign["stop"].endswith(" in setup"), "J6 job stop lacks the frame"
    assert all(
        row["reason"].startswith("KeyError 'containerID'")
        for row in campaign["cell_ledger"].values()
        if row["reason"]
    )


Q10_VIOLATIONS = [
    "claimed attempt missing invocation witness: wf-000135/pure.echo/0/1",
    "claimed attempt missing invocation witness: wf-000121/pure.echo/0/1",
]


def checker_report(violations=(), busy=0.23485804199999982, superseded=None):
    campaign = {
        "valid": not violations,
        "violations": list(violations),
        "accepted": 420,
        "busy_seconds": busy,
        "reexecuted_seconds": 0,
        "executions": [{"workflow_id": "wf", "invocations": 1}],
    }
    if superseded is not None:
        campaign["j6_superseded_claims"] = superseded
    return {"status": "PASS", "valid": not violations, "campaign": campaign}


def test_checker_agreement_ignores_violation_and_float_sum_order():
    # q10 (R558): same two violations in another order, busy_seconds summed in another order.
    live = checker_report(Q10_VIOLATIONS)
    offline = checker_report(Q10_VIOLATIONS[::-1], busy=0.23485804200000004)
    assert hosted.checker_agreement(live, offline)
    assert live["campaign"]["violations"] == Q10_VIOLATIONS, "agreement must not reorder evidence"
    accepted = {"unexecuted_claims": ["a", "b"], "unfinished_invocations": []}
    assert hosted.checker_agreement(
        checker_report(superseded=accepted), checker_report(superseded=dict(accepted))
    )


@pytest.mark.parametrize(
    "offline",
    [
        checker_report(Q10_VIOLATIONS[:1]),
        checker_report([*Q10_VIOLATIONS, Q10_VIOLATIONS[0]]),
        checker_report([Q10_VIOLATIONS[0], "other violation"]),
        checker_report(Q10_VIOLATIONS, busy=0.23485904),
        checker_report(Q10_VIOLATIONS, superseded={"unexecuted_claims": []}),
        {**checker_report(Q10_VIOLATIONS), "status": "FAIL"},
        {**checker_report(Q10_VIOLATIONS), "violations": ["structural"]},
    ],
    ids=["missing", "duplicated", "different", "busy", "superseded", "status", "structural"],
)
def test_checker_agreement_still_rejects_real_drift(offline):
    assert not hosted.checker_agreement(checker_report(Q10_VIOLATIONS), offline), (
        "J6 checker agreement accepted a real live/offline drift"
    )


def checker_job(monkeypatch, tmp_path, reports):
    """Run `Job.run_checker` with the kubectl exec and the report reader scripted."""
    seen = []
    lock = tmp_path / "lock.json"
    lock.write_text(json.dumps({"sha256": "d" * 64}))
    rows = [{"workflow_id": "wf", "state": "SUCCEEDED", "revision": 3}]

    def run(args, **kwargs):
        seen.append(list(args))
        return subprocess.CompletedProcess(args, 0)

    def report(path, snapshot=None, **_kwargs):
        if snapshot is not None:
            snapshot.write_text(
                json.dumps(
                    {
                        "Snapshot": {
                            "engine.workflow_executions": {
                                "count": len(rows),
                                "sha256": "e" * 64,
                                "rows": rows,
                            }
                        }
                    }
                )
            )
        return reports[path.name], {}

    monkeypatch.setattr(hosted, "CHECKER", lock)
    monkeypatch.setattr(hosted, "path_digest", lambda _p: "d" * 64)
    monkeypatch.setattr(hosted, "invocation_export", lambda *_a: {"ledgers": []})
    monkeypatch.setattr(hosted, "checker_input", lambda *_a: {"rows": []})
    monkeypatch.setattr(hosted, "indexed_report", report)
    monkeypatch.setattr(hosted.subprocess, "run", run)
    job = SimpleNamespace(cluster=SimpleNamespace(context="kind-j6", namespace="j6-ns"))
    state, output = tmp_path / "state", tmp_path / "out"
    (state / "checker").mkdir(parents=True)
    output.mkdir()
    close = {"snapshot": {"tables": {"workflows": rows}}}
    return job, state, output, close, seen


def test_run_checker_uses_the_j6_mode_and_retains_its_accepted_cases(monkeypatch, tmp_path):
    accepted = {"unexecuted_claims": ["wf/pure.echo/0/1"], "unfinished_invocations": []}
    reports = {
        "checker-live.json": checker_report(superseded=accepted),
        "checker-offline.json": checker_report(superseded=accepted, busy=0.234858042),
    }
    job, state, output, close, seen = checker_job(monkeypatch, tmp_path, reports)
    hosted.Job.run_checker(job, state, output, None, None, [], False, close)
    assert len(seen) == 2 and all(args.count("-j6-superseded-claims") == 1 for args in seen), (
        "J6 checker runs must pass the J6 mode"
    )
    assert "-snapshot" in seen[1] and "-namespace" in seen[0]
    replay = json.loads((output / "checker-replay.json").read_text())
    assert replay["j6_superseded_claims"] == accepted, "J6 accepted cases left the evidence"


def test_run_checker_without_proof_inputs_has_no_j6_mode(monkeypatch, tmp_path):
    reports = {"checker-live.json": checker_report(), "checker-offline.json": checker_report()}
    job, state, output, close, seen = checker_job(monkeypatch, tmp_path, reports)
    hosted.Job.run_checker(job, state, output, None, None, [], True, close)
    assert all("-j6-superseded-claims" not in args and "-arrivals" not in args for args in seen)
    assert json.loads((output / "checker-replay.json").read_text())["j6_superseded_claims"] is None


@pytest.mark.parametrize(
    "superseded",
    [None, {"unexecuted_claims": ["b", "a"], "unfinished_invocations": []}, {"other": []}],
)
def test_run_checker_requires_the_reported_j6_cases(monkeypatch, tmp_path, superseded):
    reports = {
        name: checker_report(superseded=superseded)
        for name in ("checker-live.json", "checker-offline.json")
    }
    job, state, output, close, _ = checker_job(monkeypatch, tmp_path, reports)
    with pytest.raises((ValueError, KeyError)):
        hosted.Job.run_checker(job, state, output, None, None, [], False, close)


def test_run_checker_order_drift_alone_is_not_a_verdict_drift(monkeypatch, tmp_path):
    accepted = {"unexecuted_claims": [], "unfinished_invocations": []}
    reports = {
        "checker-live.json": checker_report(Q10_VIOLATIONS, superseded=accepted),
        "checker-offline.json": checker_report(Q10_VIOLATIONS[::-1], superseded=accepted),
    }
    job, state, output, close, _ = checker_job(monkeypatch, tmp_path, reports)
    # Order is not drift, but the checker still fails the arm on its violations.
    with pytest.raises(ValueError, match="J6 independent checker failed"):
        hosted.Job.run_checker(job, state, output, None, None, [], False, close)


def test_witness_log_is_retained_scrubbed_and_bounded(monkeypatch, tmp_path):
    seen = []
    secret = cluster_module.register_secret("witness-secret-value-0123")
    body = (
        b"2026/12/06 J6 witness permit refused sequence=1 stage=identity status=409 "
        b'delivery=d reason="slot has no observed container"\n'
        b"token=" + secret.encode() + b"\n" + b"x" * (hosted.WITNESS_LOG_BYTES + 10)
    )

    def ns(*args, **_kwargs):
        seen.append(args)
        return body

    job = SimpleNamespace(cluster=SimpleNamespace(ns=ns))
    hosted.Job.capture_witness_log(job, tmp_path)
    [args] = seen
    assert args[:4] == ("logs", "deploy/witness", "-c", "witness")
    assert f"--limit-bytes={hosted.WITNESS_LOG_BYTES}" in args
    text = (tmp_path / "witness.log").read_text(encoding="utf-8")
    assert secret not in text, "J6 witness log leaked a registered secret"
    assert len(text.encode()) <= hosted.WITNESS_LOG_BYTES
    short = b'J6 witness permit refused stage=identity reason="slot has no observed container"\n'
    short += b"token=" + secret.encode() + b"\n"
    job = SimpleNamespace(cluster=SimpleNamespace(ns=lambda *_a, **_k: short))
    hosted.Job.capture_witness_log(job, tmp_path)
    text = (tmp_path / "witness.log").read_text(encoding="utf-8")
    assert "stage=identity" in text
    assert secret not in text, "J6 witness log leaked a registered secret"


def test_j6_runs_its_own_checker_lock_and_leaves_the_j2_lock():
    j6_lock = json.loads(overlay.CHECKER.read_bytes())
    j2_lock = json.loads(
        (overlay.ROOT / "experiments/portfolio/load-envelope/checker.lock.json").read_bytes()
    )
    assert overlay.CHECKER == overlay.ROOT / "deploy/j6/checker.lock.json"
    assert j6_lock["schema"] == "j6.checker-lock.v1" and j6_lock["source"] == "reviewed-head"
    assert j2_lock["sha256"] == "823646d3fbd3584b6d22d305ab7aefd4d3f74f9b4e6e12f5604b122bc7be717e"
    assert j6_lock["sha256"] != j2_lock["sha256"]
    assert j6_lock["supersedes_for_j6"]["sha256"] == j2_lock["sha256"]
    for field in ("go_version", "package", "env", "flags", "gomemlimit"):
        assert j6_lock[field] == j2_lock[field], f"J6 checker recipe drift: {field}"
    assert {"scripts/j6_checker.py", "deploy/j6/checker.lock.json"} <= set(planning.SOURCE_INPUTS)


def test_setup_builds_the_checker_from_the_reviewed_head(monkeypatch, tmp_path):
    cluster, _ = setup_cluster(monkeypatch, tmp_path)
    cluster.setup(BUILT, SETUP_HEAD)
    assert cluster.checker_built_from == [SETUP_HEAD]


def test_j6_checker_lock_and_worktree_stage_fail_closed(monkeypatch, tmp_path):
    import j6_checker

    lock = tmp_path / "lock.json"
    lock.write_text(json.dumps({"schema": "j6.checker-lock.v1", "source": "registration-head"}))
    with pytest.raises(ValueError, match="schema drift"):
        j6_checker.read_lock(lock)
    assert j6_checker.read_lock()["sha256"] == json.loads(overlay.CHECKER.read_bytes())["sha256"]
    root = tmp_path / "root"
    (root / "pkg").mkdir(parents=True)
    (root / "go.mod").write_bytes(b"module x\n")
    (root / "pkg" / "a.go").write_bytes(b"package pkg\r\n")
    monkeypatch.setattr(j6_checker, "ROOT", root)
    staged = tmp_path / "staged"
    staged.mkdir()
    with pytest.raises(ValueError, match="CR bytes"):
        j6_checker.stage(staged, None, ["go.mod", "pkg"])


# R560: the checker receives the delivery executions and kill.json with the J6 mode.
def test_run_checker_passes_the_j6_evidence(monkeypatch, tmp_path):
    accepted = {"unexecuted_claims": [], "unfinished_invocations": []}
    reports = {
        name: checker_report(superseded=accepted)
        for name in ("checker-live.json", "checker-offline.json")
    }
    job, state, output, close, seen = checker_job(monkeypatch, tmp_path, reports)
    worker = state / overlay.CONSUMERS[0] / "worker.jsonl"
    worker.parent.mkdir(parents=True)
    execution = {
        "workflow_id": "wf",
        "node_id": "pure.echo",
        "iteration": 0,
        "attempt_number": 1,
        "claim_token_sha256": "a" * 64,
        "worker": "pod",
    }
    worker.write_text(
        "".join(
            json.dumps(dict(execution, stage=stage, monotonic_ns=n)) + "\n"
            for n, stage in enumerate(["admitted", "execute_start", "execute_end", "released"])
        )
    )
    kill = {"command": {"db_lower": "a", "db_upper": "b"}, "death": {"receipts": {}}}
    hosted.Job.run_checker(job, state, output, None, None, [], False, close, kill)
    for args in seen:
        at = args.index("-j6-evidence")
        assert args[at + 1] == f"{hosted.STATE}/j6-evidence.json"
    evidence = json.loads((state / "checker" / "j6-evidence.json").read_text())
    assert evidence == json.loads((output / "checker-evidence.json").read_text())
    assert evidence["schema"] == "j6.checker-evidence.v1" and evidence["kill"] == kill
    assert [e["stage"] for e in evidence["executions"]] == ["execute_start", "execute_end"]
    assert set(evidence["executions"][0]) == set(observe.EXECUTION_FIELDS)
    (tmp_path / "censored").mkdir()
    job, state, output, close, seen = checker_job(monkeypatch, tmp_path / "censored", reports)
    hosted.Job.run_checker(job, state, output, None, None, [], True, close)
    assert all("-j6-evidence" not in args for args in seen)


def invocation_session(directory, sequences):
    directory.mkdir(parents=True, exist_ok=True)
    rows = [{"event": "session", "session": "s", "pod_name": "pod", "pod_uid": "uid"}]
    rows += [{"event": "start", "invocation_id": f"i{n}"} for n in sequences[1:]]
    for row, n in zip(rows, sequences, strict=True):
        row["sequence"] = n
    (directory / "s.jsonl").write_text("".join(json.dumps(r) + "\n" for r in rows))


# R560: the exported inventory keeps a lost write visible.
def test_invocation_export_keeps_the_real_inventory(tmp_path):
    pods = [{"metadata": {"uid": "uid"}}]
    invocation_session(tmp_path / "a", [1, 2, 3])
    [ledger] = observe.invocation_export([tmp_path / "a"], pods)["ledgers"]
    assert ledger["inventory"] | {"sha256": ""} == {
        "session": "s",
        "pod_name": "pod",
        "pod_uid": "uid",
        "file": "s.jsonl",
        "attempted": 3,
        "written": 3,
        "errors": 0,
        "sha256": "",
        "complete": True,
    }
    invocation_session(tmp_path / "b", [1, 3, 4])
    [ledger] = observe.invocation_export([tmp_path / "b"], pods)["ledgers"]
    assert (ledger["inventory"]["attempted"], ledger["inventory"]["written"]) == (4, 3)
    assert ledger["inventory"]["errors"] == 1 and not ledger["inventory"]["complete"]
    invocation_session(tmp_path / "c", [1, 3, 2])
    with pytest.raises(ValueError, match="sequence is not increasing"):
        observe.invocation_export([tmp_path / "c"], pods)


# R567: the retained witness log is at most 1 MiB including markers and newline.
@pytest.mark.parametrize(
    "body",
    [
        b"x" * (hosted.WITNESS_LOG_BYTES + 10),
        (b"y" * 100 + b"\n") * (hosted.WITNESS_LOG_BYTES // 50),
        b"\xff" * hosted.WITNESS_LOG_BYTES,
        (b"token=abc\n" + b"z" * 50 + b"\n") * (hosted.WITNESS_LOG_BYTES // 30),
    ],
    ids=["one-line", "lines", "invalid-utf8", "withheld"],
)
def test_witness_log_cap_counts_markers_and_newline(tmp_path, body):
    job = SimpleNamespace(cluster=SimpleNamespace(ns=lambda *_a, **_k: body))
    hosted.Job.capture_witness_log(job, tmp_path)
    data = (tmp_path / "witness.log").read_bytes()
    assert len(data) <= hosted.WITNESS_LOG_BYTES and data.endswith(b"\n")
    data.decode("utf-8")


class StoppingObserver(DeathObserver):
    """The fake witness, but its command clock runs the kill action."""

    def event_clock(self, target, action, label):
        action()
        return super().event_clock(target, action, label)


# R569: every killed container is inspected before its pod is deleted.
def test_kill_inspects_every_container_before_deleting_the_pods():
    pods = killed_pods()
    events = []

    def record(uid, _cid):
        time.sleep(0.05)
        events.append(("record", uid))

    reader = SimpleNamespace(record=record)
    cluster = {
        "node_reader": reader,
        "node_exec": lambda *a, **_k: events.append(("stop", a[-1][:1])),
        "delete_consumers": lambda *_a: events.append(("delete",)),
    }
    observer = StoppingObserver(pods, lambda _uid, _n: 137, lambda _n: [])
    _, outcome, error = run_kill(observer, pods, cluster=cluster)
    assert error is None, error
    assert events[-1] == ("delete",) and events.count(("delete",)) == 1
    assert sorted(e[1] for e in events if e[0] == "record") == ["a" * 36, "b" * 36]
    # A self-exited pod is not stopped, but it is still inspected before deletion.
    events.clear()
    observer = StoppingObserver(pods, lambda uid, _n: 86 if uid == "a" * 36 else 137, lambda _n: [])
    _, _, error = run_kill(observer, pods, cluster=cluster, self_exit="a" * 36)
    assert [e for e in events if e[0] == "stop"] == [("stop", "b")]
    assert {e[1] for e in events if e[0] == "record"} == {"a" * 36, "b" * 36}
    assert events[-1] == ("delete",)


def test_a_failed_kill_is_still_inspected_and_deleted_then_reported():
    pods = killed_pods()
    events = []

    def node_exec(*args, **_kwargs):
        raise cluster_module.CommandError("crictl stop", 1, b"", b"boom")

    cluster = {
        "node_reader": SimpleNamespace(record=lambda uid, cid: events.append(("record", uid))),
        "node_exec": node_exec,
        "delete_consumers": lambda *_a: events.append(("delete",)),
    }
    observer = StoppingObserver(pods, lambda _uid, _n: 137, lambda _n: [])
    # CommandError is a ValueError, which run_kill reports as the kill's error.
    _, outcome, error = run_kill(observer, pods, cluster=cluster)
    assert outcome is None and error is not None and "crictl stop" in error
    assert events[-1] == ("delete",) and len([e for e in events if e[0] == "record"]) == 2


def test_the_node_reader_serves_a_recorded_receipt_after_the_container_is_removed():
    reader, (uid, cid), calls = node_reader(crictl_status())
    reader.recorded = {}
    assert reader.record(uid, cid)["exit_code"] == 137
    reader.cluster = SimpleNamespace(
        node_exec=lambda *_a, **_k: (_ for _ in ()).throw(
            cluster_module.CommandError("crictl inspect", 1, b"", b"not found")
        )
    )
    assert reader.read(uid, cid)["exit_code"] == 137 and len(calls) == 1
    # An inspection failure before deletion is kept and reported with the last one.
    reader, (uid, cid), _ = node_reader(crictl_status(state="CONTAINER_RUNNING"))
    reader.recorded = {}
    assert reader.record(uid, cid) is None
    reader.cluster = SimpleNamespace(
        node_exec=lambda *_a, **_k: (_ for _ in ()).throw(
            cluster_module.CommandError("crictl inspect", 1, b"", b"not found")
        )
    )
    assert reader.read(uid, cid) is None
    reason = reader.reason(uid, cid)
    assert "before deletion: state is CONTAINER_RUNNING" in reason and "CommandError" in reason
