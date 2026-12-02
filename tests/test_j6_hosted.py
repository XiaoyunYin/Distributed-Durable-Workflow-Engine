"""Exercise J6 admission, overlay and lifecycle rules without live services."""

import json
import sys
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

HEAD = "a" * 40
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
        "images": IMAGES,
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
    assert planning.forecast("qualification", 150)["forecast_seconds"] == 119 * 60
    assert planning.forecast("outage-3", 400)["forecast_seconds"] == 107 * 60
    assert planning.forecast("controls", 400)["forecast_seconds"] == 169 * 60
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
    assert [r["version"] for r in overlay.migrations()] == [*range(1, 24), 59]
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


def test_evidence_packet(tmp_path):
    evidence = tmp_path / "evidence"
    root = evidence / hosted.EVIDENCE / "j6-offline"
    root.mkdir(parents=True)
    observe.write(root / "campaign.json", {"campaign_id": "j6-offline"})
    observe.write(root / "paired-summary.json", [])
    destination = tmp_path / "packet.zip"
    hosted.package(evidence, destination, root)
    assert results.read_packet(destination) == ({"campaign_id": "j6-offline"}, [])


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
    tooling, hosted_job = wf.split("  hosted:", 1)
    assert "github.event_name == 'pull_request'" in tooling
    assert "scripts/j6_plan.py dry-run" in tooling
    assert "scripts/j6_hosted.py" not in tooling and "docker " not in tooling
    assert (
        "github.run_attempt == 1" in hosted_job
        and "github.workflow_sha == inputs.reviewed_head" in hosted_job
    )
    assert "max-parallel: 1" in hosted_job and "fail-fast: true" in hosted_job
