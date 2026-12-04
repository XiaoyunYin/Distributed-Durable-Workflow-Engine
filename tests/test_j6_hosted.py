"""Exercise J6 admission, overlay and lifecycle rules without live services."""

import functools
import hashlib
import inspect
import json
import shutil
import subprocess
import sys
import time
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


@functools.cache
def input_map():
    return planning.build_inputs()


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
        files[f"{folder}/equivalence.json"] = {"post_run": {"workload_sha256": planned}}
        row = {"cell": pair["cell"], "repeat": pair["repeat"], "equivalence": "PASS"}
        for arm in pair["arms"]:
            summary = {"status": "PASS", "arm": arm["arm"], "plan_sha256": planned}
            where = f"{folder}/{arm['arm']}"
            files[f"{where}/schedule.json"] = planning.schedule(
                campaign["campaign_id"], pair, arm, selected, 0
            )
            files[f"{where}/precommit-plan.json"] = {"workload_sha256": planned}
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
        deep("qualification/kafka/schedule.json", "seed", value=1),
        "arm evidence differs from its sealed identity",
    ),
    "schedule execution": (
        deep("qualification/pg/schedule.json", "execution_id", value="j6-other"),
        "arm evidence differs from its sealed identity",
    ),
    "schedule campaign": (
        deep("qualification/pg/schedule.json", "campaign", value="j6-other"),
        "arm evidence differs from its sealed identity",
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
    one = drop("image-inventory.json")
    with pytest.raises(ValueError, match="one image record without the other"):
        results.read_packet(packet(tmp_path / "b", registration, one, status="FAIL"))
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
    assert "timeout-minutes: 20" in smoke_job and "scripts/j6_smoke.py" in smoke_job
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

        def build(self, head, recipe):
            self.events.append("build")
            raise RuntimeError("stop at build")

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
