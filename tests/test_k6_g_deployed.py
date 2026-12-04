from __future__ import annotations

import base64
import json
import subprocess
import sys
from contextlib import nullcontext
from copy import deepcopy
from pathlib import Path
from unittest.mock import Mock

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from dur053_k6_b_evidence import SmokeFailure  # noqa: E402
from dur053_k6_b_smoke import Smoke, legacy_env  # noqa: E402
from dur053_k6_chaos import Target  # noqa: E402
from dur053_k6_g_bundle import (  # noqa: E402
    CONTROL_PATH,
    IDLE_RELATIONS,
    STALE_PATH,
    Json,
    canonical,
    idle_sources,
    make_plan,
    replay,
    select_cells,
    sha,
    write_fence,
)
from dur053_k6_g_registration import AUDIENCE, bind_registration, observe_runtime  # noqa: E402
from dur053_k6_g_smoke import Episode, PhaseGEvidence  # noqa: E402
from dur053_k6_g_stale import COMPANION, StaleDriver  # noqa: E402
from dur053_k6_registry import read_registry  # noqa: E402


def test_phase_g_setup_failure_retains_substep_type_and_bounded_message(tmp_path: Path) -> None:
    evidence = PhaseGEvidence(tmp_path)
    message = "x" * 350

    with (
        pytest.raises(ValueError, match="^" + message + "$"),
        evidence.step("hosted-engineering-setup"),
        evidence.setup_substep("install"),
    ):
        raise ValueError(message)

    reason = json.loads((tmp_path / "smoke.json").read_bytes())["reason"]
    assert reason == (
        "UNEXPECTED_VALUEERROR step=hosted-engineering-setup substep=install message=" + "x" * 300
    )
    assert len(reason) < 400


def test_phase_g_setup_failure_redacts_long_secret_bearing_message(tmp_path: Path) -> None:
    evidence = PhaseGEvidence(tmp_path)
    secret = "restricted-phase-g-test-token"
    evidence.secret(secret)

    with (
        pytest.raises(ValueError),
        evidence.step("hosted-engineering-setup"),
        evidence.setup_substep("cluster"),
    ):
        raise ValueError(secret + "x" * 500)

    reason = json.loads((tmp_path / "smoke.json").read_bytes())["reason"]
    assert reason == "CREDENTIAL_SCAN_FAILED"
    assert secret not in reason
    assert len(reason) < 300


@pytest.mark.parametrize("contaminated", [False, True])
def test_broker_diagnostics_scan_decoded_member_bytes(tmp_path: Path, contaminated: bool) -> None:
    evidence = PhaseGEvidence(tmp_path)
    secret = "restricted-broker-test-credential"
    evidence.secret(secret)
    member = f"x{secret}".encode() if contaminated else b'{"generation":4,"members":{}}\n'
    capture = {"bytes": base64.b64encode(member).decode(), "sha256": sha(member)}
    raw = canonical(
        {
            "K6_BROKER_DESCRIBE": {"first": [{"member_file_reads": [capture]}], "last": []},
        }
    )
    evidence.check(raw)  # Encoding the whole file can hide a credential substring from this scan.
    output = tmp_path / "broker-snapshot-diagnostics.json"
    if contaminated:
        with pytest.raises(SmokeFailure, match="^CREDENTIAL_SCAN_FAILED$"):
            evidence.retain_broker_diagnostics(raw)
        assert not output.exists()
    else:
        evidence.retain_broker_diagnostics(raw)
        evidence.scan()
        assert output.read_bytes() == raw


def test_k6_j4_modes_require_literal_legacy_evidence() -> None:
    assert legacy_env({"containers": [{"env": []}]}) == {}
    names = [
        "J4_PROVIDER_RESILIENCE",
        "J4_RECORDED_LLM_ACTIVITY",
        "RUNTIME_PUBLIC_API_AUTH",
        "RUNTIME_TIMEOUT_RETRY_POLICY",
    ]
    entries = [{"name": name, "value": "0"} for name in names]
    assert legacy_env({"containers": [{"env": entries}]}) == dict.fromkeys(names, "0")
    for entry in (
        {"name": names[0], "value": "1"},
        {"name": names[1], "value": ""},
        {"name": "RUNTIME_PUBLIC_API_AUTH", "value": "1"},
        {"name": "RUNTIME_PUBLIC_API_AUTH", "value": ""},
        {"name": names[0], "valueFrom": {"secretKeyRef": {"name": "mode", "key": "mode"}}},
    ):
        with pytest.raises(SmokeFailure, match="K6_LEGACY_ENV_VALUE"):
            legacy_env({"initContainers": [{"env": [entry]}]})
    with pytest.raises(SmokeFailure, match="K6_LEGACY_OPAQUE_ENV"):
        legacy_env({"containers": [{"envFrom": [{"configMapRef": {"name": "mode"}}]}]})


@pytest.mark.parametrize("field", ["containers", "initContainers", "ephemeralContainers"])
@pytest.mark.parametrize("name", ["RUNTIME_RELAY_FULL_BATCH_LOOP", "RUNTIME_J9A_STAGE_TIMINGS"])
def test_k6_j9a_mode_requires_literal_legacy_evidence(field: str, name: str) -> None:
    assert legacy_env({field: [{"env": []}]}) == {}
    assert legacy_env({field: [{"env": [{"name": name, "value": "0"}]}]}) == {name: "0"}
    for entry in (
        {"name": name, "value": "1"},
        {"name": name, "value": ""},
        {"name": name, "valueFrom": {"secretKeyRef": {"name": "mode", "key": "mode"}}},
    ):
        with pytest.raises(SmokeFailure, match="K6_LEGACY_ENV_VALUE"):
            legacy_env({field: [{"env": [entry]}]})


def test_stale_call_and_continuity_use_predecessor_after_peer_registration(tmp_path: Path) -> None:
    predecessor = Target(
        "ns",
        "old-pod",
        "old-uid",
        "scheduler",
        "scheduler",
        "containerd://old",
        0,
        "node",
        20,
        "1:123",
        "old-session",
    )
    old = {"container_id": "old"}
    peer = {"container_id": "new"}
    registration = {"uid": "new-uid"}
    episode = Mock()
    episode.wait_for.side_effect = lambda condition, *args, **kwargs: condition()
    driver = object.__new__(StaleDriver)
    driver.g = episode
    driver.episode, driver.workflow = "hook-5-0", "workflow"
    driver.partition = None
    driver.receiver = Mock()
    driver.path = tmp_path / "journal"
    driver.path.write_text('{"at_ns":1}\n', encoding="utf-8")
    driver.process = Mock(side_effect=[(predecessor, old), (None, peer), (predecessor, old)])
    driver.registered = Mock(return_value=registration)
    driver.state = Mock(
        side_effect=[
            {
                "ack": {},
                "reach": {"fields": {"invocation": "call-1", "objects": {"partition": "5"}}},
            },
            {"ack": {}},
            {"state": "done"},
        ]
    )
    driver.cut = Mock(side_effect=[{"epoch": 1}, {"epoch": 2}, {"epoch": 2}])
    driver.call = Mock(return_value={"outcome": "ErrLeaseNotOwned"})

    observation, _ = driver.finish()
    driver.receiver.arm.assert_called_once_with(
        "hook-5-0",
        COMPANION,
        registration,
        {"key": "workflow", "epoch": "2"},
        60,
        companion=True,
        share_primary_deadline=True,
    )
    driver.call.assert_called_once_with("old-pod", "call-1", "old")
    assert observation["before"] == observation["after"] == old


def test_stale_parity_uses_private_fault_sources(tmp_path: Path) -> None:
    episode = object.__new__(Episode)
    episode.cell = {"cell": "hook-5"}
    episode.scratch = tmp_path
    episode.frames = tmp_path / "frames"
    episode.evidence = Mock(root=tmp_path / "results")
    episode.evidence.step.side_effect = lambda _: nullcontext()
    source = episode.frames / STALE_PATH
    source.parent.mkdir(parents=True)
    original = canonical({"call": {}, "hold": {}, "journal": "original"})
    source.write_bytes(original)
    expected = {
        "Committed": "STALE_CHALLENGE_COMMITTED",
        "MissingACK": "required_proof_missing:stale_challenge_ack",
        "MissingBackend": "required_proof_missing:stale_challenge_backend",
        "MissingProgress": "required_proof_missing:stale_challenge_successor_progress",
        "MissingRejection": "required_proof_missing:stale_challenge_rejection",
        "N5Harness": "STALE_CHALLENGE_ORIGIN",
        "WrongOrder": "STALE_CHALLENGE_ORDER",
    }

    def invoke(args: tuple[str, ...], label: str, timeout: int) -> tuple[int, bytes]:
        _, name, mode = label.split("/")
        if mode == "live":
            assert args[:6] == ("sudo", "unshare", "--mount", "--propagation", "private", "--"), (
                "live fixtures must have private mounts"
            )
            assert Path(args[11]) == source
            staged = Path(args[10])
            assert staged == tmp_path / f"stale-proof-{name}.json"
            assert staged.read_bytes() != original
            assert timeout == 140
        else:
            assert args[:4] == ("sudo", "unshare", "--net", "--")
            assert timeout == 20
        assert source.read_bytes() == original
        code = expected[name]
        kind = "violation" if code.startswith("STALE_CHALLENGE_") else "missing"
        return 1, canonical(
            {"confirmation": {"reason": code}, "findings": [{"kind": kind, "code": code}]}
        )

    episode.stale_parity({"external_dir": str(episode.frames)}, "checker", invoke)
    assert episode.evidence.step.call_count == len(expected)
    assert source.read_bytes() == original


def runtime_inputs() -> tuple[Json, Json, Json]:
    pod = {
        "metadata": {
            "namespace": "g-arm",
            "uid": "pod-uid",
            "name": "worker-0",
            "resourceVersion": "7",
        },
        "status": {
            "containerStatuses": [
                {
                    "name": "worker",
                    "containerID": "containerd://old",
                    "restartCount": 0,
                    "state": {"running": {"startedAt": "2026-11-22T08:00:01Z"}},
                }
            ]
        },
    }
    before = observe_runtime(pod)
    review = {
        "status": {
            "authenticated": True,
            "audiences": [AUDIENCE],
            "user": {
                "username": "system:serviceaccount:g-arm:k6-worker",
                "uid": "sa-uid",
                "extra": {
                    "authentication.kubernetes.io/pod-name": ["worker-0"],
                    "authentication.kubernetes.io/pod-uid": ["pod-uid"],
                },
            },
        }
    }
    session = {
        **before["identity"],
        "claimant": "system:serviceaccount:g-arm:k6-worker:pod:worker-0:uid:pod-uid",
        "id": "first",
    }
    return pod, review, session


def test_one_apiserver_observation_binds_start_and_container() -> None:
    pod, review, session = runtime_inputs()
    start = observe_runtime(pod)
    assert start["identity"]["container_id"] == "old"
    assert start["identity"]["container_started_utc"] == "2026-11-22T08:00:01.000000000Z"
    status = pod["status"]["containerStatuses"][0]
    status.update(
        containerID="containerd://new",
        restartCount=1,
        state={"running": {"startedAt": "2026-11-22T08:00:31Z"}},
    )
    new = observe_runtime(pod)
    restarted = {**session, **new["identity"], "id": "second"}
    assert bind_registration(new, new, review, "sa-uid", restarted)["session"] == restarted
    for field in ("container_id", "container_started_utc"):
        spliced = {**restarted, field: start["identity"][field]}
        with pytest.raises(SmokeFailure, match="G_IDENTITY_OBSERVATION_BINDING"):
            bind_registration(new, new, review, "sa-uid", spliced)
    with pytest.raises(SmokeFailure, match="G_IDENTITY_OBSERVATION_BINDING"):
        bind_registration(start, new, review, "sa-uid", session)


def test_registration_intake_rejects_another_pod() -> None:
    pod, review, session = runtime_inputs()
    observation = observe_runtime(pod)
    assert (
        bind_registration(observation, observation, review, "sa-uid", session)["identity"][
            "audience"
        ]
        == AUDIENCE
    )
    incorrect = deepcopy(review)
    incorrect["status"]["user"]["extra"]["authentication.kubernetes.io/pod-uid"] = ["other-pod"]
    with pytest.raises(SmokeFailure, match="G_REGISTRATION_INTAKE_BINDING"):
        bind_registration(observation, observation, incorrect, "sa-uid", session)


@pytest.mark.parametrize(
    "scenario", [None, "regular", "restartable-init", "ephemeral", "legacy", "enabled", "opaque"]
)
def test_control_snapshot_reads_apiserver_lists(
    monkeypatch: pytest.MonkeyPatch, scenario: str | None
) -> None:
    episode = object.__new__(Episode)
    episode.namespace = "g-arm"
    pod, _, _ = runtime_inputs()
    pod["metadata"]["labels"] = {"app": "worker"}
    pod["status"]["phase"] = "Running"
    pod["spec"] = {
        "containers": [{"name": "worker", "env": [{"name": "POD_UID"}]}],
        "initContainers": [{"name": "setup", "env": [{"name": "DUR053_K6_CONTROL_CA_FILE"}]}],
    }
    if scenario == "regular":
        pod["spec"]["containers"].append({"name": "sidecar"})
    elif scenario == "restartable-init":
        pod["spec"]["initContainers"].append({"name": "sidecar", "restartPolicy": "Always"})
    elif scenario == "ephemeral":
        pod["spec"]["ephemeralContainers"] = [{"name": "sidecar"}]
    elif scenario in ("legacy", "enabled"):
        pod["spec"]["containers"][0]["env"].append(
            {"name": "RUNTIME_TIMEOUT_RETRY_POLICY", "value": "0" if scenario == "legacy" else "1"}
        )
    elif scenario == "opaque":
        pod["spec"]["containers"][0]["envFrom"] = [{"configMapRef": {"name": "settings"}}]
    lists = {
        "/apis/apiextensions.k8s.io/v1/customresourcedefinitions": {
            "metadata": {"resourceVersion": "17"},
            "items": [],
        },
        "/api/v1/namespaces/g-arm/pods": {
            "metadata": {"resourceVersion": "19"},
            "items": [pod],
        },
    }

    def kubernetes(stage: str, *args: str) -> bytes:
        assert args[:2] == ("get", "--raw"), "control snapshot must retain raw list metadata"
        return canonical(lists[args[2]])

    monkeypatch.setattr(episode, "k", kubernetes)
    if scenario not in (None, "legacy"):
        code = {
            "enabled": "K6_LEGACY_ENV_VALUE",
            "opaque": "K6_LEGACY_OPAQUE_ENV",
        }.get(scenario, "G_CONTROL_CONTAINER_COUNT")
        with pytest.raises(SmokeFailure, match=code):
            episode.control_snapshot()
        return
    snapshot = episode.control_snapshot()
    assert snapshot["crd_resource_version"] == "17"
    assert snapshot["pod_resource_version"] == "19"
    assert snapshot["pods"] == [
        {
            "role": "worker",
            "runtime": {
                "pod_uid": "pod-uid",
                "container_id": "old",
                "restart": 0,
                "started_utc": "2026-11-22T08:00:01.000000000Z",
            },
            "env_names": [
                "DUR053_K6_CONTROL_CA_FILE",
                "POD_UID",
                *(["RUNTIME_TIMEOUT_RETRY_POLICY"] if scenario == "legacy" else []),
            ],
            "env_from": False,
            **(
                {"legacy_env": {"RUNTIME_TIMEOUT_RETRY_POLICY": "0"}}
                if scenario == "legacy"
                else {}
            ),
        }
    ]


@pytest.mark.parametrize(
    ("entry", "allowed"),
    [
        (None, True),
        ({"value": "0"}, True),
        ({"value": "1"}, False),
        ({"value": ""}, False),
        ({"value": "false"}, False),
        ({"valueFrom": {"secretKeyRef": {"name": "settings", "key": "mode"}}}, False),
    ],
)
def test_k6_creation_requires_legacy_timeout_retry(
    monkeypatch: pytest.MonkeyPatch, entry: dict | None, allowed: bool
) -> None:
    smoke = object.__new__(Smoke)
    create = Mock()
    monkeypatch.setattr(smoke, "k", create)
    env = [] if entry is None else [{"name": "RUNTIME_TIMEOUT_RETRY_POLICY", **entry}]
    manifest = {
        "kind": "Deployment",
        "spec": {"template": {"spec": {"containers": [{"name": "scheduler", "env": env}]}}},
    }
    if allowed:
        smoke.create("test", manifest)
        create.assert_called_once()
    else:
        with pytest.raises(SmokeFailure, match="K6_LEGACY_ENV_VALUE"):
            smoke.create("test", manifest)
        create.assert_not_called()


@pytest.mark.parametrize(
    "entry",
    [
        {"value": "j7-restore"},
        {"value": ""},
        {"valueFrom": {"secretKeyRef": {"name": "settings", "key": "generation"}}},
    ],
)
def test_k6_creation_requires_kafka_generation_unset(
    monkeypatch: pytest.MonkeyPatch, entry: dict
) -> None:
    smoke = object.__new__(Smoke)
    create = Mock()
    monkeypatch.setattr(smoke, "k", create)
    env = [{"name": "RUNTIME_KAFKA_GENERATION", **entry}]
    manifest = {
        "kind": "Deployment",
        "spec": {"template": {"spec": {"containers": [{"name": "worker", "env": env}]}}},
    }
    with pytest.raises(SmokeFailure, match="K6_KAFKA_GENERATION"):
        smoke.create("test", manifest)
    create.assert_not_called()


def test_fence_requires_all_admission_stops(tmp_path: Path) -> None:
    binding = {
        "episode": "hook-0-0",
        "reset_id": "reset",
        "namespace": "g",
        "barrier_id": "barrier",
    }
    stops = dict.fromkeys(("worker", "relay", "decision", "allocator"), "2026-11-22T08:00:00Z")
    fence = tmp_path / "fence.json"
    for missing in stops:
        with pytest.raises(SmokeFailure, match="G_FENCE_BEFORE_DRAIN"):
            write_fence(
                fence, binding, {key: value for key, value in stops.items() if key != missing}
            )
        assert not fence.exists()
    write_fence(fence, binding, stops)
    assert json.loads(fence.read_bytes()) == binding


def test_registered_smoke_selects_control_for_each_workload() -> None:
    pure, effect = select_cells(read_registry())
    assert [pure["episode"], effect["episode"]] == ["medium-16-0", "medium-16-3"]
    binding = {"episode": effect["episode"], "namespace": "g-arm", "reset_id": "reset"}
    plan, requests, allocator = make_plan(binding, effect["seed"], True)
    assert [row["name"] for row in plan["windows"]] == ["warmup", "measured"]
    assert set(requests) == {row["submission_key"] for row in allocator["operations"]}
    for window, operation in zip(plan["windows"], allocator["operations"], strict=True):
        entry = window["submissions"][0]
        assert entry["target"] == operation["resource"]
        assert entry["effect"] == {key: operation[key] for key in entry["effect"]}


def test_checker_smoke_build_tag_is_confined_to_g_smoke() -> None:
    tag = "k6g2c_smoke"
    matches = subprocess.check_output(
        ["git", "grep", "-n", "-E", "-e", rf"-tags[=[:space:]'\",]+[^#]*{tag}", "--"],
        cwd=Path(__file__).resolve().parents[1],
        text=True,
    ).splitlines()
    assert len(matches) == 1, matches
    path, _, line = matches[0].split(":", 2)
    assert path == "scripts/dur053_k6_g_smoke.py"
    assert line.strip() == f'("checker-smoke", "dur049-checker", ["-tags={tag}"]),'


def test_idle_sources_must_be_present_and_sealed(tmp_path: Path) -> None:
    plan, requests, _ = make_plan(
        {"namespace": "g", "episode": "hook-0-0", "reset_id": "reset"}, 530001, False, idle=True
    )
    assert not requests
    (tmp_path / "plan.json").write_bytes(canonical(plan))
    (tmp_path / "arrivals.json").write_bytes(canonical({"rows": []}))
    (tmp_path / "engine").mkdir()
    (tmp_path / "broker").mkdir()
    (tmp_path / "witness").mkdir()
    descriptors = []
    index = []
    for name in IDLE_RELATIONS:
        relation = f"engine.{name}"
        path = f"engine/{relation}.jsonl"
        empty = {"length": 0, "sha256": sha(b"")}
        (tmp_path / path).write_bytes(b"")
        descriptors.append({**empty, "relation": relation, "count": 0})
        index.append({**empty, "path": path})
    (tmp_path / "engine/snapshot.json").write_bytes(canonical({"relations": descriptors}))
    worker = "witness/a.jsonl"
    worker_raw = (
        canonical({}) + canonical({"data": {"kind": "session"}}) + canonical({"mode": "terminal"})
    )
    (tmp_path / worker).write_bytes(worker_raw)
    index.append({"path": worker, "length": len(worker_raw), "sha256": sha(worker_raw)})
    (tmp_path / "index.json").write_bytes(canonical({"files": index}))
    broker = tmp_path / "broker/positions.jsonl"
    prefix = canonical({}) + canonical(
        {"data": {"partitions": [{"low": 0, "end": 0, "committed": None}]}}
    )
    broker.write_bytes(prefix + canonical({"mode": "terminal"}))
    report = idle_sources(tmp_path, ["a"])
    assert len(report["empty_relations"]) == len(IDLE_RELATIONS)
    assert report["worker_ledgers"][worker]["traffic_rows"] == 0
    broker.write_bytes(prefix + canonical({"mode": "checkpoint"}))
    with pytest.raises(SmokeFailure, match="G_IDLE_BROKER_TRAFFIC_OR_UNSEALED"):
        idle_sources(tmp_path, ["a"])
    (tmp_path / "index.json").write_bytes(canonical({"files": index[1:]}))
    with pytest.raises(SmokeFailure, match="G_IDLE_SOURCE_ABSENT"):
        idle_sources(tmp_path, ["a"])


@pytest.mark.parametrize(
    ("exit_code", "completeness", "extra_finding", "producer_status", "error"),
    [
        (1, "FAIL", False, "PASS", None),
        (3, "FAIL", False, "PASS", "G_MISSING_EXIT_3"),
        (1, "incomplete", False, "PASS", "G_MISSING_SOURCE_COMPLETENESS"),
        (1, "FAIL", True, "PASS", "G_EXACT_MISSING_SOURCE_REASON"),
        (1, "FAIL", False, "FAIL", "G_PRODUCER_PASS_RETAINED"),
    ],
)
@pytest.mark.parametrize(("effect", "idle"), [(False, False), (False, True), (True, False)])
def test_negative_replay_retains_pass_summary(
    tmp_path: Path,
    exit_code: int,
    completeness: str,
    extra_finding: bool,
    producer_status: str,
    error: str | None,
    effect: bool,
    idle: bool,
) -> None:
    bundle = tmp_path / "bundle"
    source = "witness/effect-ingress.jsonl" if effect else "witness/topology.json"
    path = bundle / source
    path.parent.mkdir(parents=True)
    path.write_bytes(b"source")
    control = bundle / CONTROL_PATH
    control.parent.mkdir()
    control.write_bytes(b"confirmation")
    (bundle / "index.json").write_bytes(
        canonical({"files": [{"path": source}, {"path": CONTROL_PATH}]})
    )
    (bundle / "manifest.json").write_bytes(canonical({"cell": "medium-16"}))
    producer = json.dumps({"status": producer_status}).encode()
    (tmp_path / "producer-result.json").write_bytes(producer)
    ids = [f"I{i}" for i in range(1, 14)]
    completed = {"I1", "I2", "I4", "I6", "I11"}
    if effect:
        completed.update(("I8", "I10"))
    registered = completed
    covered = [] if idle else [identity for identity in ids if identity in completed]

    def reason(identity: str) -> str:
        if identity in completed:
            return "no_positive_population" if idle else "predicate_satisfied"
        return "outside_registry_ceiling"

    baseline = json.dumps(
        {
            "findings": [],
            "confirmation": (
                {"status": "pending", "reason": "no_positive_population"}
                if idle
                else {"status": "confirmed", "reason": "cell_predicate_satisfied"}
            ),
            "safety": "incomplete" if idle else "PASS",
            "completeness": "incomplete" if idle else "PASS",
            "relation_integrity": "covered/pass",
            "status": "incomplete" if idle else "passed",
            "labels": [
                {
                    "id": identity,
                    "registered": identity in registered,
                    "outcome": "covered/pass" if identity in covered else "NOT COVERED",
                    "reason": reason(identity),
                }
                for identity in ids
            ],
            "invariants_covered": covered,
            "invariants_not_covered": [identity for identity in ids if identity not in covered],
        }
    ).encode()

    replays: list[str] = []

    def offline(root: Path, name: str) -> tuple[int, bytes]:
        replays.append(name)
        if name == "offline":
            assert root == bundle
            return (3 if idle else 0), baseline
        assert name in {"missing", "missing-confirmation"}
        dropped, retained = (source, CONTROL_PATH) if name == "missing" else (CONTROL_PATH, source)
        assert not (root / dropped).exists()
        assert json.loads((root / "index.json").read_bytes())["files"] == [{"path": retained}]
        assert (root / "producer-result.json").read_bytes() == producer
        finding = {
            "code": "required_proof_missing:" + dropped,
            "kind": "missing",
            "source": dropped,
            "predicate": "RelationIntegrity",
            "witness": None,
        }
        return (exit_code if name == "missing" else 1), json.dumps(
            {
                "findings": [finding] * (2 if extra_finding else 1),
                "completeness": completeness,
            }
        ).encode()

    if error is None:
        replay(tmp_path, baseline, source, offline, idle=idle)
        expected = ["offline", "missing"]
        if not effect and not idle:
            expected.append("missing-confirmation")
        assert replays == expected
    else:
        with pytest.raises(SmokeFailure, match=error):
            replay(tmp_path, baseline, source, offline, idle=idle)
