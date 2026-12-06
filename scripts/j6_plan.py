"""Admission, identities and time reservations for J6."""

import argparse
import json
import math
import re
import subprocess
from decimal import Decimal
from fractions import Fraction
from pathlib import Path

from j6_overlay import ROOT, encode, migrations, sha

GRID = (("2.00", 150), ("1.50", 200), ("1.25", 240), ("1.00", 300), ("0.75", 400))
ARM_ORDERS = (("kafka", "pg"), ("pg", "kafka"), ("kafka", "pg"))
JOBS = ("qualification", "outage-1", "outage-2", "outage-3", "controls")
CAP = dict(zip(JOBS, (140, 120, 120, 120, 180), strict=True))
TOTAL_CAP = 680
PACKET_CAP = 500 * 1024**2
TOTAL_PACKETS = 2500 * 1024**2
DIAGNOSTICS_SCHEMA = "j6.setup-diagnostics.v1"
DIAGNOSTIC_COMMANDS = 16
DIAGNOSTIC_FIELD_CHARS = 24_000
DIAGNOSTIC_MEMBER_BYTES = 1 << 20
DIAGNOSTIC_STEPS = 32
DIAGNOSTIC_NAME_CHARS = 128
DIAGNOSTIC_STEP_STATUSES = ("ok", "FAILED")
# Failure evidence for a pod that restarted or is not Ready when a run stops.
RESTARTS_SCHEMA = "j6.pod-restarts.v1"
RESTART_ROWS = 16
RESTART_NAME_CHARS = 253
RESTART_MESSAGE_CHARS = 2_000
# Per-pod death proof attempts of the consumer kill, kept when the 5 s proof wait fails.
DEATH_SCHEMA = "j6.death-proofs.v1"
DEATH_ROWS = 8
DEATH_TEXT_CHARS = 500
SECOND = 10**9
BRANCH = re.compile(r"refs/heads/codex/j6-[a-z0-9-]+")
COMMIT = re.compile(r"[a-f0-9]{40}")
DIGEST = re.compile(r"[a-f0-9]{64}")
PIN_KEYS = {"harness_sha256", "overlay_sha256", "migration_sha256", "protocol_sha256"}
REGISTRY = "localhost:5001"
REGISTRATION_KEYS = {"head", "review", "campaign", "build", "pins", "j9a_rates"}
BUILD = {
    "recipe": "j6-inline-build-v1",
    "dockerfile": "deploy/j6/Dockerfile",
    "platform": "linux/amd64",
    "provenance": False,
    "registry": REGISTRY,
    "revision_arg": "REVISION",
    "targets": {"runtime": "runtime", "worker": "worker"},
}
PLATFORM_MANIFESTS = {
    "application/vnd.oci.image.manifest.v1+json",
    "application/vnd.docker.distribution.manifest.v2+json",
}
BUILD_PATHS = (
    "deploy/j6/Dockerfile",
    ".dockerignore",
    "go.mod",
    "go.sum",
    "requirements-worker.txt",
    "cmd",
    "internal",
    "migrations",
    "python",
)
PRECOMMIT_SCHEMA = "j6.identity-precommit.v1"
IDENTITY_FORMULAS = {
    "version": "j6-identity-v1",
    "campaign_id": "<prefix>-<first 12 hex of head>-<GITHUB_RUN_ID>-<job>",
    "source": "<campaign_id>/<cell>/<repeat>",
    "workload_id": "first 32 lowercase hex characters of SHA-256(source)",
    "seed": "first 31 bits of SHA-256(source)",
    "namespace": "j6-<workload_id>",
    "execution_id": "j6-<first 32 lowercase hex characters of SHA-256('<head>/<source>/<arm>')>",
    "planned_sha256": (
        "SHA-256 of the canonical JSON of the J2 pure plan rows (workflow_id, key, activity, "
        "scheduled_ns, request) for run_id=workload_id, namespace, seed, rate and count"
    ),
}
SOURCE_INPUTS = (
    "scripts/j6_plan.py",
    "scripts/j6_hosted.py",
    "scripts/j6_cluster.py",
    "scripts/j6_observe.py",
    "scripts/j6_overlay.py",
    "scripts/j6_verify.py",
    "scripts/j6_equivalence.py",
    "scripts/j6_results.py",
    "scripts/j6_checker.py",
    "deploy/j6/checker.lock.json",
    "deploy/j6/Dockerfile",
    "deploy/j6/witness-reader.sql",
    "deploy/runtime-switches.json",
    "deploy/k8s/tools.lock.json",
    "deploy/k8s/kind-cluster.yaml",
    "python/workers/j6.py",
    ".github/workflows/j6.yml",
)


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def git(*args, data=None):
    return subprocess.run(
        ["git", *args], cwd=ROOT, input=data, capture_output=True, check=True
    ).stdout


def has_git():
    """True when the checkout carries Git metadata of its own (not a parent's)."""
    return (ROOT / ".git").exists()


def committed_inputs():
    """The bytes of every build input as committed at HEAD.

    The result is independent of the checkout's line-ending conversion, of
    stray untracked or ignored files, and of uncommitted edits.
    """
    entries = {}
    for row in git("ls-tree", "-r", "-z", "HEAD", "--", *BUILD_PATHS).split(b"\0"):
        if not row:
            continue
        meta, path = row.split(b"\t", 1)
        mode, kind, oid = meta.decode().split(" ")
        require(
            kind == "blob" and mode == "100644",
            f"J6 build input is not a regular file: {path.decode()}",
        )
        entries[path.decode()] = oid
    for path in BUILD_PATHS:
        require(
            any(name == path or name.startswith(path + "/") for name in entries),
            f"J6 build input is missing: {path}",
        )
    oids = sorted(set(entries.values()))
    out, pos, blobs = git("cat-file", "--batch", data=("\n".join(oids) + "\n").encode()), 0, {}
    for oid in oids:
        end = out.index(b"\n", pos)
        header = out[pos:end].split()
        require(
            len(header) == 3 and header[0].decode() == oid and header[1] == b"blob",
            "J6 build input blob listing drift",
        )
        start = end + 1
        blobs[oid] = out[start : start + int(header[2])]
        require(len(blobs[oid]) == int(header[2]), "J6 build input blob truncated")
        pos = start + int(header[2]) + 1
    require(pos == len(out), "J6 build input blob listing drift")
    return {name: blobs[oid] for name, oid in sorted(entries.items())}


def exported_inputs():
    """Raw bytes of the same inputs for a tree without Git metadata (mutation runner)."""
    names = set()
    for path in BUILD_PATHS:
        item = ROOT / path
        if item.is_dir():
            names.update(
                p.relative_to(ROOT).as_posix()
                for p in item.rglob("*")
                if p.is_file() and "__pycache__" not in p.parts and p.suffix != ".pyc"
            )
        elif item.is_file():
            names.add(path)
        else:
            raise ValueError(f"J6 build input is missing: {path}")
    return {name: (ROOT / name).read_bytes() for name in sorted(names)}


def input_files():
    """Build inputs from the committed Git blobs, or raw bytes only when there is no `.git`."""
    return committed_inputs() if has_git() else exported_inputs()


def build_inputs():
    """SHA-256 of every file the registered image build reads."""
    return {name: sha(raw) for name, raw in input_files().items()}


def stage_context(destination):
    """Write the exact hashed bytes as the Docker build context; return what is on disk."""
    for name, raw in input_files().items():
        target = destination / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(raw)
        target.chmod(0o644)
    staged = {
        p.relative_to(destination).as_posix(): sha(p.read_bytes())
        for p in sorted(destination.rglob("*"))
        if p.is_file()
    }
    return dict(sorted(staged.items()))


def build_registration():
    return {**BUILD, "inputs_sha256": sha(encode(build_inputs()))}


def built_images(images):
    require(
        isinstance(images, dict)
        and set(images) == set(BUILD["targets"])
        and all(
            isinstance(ref, str)
            and re.fullmatch(rf"{re.escape(REGISTRY)}/j6-{role}@sha256:[0-9a-f]{{64}}", ref)
            for role, ref in images.items()
        ),
        "J6 built image reference drift",
    )
    return images


def inputs_digest(paths):
    return sha(encode({name: sha((ROOT / name).read_bytes()) for name in paths}))


def candidate():
    return {
        "harness_sha256": inputs_digest(SOURCE_INPUTS),
        "overlay_sha256": inputs_digest(
            ("scripts/j6_overlay.py", "deploy/k8s/connection-budget.json")
        ),
        "migration_sha256": sha(encode(migrations())),
        "protocol_sha256": sha(
            (ROOT / "experiments/portfolio/backlog-recovery/protocol.md").read_bytes()
        ),
    }


def screen(values):
    require(
        isinstance(values, list)
        and len(values) == 3
        and all(
            isinstance(v, dict)
            and v.get("valid") is True
            and v.get("completed") is True
            and v.get("mode") == "on"
            and v.get("distinct_published") == 3600
            and type(v.get("active_duration_ns")) is int
            and v["active_duration_ns"] > 0
            and isinstance(v.get("evidence"), str)
            and v["evidence"].strip()
            for v in values
        )
        and sorted(v.get("pair", 0) for v in values) == [1, 2, 3],
        "J6 needs three reviewed, valid completed repaired J9a seeded pairs",
    )
    minimum = min(
        Fraction(v["distinct_published"] * SECOND, v["active_duration_ns"]) for v in values
    )
    rows = [
        {
            "rate": rate,
            "outage": outage,
            "redispatch": math.ceil(outage / 30),
            "demand": str(Decimal(rate) * (6 + math.ceil(outage / 30))),
        }
        for rate, outage in GRID
    ]
    selected = next(
        (row for row in rows if Fraction(row["demand"]) <= minimum * Fraction(3, 5)), None
    )
    require(selected is not None, "J6 frozen rate screen found no eligible row")
    return {"minimum": str(minimum), "positive_inputs": values, "grid": rows, "selected": selected}


def check_registration(registration):
    """The registration schema, shared by hosted admission and the offline verifier.

    It checks shape and internal consistency only. Admission additionally
    compares the pins and build hash with the checkout it runs on.
    """
    require(
        isinstance(registration, dict) and "images" not in registration,
        "J6 registration must not pin pre-published images",
    )
    require(
        set(registration) == REGISTRATION_KEYS,
        "J6 registration keys differ from the registered schema",
    )
    build, pins = registration["build"], registration["pins"]
    require(
        isinstance(registration["head"], str)
        and COMMIT.fullmatch(registration["head"])
        and isinstance(registration["campaign"], str)
        and re.fullmatch(r"j6-[a-z0-9-]{1,24}", registration["campaign"])
        and isinstance(registration["review"], str)
        and registration["review"].strip(),
        "J6 requires a reviewed campaign registration",
    )
    require(
        isinstance(build, dict)
        and set(build) == {*BUILD, "inputs_sha256"}
        and {k: v for k, v in build.items() if k != "inputs_sha256"} == BUILD
        and isinstance(build["inputs_sha256"], str)
        and DIGEST.fullmatch(build["inputs_sha256"]),
        "J6 registration build recipe shape drift",
    )
    require(
        isinstance(pins, dict)
        and set(pins) == PIN_KEYS
        and all(isinstance(v, str) and DIGEST.fullmatch(v) for v in pins.values()),
        "J6 registration source pins shape drift",
    )
    return screen(registration["j9a_rates"])


def admit(registration, *, job, head, event_head, ref, attempt, event, private, runner):
    check_registration(registration)
    require(attempt == "1", "J6 refuses hosted retries")
    require(
        job in JOBS
        and event == "workflow_dispatch"
        and private is False
        and runner == "github-hosted"
        and BRANCH.fullmatch(ref),
        "J6 requires a public GitHub-hosted dispatch off main",
    )
    require(
        COMMIT.fullmatch(head) and head == event_head == registration["head"],
        "J6 exact-head pin mismatch",
    )
    require(registration["pins"] == candidate(), "J6 source inventory pin mismatch")
    require(
        registration["build"] == build_registration(),
        "J6 build recipe or input hash mismatch",
    )
    return screen(registration["j9a_rates"])


def cells(job):
    if job == "qualification":
        return [("qualification", 1, ARM_ORDERS[0])]
    if job == "controls":
        return [("no-outage", 1, ("pg", "kafka")), ("kill-at-ack", 1, ("kafka", "pg"))]
    repeat = JOBS.index(job)
    return [("outage", repeat, ARM_ORDERS[repeat - 1])]


def plan(prefix, head, run, job):
    require(
        re.fullmatch(r"j6-[a-z0-9-]{1,24}", prefix)
        and COMMIT.fullmatch(head)
        and re.fullmatch(r"[1-9][0-9]{0,15}", run)
        and job in JOBS,
        "J6 invalid campaign identity",
    )
    campaign = f"{prefix}-{head[:12]}-{run}-{job}"
    pairs = []
    for cell, repeat, order in cells(job):
        source = f"{campaign}/{cell}/{repeat}"
        workload = sha(source.encode())[:32]
        arms = [
            {"arm": arm, "execution_id": f"j6-{sha(f'{head}/{source}/{arm}'.encode())[:32]}"}
            for arm in order
        ]
        pairs.append(
            {
                "cell": cell,
                "repeat": repeat,
                "seed_source": source,
                "workload_id": workload,
                "seed": int(workload[:8], 16) >> 1,
                "namespace": f"j6-{workload}",
                "arms": arms,
            }
        )
    return {"campaign_id": campaign, "head": head, "run_id": run, "job": job, "pairs": pairs}


def planned_rows(pair, count, rate):
    """The J2 pure plan's comparable rows, derived without any runtime input."""
    run, rows = pair["workload_id"], []
    for i in range(count):
        key = f"dur053-{run}-{pair['seed']}-{i:06d}"
        payload = {"run_id": run, "sequence": i}
        rows.append(
            {
                "workflow_id": key,
                "key": key,
                "activity": "pure.echo",
                "scheduled_ns": int(float(i) * 1e9 / float(rate)),
                "request": {
                    "actor_id": "dur053-loadgen",
                    "definition_id": f"dur053-{run}-pure.echo",
                    "definition_version": 1,
                    "initial_input": payload,
                    "initial_node_id": "pure.echo",
                    "namespace": pair["namespace"],
                    "payload": payload,
                    "submission_key": key,
                    "workflow_id": key,
                },
            }
        )
    return rows


def identity_precommit(registration, campaign, grid):
    """Every concrete identity, seed and planned byte digest of one job.

    The result is a pure function of the registration, the run ID and the
    reviewed head, so it leaves the job no free choice.
    """
    pairs = []
    for pair in campaign["pairs"]:
        row = schedule(campaign["campaign_id"], pair, pair["arms"][0], grid, 0)
        planned = planned_rows(pair, row["count"], row["rate"])
        pairs.append(
            {
                **pair,
                "count": row["count"],
                "rate": row["rate"],
                "planned_sha256": sha(encode(planned)),
            }
        )
    return {
        "schema": PRECOMMIT_SCHEMA,
        "formulas": dict(IDENTITY_FORMULAS),
        "prefix": registration["campaign"],
        "campaign_id": campaign["campaign_id"],
        "head": campaign["head"],
        "run_id": campaign["run_id"],
        "job": campaign["job"],
        "grid": {"rate": grid["rate"], "outage": grid["outage"]},
        "registration_sha256": sha(encode(registration)),
        "pairs": pairs,
    }


def check_precommit(precommit, registration):
    """Recompute a retained precommit from the registered derivation alone."""
    require(
        isinstance(precommit, dict)
        and all(k in precommit for k in ("head", "run_id", "job"))
        and precommit.get("schema") == PRECOMMIT_SCHEMA,
        "J6 identity precommit is malformed",
    )
    require(
        precommit["head"] == registration["head"],
        "J6 identity precommit head differs from the registered reviewed head",
    )
    campaign = plan(
        registration["campaign"], registration["head"], precommit["run_id"], precommit["job"]
    )
    grid = screen(registration["j9a_rates"])["selected"]
    require(
        precommit == identity_precommit(registration, campaign, grid),
        "J6 identity precommit differs from the registered derivation",
    )
    return campaign


def pair_dir(job, pair):
    """Where a job retains one pair's arm evidence, relative to its campaign directory."""
    if job == "qualification":
        return "qualification"
    if job == "controls":
        return f"controls/{pair['cell']}"
    return f"outage-{pair['repeat']}"


def schedule(campaign, pair, arm, grid, origin):
    rate, outage = Decimal(grid["rate"]), grid["outage"]
    warmup = 0 if pair["cell"] == "kill-at-ack" else 60
    count = 300 + int(rate * warmup)
    slot_end = int(count * 1e9 / float(rate))
    return {
        "dispatch_journal": "j2.dispatch-journal.v1",
        "campaign": campaign,
        "cell": pair["cell"],
        "namespace": pair["namespace"],
        "seed": pair["seed"],
        "rate": str(rate),
        "count": count,
        "cap": 16,
        "request_timeout": "10s",
        "origin_ns": origin,
        "warmup_end_ns": origin + warmup * SECOND,
        "stop_ns": origin + (slot_end if not warmup else (warmup + outage) * SECOND),
        "arm": "pure",
        "workload_id": pair["workload_id"],
        "execution_id": arm["execution_id"],
    }


def allowances(outage):
    return {
        "setup": 30 * 60,
        "build": 10 * 60,
        "reset": 8 * 60,
        "run": 60 * math.ceil((60 + outage + 600) / 60),
        "export": 5 * 60,
        "qualification_checks": 20 * 60,
        "final": 15 * 60,
    }


def forecast(
    job, outage, *, elapsed=0, remaining=None, setup=True, observed=None, qualification_checks=True
):
    allow = allowances(outage)
    observed = observed or {}
    require(
        set(observed) <= allow.keys() and all(type(v) is int and v >= 0 for v in observed.values()),
        "J6 invalid observed stage timings",
    )
    stages = {key: max(seconds, observed.get(key, 0)) for key, seconds in allow.items()}
    n = (4 if job == "controls" else 2) if remaining is None else remaining
    total = (
        elapsed
        + stages["final"]
        + n * sum(stages[k] for k in ("reset", "run", "export"))
        + setup * (stages["setup"] + stages["build"])
        + (job == "qualification" and qualification_checks) * stages["qualification_checks"]
    )
    require(total <= CAP[job] * 60, "J6 job budget stop")
    return {
        "elapsed_seconds": elapsed,
        "forecast_seconds": total,
        "remaining_arms": n,
        "stage_seconds": stages,
        "cap_seconds": CAP[job] * 60,
    }


def measurement_forecast(outage, receipt, observed):
    require(
        0 < receipt["wall_seconds"] <= CAP["qualification"] * 60
        and 0 < receipt["packet_bytes"] <= PACKET_CAP,
        "J6 qualification exceeded a budget",
    )
    result = {job: forecast(job, outage, observed=observed) for job in JOBS[1:]}
    require(
        receipt["wall_seconds"] + sum(x["forecast_seconds"] for x in result.values())
        <= TOTAL_CAP * 60
        and receipt["packet_bytes"] + 4 * PACKET_CAP <= TOTAL_PACKETS,
        "J6 campaign budget stop",
    )
    return result


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=("pins", "build", "dry-run", "measurement-admission"))
    parser.add_argument("--registration", type=Path)
    parser.add_argument("--qualification", type=Path)
    parser.add_argument("--qualification-sha")
    parser.add_argument("--qualification-run")
    args = parser.parse_args()
    if args.mode == "pins":
        result = candidate()
    elif args.mode == "build":
        result = build_registration()
    elif args.mode == "measurement-admission":
        from j6_hosted import qualification

        if not all(
            (args.registration, args.qualification, args.qualification_sha, args.qualification_run)
        ):
            parser.error(
                "measurement admission needs registration, qualification receipt, SHA and run"
            )
        registration = json.loads(args.registration.read_bytes())
        selection = check_registration(registration)
        require(registration["pins"] == candidate(), "J6 source inventory pin mismatch")
        receipt = qualification(args, registration, selection)
        result = measurement_forecast(
            selection["selected"]["outage"], receipt, receipt["observed_seconds"]
        )
    else:
        head = "a" * 40
        result = {
            "matrix": [plan("j6-tooling", head, "1", job) for job in JOBS],
            "forecasts": {
                outage: {job: forecast(job, outage) for job in JOBS} for _, outage in GRID
            },
            "cap_minutes": TOTAL_CAP,
        }
    print(json.dumps(result, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
