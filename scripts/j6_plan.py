"""Admission, identities and time reservations for J6."""

import argparse
import json
import math
import re
from decimal import Decimal
from fractions import Fraction
from pathlib import Path

from j6_overlay import ROOT, encode, image_digest, migrations, sha

GRID = (("2.00", 150), ("1.50", 200), ("1.25", 240), ("1.00", 300), ("0.75", 400))
ARM_ORDERS = (("kafka", "pg"), ("pg", "kafka"), ("kafka", "pg"))
JOBS = ("qualification", "outage-1", "outage-2", "outage-3", "controls")
CAP = dict(zip(JOBS, (140, 120, 120, 120, 180), strict=True))
TOTAL_CAP = 680
PACKET_CAP = 500 * 1024**2
TOTAL_PACKETS = 2500 * 1024**2
SECOND = 10**9
BRANCH = re.compile(r"refs/heads/codex/j6-[a-z0-9-]+")
COMMIT = re.compile(r"[a-f0-9]{40}")
SOURCE_INPUTS = (
    "scripts/j6_plan.py",
    "scripts/j6_hosted.py",
    "scripts/j6_cluster.py",
    "scripts/j6_observe.py",
    "scripts/j6_overlay.py",
    "scripts/j6_verify.py",
    "scripts/j6_equivalence.py",
    "scripts/j6_results.py",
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


def admit(registration, *, job, head, event_head, ref, attempt, event, private, runner):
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
        re.fullmatch(r"j6-[a-z0-9-]{1,24}", registration["campaign"])
        and isinstance(registration["review"], str)
        and registration["review"].strip(),
        "J6 requires a reviewed campaign registration",
    )
    require(
        set(registration["images"]) == {"runtime", "worker"}, "J6 reviewed image inventory mismatch"
    )
    for image in registration["images"].values():
        image_digest(image)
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
        + setup * stages["setup"]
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
    parser.add_argument("mode", choices=("pins", "dry-run", "measurement-admission"))
    parser.add_argument("--registration", type=Path)
    parser.add_argument("--qualification", type=Path)
    parser.add_argument("--qualification-sha")
    parser.add_argument("--qualification-run")
    args = parser.parse_args()
    if args.mode == "pins":
        result = candidate()
    elif args.mode == "measurement-admission":
        from j6_hosted import qualification

        if not all(
            (args.registration, args.qualification, args.qualification_sha, args.qualification_run)
        ):
            parser.error(
                "measurement admission needs registration, qualification receipt, SHA and run"
            )
        registration = json.loads(args.registration.read_bytes())
        require(registration["pins"] == candidate(), "J6 source inventory pin mismatch")
        selection = screen(registration["j9a_rates"])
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
