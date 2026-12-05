"""Verify retained J6 packets and assemble the campaign's result record."""

import argparse
import hashlib
import json
import zipfile
from pathlib import Path, PurePosixPath

from j6_overlay import encode, sha
from j6_plan import (
    DEATH_ROWS,
    DEATH_SCHEMA,
    DEATH_TEXT_CHARS,
    DIAGNOSTIC_COMMANDS,
    DIAGNOSTIC_FIELD_CHARS,
    DIAGNOSTIC_MEMBER_BYTES,
    DIAGNOSTIC_NAME_CHARS,
    DIAGNOSTIC_STEP_STATUSES,
    DIAGNOSTIC_STEPS,
    DIAGNOSTICS_SCHEMA,
    JOBS,
    PACKET_CAP,
    PLATFORM_MANIFESTS,
    RESTART_NAME_CHARS,
    RESTART_ROWS,
    RESTARTS_SCHEMA,
    TOTAL_PACKETS,
    built_images,
    check_precommit,
    check_registration,
    pair_dir,
    plan,
    planned_rows,
    require,
    schedule,
)
from j6_verify import sender_rows

ROOT = "experiments/portfolio/backlog-recovery"
PLAN_FIELDS = ("workflow_id", "key", "activity", "scheduled_ns", "request")
STOP_CHARS = 8000
EXPECTED = {
    "qualification": ["qualification"],
    **{f"outage-{i}": ["outage"] for i in range(1, 4)},
    "controls": ["no-outage", "kill-at-ack"],
}


def read_packet(path):
    require(path.stat().st_size <= PACKET_CAP, "J6 stored packet exceeds the job cap")
    with zipfile.ZipFile(path) as archive:
        names = archive.namelist()
        require(len(names) == len(set(names)), "J6 repeated packet members")
        indices = [PurePosixPath(name) for name in names if name.endswith("/index.json")]
        require(len(indices) == 1, "J6 packet index inventory drift")
        base = indices[0].parent
        require(
            base.parent.as_posix() == ROOT and base.name.startswith("j6-"),
            "J6 packet evidence root drift",
        )
        index = json.loads(archive.read(indices[0].as_posix()))
        require(index["schema"] == "j6.index.v1", "J6 evidence index schema drift")
        require(
            set(names) == {str(base / name) for name in index["files"]} | {indices[0].as_posix()},
            "J6 packet does not cover its evidence index",
        )
        require(
            all(
                ".." not in PurePosixPath(name).parts and not name.startswith("/")
                for name in index["files"]
            ),
            "J6 invalid packet member name",
        )
        for name, entry in index["files"].items():
            with archive.open(str(base / name)) as handle:
                require(
                    archive.getinfo(str(base / name)).file_size == entry["bytes"]
                    and hashlib.file_digest(handle, "sha256").hexdigest() == entry["sha256"],
                    f"J6 packet member digest drift: {name}",
                )
        campaign = json.loads(archive.read(str(base / "campaign.json")))
        require(campaign["campaign_id"] == base.name, "J6 packet campaign identity drift")
        summary = json.loads(archive.read(str(base / "paired-summary.json")))
        verify_identity(archive, base, campaign, summary)
        return campaign, summary


def verify_identity(archive, base, campaign, summary):
    """Bind a packet to the registered reviewed head, identities and retained evidence.

    Every expected identity is recomputed from the registration, so a packet
    cannot supply the derivation it is checked against.
    """
    registration = campaign["registration"]
    grid = check_registration(registration)["selected"]
    require(
        campaign["head"] == registration["head"],
        "J6 packet head differs from the registered reviewed head",
    )
    require(
        campaign.get("artifact_name") == f"j6-{campaign['job']}-{campaign['run_id']}-1",
        "J6 packet artifact name differs from its run and job",
    )
    names = set(archive.namelist())

    def load(name, required, limit=None):
        member = str(base / name)
        require(member in names or not required, f"J6 packet is missing {name}")
        if member not in names:
            return None
        # Size is read from the archive's own header, before anything is decoded.
        require(
            limit is None or archive.getinfo(member).file_size <= limit,
            f"J6 packet member exceeds its size limit: {name}",
        )
        # A member that is present must decode to an object: JSON null or any
        # other value is malformed evidence, not an absent optional member.
        value = json.loads(archive.read(member))
        require(isinstance(value, dict), f"J6 packet member is not a JSON object: {name}")
        return value

    def member_bytes(name):
        require(str(base / name) in names, f"J6 packet is missing {name}")
        return archive.read(str(base / name))

    # Failure evidence from a setup that stopped. A packet that passed has none.
    diagnostics = load("setup-diagnostics.json", False, DIAGNOSTIC_MEMBER_BYTES)
    if diagnostics is not None:
        require(campaign["status"] == "FAIL", "J6 passing packet holds setup diagnostics")
        verify_diagnostics(diagnostics)
    # Pods that restarted or were not Ready when a run stopped. A packet that passed has none.
    restarts = load("pod-restarts.json", False, DIAGNOSTIC_MEMBER_BYTES)
    if restarts is not None:
        require(campaign["status"] == "FAIL", "J6 passing packet holds pod restart evidence")
        verify_restarts(restarts)
    # The consumer kill's per-pod death proof attempts. A packet that passed has none.
    deaths = load("death-proofs.json", False, DIAGNOSTIC_MEMBER_BYTES)
    if deaths is not None:
        require(campaign["status"] == "FAIL", "J6 passing packet holds death proof attempts")
        verify_deaths(deaths)
    sealed = {str(base / "identity-precommit.json"), str(base / "identity-precommit.sha256")}
    if campaign.get("identity_precommit_sha256") is None:
        # A run that stopped before it could seal anything: nothing may claim a seal.
        expected = plan(
            registration["campaign"], registration["head"], campaign["run_id"], campaign["job"]
        )
        require(
            campaign["status"] == "FAIL"
            and not sealed & names
            and diagnostics is None
            and restarts is None
            and deaths is None
            and not {str(base / "image-build.json"), str(base / "image-inventory.json")} & names
            and summary == []
            and all(row["status"] == "UNPERFORMED" for row in campaign["cell_ledger"].values())
            and all(
                campaign[key] == expected[key] for key in ("campaign_id", "head", "run_id", "job")
            )
            and campaign["pairs"] == expected["pairs"],
            "J6 packet without an identity seal is not a failed-before-seal record",
        )
        return
    require(sealed <= names, "J6 identity precommit is missing")
    raw = archive.read(str(base / "identity-precommit.json"))
    digest = hashlib.sha256(raw).hexdigest()
    require(
        digest == campaign["identity_precommit_sha256"]
        and archive.read(str(base / "identity-precommit.sha256"))
        == f"{digest}  identity-precommit.json".encode() + bytes([10]),
        "J6 identity precommit digest drift",
    )
    precommit = json.loads(raw)
    expected = check_precommit(precommit, registration)
    require(
        all(campaign[key] == expected[key] for key in ("campaign_id", "head", "run_id", "job"))
        and campaign["pairs"] == expected["pairs"],
        "J6 packet campaign differs from its identity precommit",
    )
    passed = campaign["status"] == "PASS"
    planned = {(p["cell"], p["repeat"]): p["planned_sha256"] for p in precommit["pairs"]}
    for row in summary:
        require(
            (row["cell"], row["repeat"]) in planned
            and row["kafka"]["plan_sha256"]
            == row["pg"]["plan_sha256"]
            == planned[(row["cell"], row["repeat"])],
            "J6 arm workload differs from the sealed planned digest",
        )
    verify_images(campaign, registration, load, passed)
    if passed:
        require(
            [(row["cell"], row["repeat"]) for row in summary] == list(planned),
            "J6 packet summary differs from the sealed pairs",
        )
        for pair in precommit["pairs"]:
            verify_pair(campaign, pair, precommit, summary, base, load, member_bytes, grid)


def is_int(value):
    return isinstance(value, int) and not isinstance(value, bool)


def is_text(value, limit):
    return isinstance(value, str) and len(value) <= limit


def verify_diagnostics(value):
    """Failure diagnostics are closed-schema, bounded data: keys, types and lengths are checked."""
    require(
        isinstance(value, dict)
        and set(value)
        <= {"schema", "error", "error_type", "steps", "commands", "diagnostics_error"}
        and {"schema", "error", "error_type", "steps", "commands"} <= set(value)
        and value["schema"] == DIAGNOSTICS_SCHEMA
        and is_text(value["error"], DIAGNOSTIC_FIELD_CHARS)
        and is_text(value["error_type"], DIAGNOSTIC_NAME_CHARS)
        and is_text(value.get("diagnostics_error", ""), DIAGNOSTIC_FIELD_CHARS)
        and isinstance(value["steps"], list)
        and len(value["steps"]) <= DIAGNOSTIC_STEPS
        and isinstance(value["commands"], list)
        and len(value["commands"]) <= DIAGNOSTIC_COMMANDS,
        "J6 setup diagnostics are malformed",
    )
    for row in value["steps"]:
        require(
            isinstance(row, dict)
            and set(row) == {"step", "status", "seconds"}
            and is_text(row["step"], DIAGNOSTIC_NAME_CHARS)
            and row["status"] in DIAGNOSTIC_STEP_STATUSES
            and (is_int(row["seconds"]) or isinstance(row["seconds"], float))
            and not isinstance(row["seconds"], bool)
            and 0 <= row["seconds"] <= 86_400,
            "J6 setup diagnostics are malformed: step",
        )
    texts = ("args", "stdout", "stderr", "error")
    for row in value["commands"]:
        require(
            isinstance(row, dict)
            and set(row) <= {"name", "returncode", "dropped_bytes", *texts}
            and is_text(row.get("name"), DIAGNOSTIC_NAME_CHARS)
            and all(is_text(row.get(field, ""), DIAGNOSTIC_FIELD_CHARS) for field in texts)
            and all(is_int(row.get(f, 0)) for f in ("returncode", "dropped_bytes"))
            and 0 <= row.get("dropped_bytes", 0) <= 1 << 40,
            "J6 setup diagnostics hold an unbounded, unknown or non-text field",
        )


def verify_restarts(value):
    """Pod restart evidence is closed-schema, bounded data: keys, types and lengths are checked."""
    require(
        isinstance(value, dict)
        and set(value) <= {"schema", "pods", "error"}
        and {"schema", "pods"} <= set(value)
        and value["schema"] == RESTARTS_SCHEMA
        and is_text(value.get("error", ""), DIAGNOSTIC_FIELD_CHARS)
        and isinstance(value["pods"], list)
        and len(value["pods"]) <= RESTART_ROWS,
        "J6 pod restart evidence is malformed",
    )
    required = {"pod", "container", "phase", "ready", "restart_count"}
    optional = {"waiting_reason", "terminated", "previous_log", "log_error", "probe_error"}
    texts = ("previous_log", "log_error", "probe_error", "waiting_reason")
    stamps = {"reason", "exit_code", "message", "started_at", "finished_at"}
    for row in value["pods"]:
        last = row.get("terminated") if isinstance(row, dict) else None
        require(
            isinstance(row, dict)
            and required <= set(row) <= required | optional
            and is_text(row["pod"], RESTART_NAME_CHARS)
            and is_text(row["container"], RESTART_NAME_CHARS)
            and is_text(row["phase"], DIAGNOSTIC_NAME_CHARS)
            and isinstance(row["ready"], bool)
            and is_int(row["restart_count"])
            and 0 <= row["restart_count"] <= 1_000_000
            and all(is_text(row.get(name, ""), DIAGNOSTIC_FIELD_CHARS) for name in texts)
            and (
                last is None
                or (
                    isinstance(last, dict)
                    and set(last) == stamps
                    and all(
                        is_text(last[k], DIAGNOSTIC_FIELD_CHARS)
                        for k in ("reason", "message", "started_at", "finished_at")
                    )
                    and (last["exit_code"] is None or is_int(last["exit_code"]))
                    and abs(last["exit_code"] or 0) <= 1 << 16
                )
            ),
            "J6 pod restart evidence holds an unbounded, unknown or non-text field",
        )


def verify_deaths(value):
    """Death proof attempts are closed-schema, bounded data: keys, types and lengths are checked."""
    require(
        isinstance(value, dict)
        and set(value) <= {"schema", "bound_seconds", "pods", "pods_remaining", "pods_error"}
        and {"schema", "bound_seconds", "pods"} <= set(value)
        and value["schema"] == DEATH_SCHEMA
        and value["bound_seconds"] == 5
        and (value.get("pods_remaining") is None or is_int(value["pods_remaining"]))
        and is_text(value.get("pods_error", ""), DEATH_TEXT_CHARS)
        and isinstance(value["pods"], list)
        and len(value["pods"]) <= DEATH_ROWS,
        "J6 death proof attempts are malformed",
    )
    required = {"pod_uid", "container_id", "expected_exit_code", "attempts", "found"}
    optional = {"exit_code", "finished_at", "http_status", "last_error", "reader"}
    texts = ("last_error", "reader", "finished_at")
    for row in value["pods"]:
        require(
            isinstance(row, dict)
            and required <= set(row) <= required | optional
            and is_text(row["pod_uid"], RESTART_NAME_CHARS)
            and is_text(row["container_id"], RESTART_NAME_CHARS)
            and row["expected_exit_code"] in {86, 137}
            and is_int(row["attempts"])
            and 0 <= row["attempts"] <= 1_000_000
            and isinstance(row["found"], bool)
            and all(is_text(row.get(name, ""), DEATH_TEXT_CHARS) for name in texts)
            and all(
                row.get(name) is None or is_int(row[name]) for name in ("exit_code", "http_status")
            )
            and abs(row.get("exit_code") or 0) <= 1 << 16,
            "J6 death proof attempts hold an unbounded, unknown or non-text field",
        )


def verify_images(campaign, registration, load, passed):
    """Cross-check the retained build and node inventory with the registration.

    A PASS packet holds both records. A FAIL packet holds whatever the run
    reached: the build record alone when setup failed after the build, both
    when the run failed later, and each is checked against the registration.
    The node inventory is only ever written after a build record, so it cannot
    stand without one.
    """
    build = load("image-build.json", passed)
    inventory = load("image-inventory.json", passed)
    require(
        build is not None or inventory is None,
        "J6 packet holds a node inventory without its build record",
    )
    images = campaign.get("images")
    if images is not None:
        built_images(images)
    if build is None:
        require(not passed, "J6 packet is missing its image records")
        return
    recipe = registration["build"]
    require(
        build["recipe"] == recipe
        and build["head"] == campaign["head"] == registration["head"]
        and build["inputs_sha256"] == recipe["inputs_sha256"] == sha(encode(build["inputs"]))
        and built_images(build["images"]) == images
        and {role: t["ref"] for role, t in build["targets"].items()} == images,
        "J6 image build record differs from the registration",
    )
    require(
        inventory is None or set(inventory) == set(images),
        "J6 node inventory roles differ from the built images",
    )
    for role, ref in images.items():
        manifest = build["registry_manifests"][role]
        require(
            manifest["media_type"] in PLATFORM_MANIFESTS
            and manifest["manifest_sha256"] == ref.split("@")[1]
            and (manifest["os"], manifest["architecture"]) == ("linux", "amd64"),
            f"J6 image inventory differs from the built {role} image",
        )
        if inventory is not None:
            node = inventory[role]
            require(
                node["image"] == ref
                and node["manifest"]["config"]["digest"] == manifest["config_digest"]
                and node["config"]["config"]["Labels"]["org.opencontainers.image.revision"]
                == campaign["head"],
                f"J6 image inventory differs from the built {role} image",
            )


def verify_pair(campaign, pair, precommit, summary, base, load, member_bytes, grid):
    """Each arm's retained schedule, sender journal and summary, and the pair's equivalence record.

    The schedule is derived again from the recorded origin and the registered
    rate screen and compared whole, and the sender's precommit is replayed from
    the retained journal instead of trusting the copy in the plan record.
    """
    folder = PurePosixPath(pair_dir(campaign["job"], pair))
    (row,) = [r for r in summary if (r["cell"], r["repeat"]) == (pair["cell"], pair["repeat"])]
    equivalence = load(str(folder / "equivalence.json"), True)
    arms = equivalence.get("arms")
    require(
        equivalence.get("schema") == "j6.equivalence.v1",
        f"J6 pair equivalence record has the wrong schema: {folder}",
    )
    require(
        equivalence.get("status") == "PASS",
        f"J6 pair equivalence record is not a PASS: {folder}",
    )
    require(
        isinstance(arms, dict)
        and {name: (a.get("arm"), a.get("execution_id")) for name, a in arms.items()}
        == {a["arm"]: (a["arm"], a["execution_id"]) for a in pair["arms"]},
        f"J6 pair equivalence record names other arms than the sealed pair: {folder}",
    )
    require(
        equivalence["post_run"]["workload_sha256"] == pair["planned_sha256"],
        f"J6 pair equivalence record differs from the sealed digest: {folder}",
    )
    for arm in pair["arms"]:
        where = folder / arm["arm"]
        sched = load(str(where / "schedule.json"), True)
        plan_record = load(str(where / "precommit-plan.json"), True)
        origin = sched.get("origin_ns")
        require(
            type(origin) is int
            and sched == schedule(precommit["campaign_id"], pair, arm, grid, origin),
            f"J6 arm schedule differs from the registered derivation: {where}",
        )
        require(
            plan_record["workload_sha256"] == pair["planned_sha256"]
            and load(str(where / "arm.json"), True) == row[arm["arm"]],
            f"J6 arm evidence differs from its sealed identity: {where}",
        )
        verify_journal(
            member_bytes(str(where / "dispatch.jsonl")),
            member_bytes(str(where / "schedule.json")),
            plan_record,
            pair,
            arm,
            sched,
            where,
        )


def verify_journal(journal, schedule_raw, plan_record, pair, arm, sched, where):
    """The retained sender journal replays whole, with the sealed plan and the cited precommit."""
    lines = journal.splitlines(keepends=True)
    count = sched["count"]
    require(
        journal.endswith(bytes([10])) and len(lines) > count + 1,
        f"J6 sender journal is incomplete: {where}",
    )
    rows = [json.loads(line) for line in lines]
    header, seal = rows[0], rows[count + 1]
    require(
        header["event"] == "plan"
        and header["schedule_sha256"] == sha(schedule_raw)
        and header["execution_id"] == arm["execution_id"],
        f"J6 sender journal is not bound to its schedule: {where}",
    )
    require(
        [
            {
                name: r[name]
                for name in ("workflow_id", "key", "activity", "scheduled_ns", "request")
            }
            for r in header["plan"]["rows"]
        ]
        == planned_rows(pair, count, sched["rate"]),
        f"J6 sender journal plan differs from the sealed workload: {where}",
    )
    require(
        seal["event"] == "precommit"
        and seal["count"] == count
        and seal["sha256"] == sha(b"".join(lines[: count + 1])),
        f"J6 sender journal precommit does not seal its plan: {where}",
    )
    require(
        plan_record["precommit"] == seal,
        f"J6 plan record precommit differs from the retained journal: {where}",
    )
    # The sealed prefix is bound above. The whole journal must also replay as
    # the arm verifier replays it: every intent against the schedule, every
    # outcome, and the closing seal. A journal cut at its precommit, as the
    # sender leaves it before any outcome, is not a completed dispatch record.
    try:
        sender_rows(journal, schedule_raw)
    except (ValueError, KeyError, IndexError, TypeError) as err:
        raise ValueError(f"J6 sender journal does not replay: {where}: {err!r}") from err


def envelope(pairs, key):
    values = [[p[a]["timings"].get(key) for p in pairs] for a in ("kafka", "pg")]
    if any(value is None for arm in values for value in arm):
        return None
    (low_k, high_k), (low_p, high_p) = [
        (min(v[0] for v in arm), max(v[1] for v in arm)) for arm in values
    ]
    outcome = (
        "KAFKA_FASTER" if high_k < low_p else "POSTGRES_FASTER" if high_p < low_k else "TIE_OR_NULL"
    )
    return {
        "class": outcome,
        "kafka": [low_k, high_k],
        "pg": [low_p, high_p],
        "paired_k_minus_p": [[k[0] - p[1], k[1] - p[0]] for k, p in zip(*values, strict=True)],
    }


def results(packets):
    if packets:
        registration = packets[0][0]["registration"]
        require(
            all(c["registration"] == registration and c["run_attempt"] == 1 for c, _ in packets),
            "J6 packet registration or attempt differs",
        )
    jobs = {c["job"]: (c, paired) for c, paired in packets}
    require(len(jobs) == len(packets), "J6 duplicate job packet")
    if "qualification" in jobs:
        qualification = jobs["qualification"][0]
        require(
            all(
                c.get("qualification_campaign_id") == qualification["campaign_id"]
                for c, _ in packets
                if c["job"] != "qualification"
            ),
            "J6 measurement packets did not use the retained qualification",
        )
    require(
        len({c["run_id"] for c, _ in packets if c["job"] != "qualification"}) <= 1
        and len({c["campaign_id"] for c, _ in packets}) == len(packets),
        "J6 packet campaigns or measurement runs differ",
    )
    bad, integrity, censored = {}, [], []
    outage = []
    for job in JOBS:
        if job not in jobs:
            bad[job] = "unperformed or evidence unavailable"
            continue
        c, paired = jobs[job]
        if (
            c["status"] != "PASS"
            or [row["cell"] for row in paired] != EXPECTED[job]
            or any(row["equivalence"] != "PASS" for row in paired)
        ):
            bad[job] = c.get("stop", "failed gate or incomplete pair")
        for a in c["cell_ledger"].values():
            if a["status"] == "INTEGRITY_FAILURE":
                integrity.append({"job": job, **a})
        for p in paired:
            if job.startswith("outage-"):
                outage.append(p)
            for arm in ("kafka", "pg"):
                if p[arm]["status"] == "CENSORED_DRAIN":
                    censored.append({"job": job, "arm": arm, "residual": p[arm]["residual"]})
    outcome = "INTEGRITY_FAILURE" if integrity else "INVALID_OR_INCOMPLETE" if bad else "VALID"
    timing = {}
    if outcome == "VALID":
        timing["m1_ns"] = envelope(outage, "m1_ns")
        timing["m2_ns"] = {"class": "CENSORED_DRAIN"} if censored else envelope(outage, "m2_ns")
    return {
        "status": outcome,
        "invalid_or_unperformed": bad,
        "integrity": integrity,
        "censored": censored,
        "timing": timing,
    }


def markdown(packets):
    report = results(packets)
    text = ["# J6 backlog recovery", "", f"Campaign disposition **{report['status']}**.", ""]
    for job, reason in report["invalid_or_unperformed"].items():
        # A command failure is several lines: the first leads the bullet and the
        # rest follow as an indented block, bounded however the packet was written.
        head, *rest = str(reason)[:STOP_CHARS].splitlines() or [""]
        text.append(f"- {job} — {head}")
        if rest:
            text.extend(["", *("        " + line for line in rest), ""])
    for detail in report["integrity"]:
        text.append(f"- Integrity finding — {json.dumps(detail, sort_keys=True)}")
    text.extend(
        [
            "",
            "## Arm evidence",
            "",
            "| Cell | Arm | Status | M1 (ns) | M2 (ns) | Unpublished task rows | "
            "Unread notices (definite to possible) | Backlog identities |",
            "| --- | --- | --- | --- | --- | ---: | --- | ---: |",
        ]
    )
    for campaign, pairs in packets:
        for pair in pairs:
            for name in ("kafka", "pg"):
                arm = pair[name]
                restart, timings = arm["restart"], arm["timings"]
                unread = restart["published_unread"]
                text.append(
                    f"| {campaign['job']}/{pair['cell']} | {name} | {arm['status']} | "
                    f"{timings.get('m1_ns', '—')} | {timings.get('m2_ns', '—')} | "
                    f"{restart['unpublished']['task']} | "
                    f"{unread['definite']}–{unread['possible']} | "
                    f"{len(restart['backlog_identities'])} |"
                )
    text.extend(
        [
            "",
            "## Timing bounds, paired differences and residuals",
            "",
            *(
                "    " + line
                for line in json.dumps(
                    {"timing": report["timing"], "censored": report["censored"]},
                    indent=2,
                    sort_keys=True,
                ).splitlines()
            ),
            "",
        ]
    )
    if packets:
        grid = packets[0][0]["screen"]["selected"]
        text.append(
            f"The registered fixture specifies {grid['rate']} pure workflows/s and a "
            f"{grid['outage']} s outage on single-node kind. Both paths use fixed consumer "
            "slots and acknowledge after a durable claim or durable duplicate disposition. "
            "Kafka remains the event transport in both arms. The comparison covers these "
            "two task paths with their registered relay coupling and static lane assignment."
        )
    return "\n".join(text) + "\n"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("packets", nargs="+", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    require(
        len(args.packets) <= 5 and sum(p.stat().st_size for p in args.packets) <= TOTAL_PACKETS,
        "J6 total stored packet budget exceeded",
    )
    packets = [read_packet(p) for p in args.packets]
    args.output.write_text(markdown(packets), encoding="utf-8")


if __name__ == "__main__":
    main()
