"""Verify retained J6 packets and assemble the campaign's result record."""

import argparse
import hashlib
import json
import zipfile
from pathlib import Path, PurePosixPath

from j6_plan import JOBS, PACKET_CAP, TOTAL_PACKETS, require

ROOT = "experiments/portfolio/backlog-recovery"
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
        return campaign, json.loads(archive.read(str(base / "paired-summary.json")))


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
        text.append(f"- {job} — {reason}")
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
