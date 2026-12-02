"""Independent J9a campaign report from retained hosted packets.

For every completed pair this recomputes each arm's distinct publication rate
from the retained seeded evidence (protocol "Seeded service rate", step 3) and
compares it with the harness verdict. It never loads the large J2 checker
members; workflow-drain outcomes are read from ``verdict.json`` and are
reported as taken from it.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import sys
import zipfile
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

SCHEMA = "j9a.report.v1"
MAX_MEMBER = 64 << 20
TOLERANCE = 1e-9
SECOND = 10**9
CUTOFF_NS = 600 * SECOND
QUIET_NS = 30 * SECOND
FIXTURE_ROWS = 3600
ABOUND = 21_002
GAIN_FLOOR = 3  # registered per-pair floor, applied to unrounded values
ORDERS = {1: ("off", "on"), 2: ("on", "off"), 3: ("off", "on")}
PLANNED_PAIRS = tuple(ORDERS)
STEP_VERDICTS = {"pass", "failed_gate", "overload_unconfirmed"}
EVIDENCE = "evidence"
TIME = re.compile(r"(\d{4})-(\d\d)-(\d\d)T(\d\d):(\d\d):(\d\d)(?:\.(\d{1,9}))?Z")
QUALIFICATIONS = {"qualification", "observer-qualification"}
ARTIFACT = re.compile(
    r"j9a-(pair|bridge|qualification|observer-qualification)-([1-9][0-9]*)-([0-3])"
)


class ReportError(ValueError):
    """A hard error: the packet cannot be reported as given."""


def require(condition: bool, message: str) -> None:
    if not condition:
        raise ReportError(message)


def stream_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        while chunk := stream.read(1 << 20):
            digest.update(chunk)
    return digest.hexdigest()


def parse_ns(value: object) -> int:
    """Parse a DB-clock RFC 3339 UTC timestamp into integer nanoseconds."""
    match = TIME.fullmatch(value) if isinstance(value, str) else None
    require(match is not None, f"invalid timestamp {value!r}")
    assert match is not None
    year, month, day, hour, minute, second = (int(part) for part in match.groups()[:6])
    fraction = (match.group(7) or "").ljust(9, "0")
    seconds = int(datetime(year, month, day, hour, minute, second, tzinfo=UTC).timestamp())
    return seconds * SECOND + int(fraction)


def close(left: float, right: float) -> bool:
    return abs(left - right) <= TOLERANCE * max(abs(left), abs(right))


class Packet:
    """Read-only view of one packet zip that refuses to read oversized members."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self.label = f"{path.parent.name}/{path.name}"
        self.archive = zipfile.ZipFile(path)
        self.infos = {info.filename: info for info in self.archive.infolist()}
        self.aliases: dict[str, dict[str, str]] = {}
        key = f"{EVIDENCE}/equalities.json"
        if key in self.infos:
            raw = json.loads(self.member(key))
            require(isinstance(raw, dict), f"{self.label}: invalid equality record")
            self.aliases = raw

    def close(self) -> None:
        self.archive.close()

    def has(self, name: str) -> bool:
        return name in self.infos or self.alias(name) is not None

    def alias(self, name: str) -> dict[str, str] | None:
        prefix = f"{EVIDENCE}/"
        row = self.aliases.get(name.removeprefix(prefix)) if name.startswith(prefix) else None
        if row is None or f"{prefix}{row.get('source')}" not in self.infos:
            return None
        return row

    def member(self, name: str) -> bytes:
        """Return a whole member, refusing anything above MAX_MEMBER."""
        info = self.infos.get(name)
        if info is None:
            row = self.alias(name)
            require(row is not None, f"{self.label}: missing member {name}")
            assert row is not None
            data = self.member(f"{EVIDENCE}/{row['source']}")
            require(
                hashlib.sha256(data).hexdigest() == row.get("sha256"),
                f"{self.label}: equality source hash differs for {name}",
            )
            return data
        require(
            info.file_size <= MAX_MEMBER,
            f"{self.label}: refusing to read {name}: {info.file_size} bytes exceeds "
            f"the {MAX_MEMBER}-byte member limit",
        )
        with self.archive.open(info) as stream:
            data = stream.read(MAX_MEMBER + 1)  # guards a header that understates size
        require(len(data) <= MAX_MEMBER, f"{self.label}: member {name} exceeds the member limit")
        return data

    def json(self, name: str) -> Any:
        try:
            return json.loads(self.member(name))
        except json.JSONDecodeError as error:
            raise ReportError(f"{self.label}: {name} is not valid JSON: {error}") from error


def recompute_arm(packet: Packet, index: int, mode: str) -> dict[str, Any]:
    """Recompute one seeded arm from seeded-N.json (protocol step 3)."""
    label = f"{packet.label} arm {index} ({mode})"
    seeded = packet.json(f"{EVIDENCE}/seeded-{index}.json")
    evidence = seeded["evidence"]
    require(evidence["mode"] == mode, f"{label}: seeded evidence mode {evidence['mode']!r}")
    registered = packet.json(f"{EVIDENCE}/manifest.json")
    ids = [row["event_id"] for row in registered]
    require(
        len(ids) == FIXTURE_ROWS and len(set(ids)) == FIXTURE_ROWS,
        f"{label}: registered manifest is not {FIXTURE_ROWS} distinct rows",
    )
    require(
        [row["event_id"] for row in evidence["initial_claimable"]] == ids,
        f"{label}: initial claimable rows differ from the registered manifest",
    )
    known = {row["event_id"]: row for row in registered}
    activation = parse_ns(evidence["clock"]["activation"])
    marker_name = f"{EVIDENCE}/activation-{index}.json"
    marker_checked = packet.has(marker_name)
    if marker_checked:
        marker = parse_ns(packet.json(marker_name)["activation"])
        require(marker == activation, f"{label}: activation marker differs from seeded clock")
    cutoff = activation + CUTOFF_NS

    brokered: dict[str, int] = {}
    for record in evidence["broker"]:
        row = known.get(record["event_id"])
        require(
            row is not None
            and record["event_type"] == row["event_type"]
            and record["topic"] == row["topic"]
            and record["payload_sha256"] == row["payload_sha256"],
            f"{label}: broker witness for unexpected or altered row {record['event_id']!r}",
        )
        brokered[record["event_id"]] = brokered.get(record["event_id"], 0) + 1
    seen: set[str] = set()
    counted: list[int] = []
    faults = {"published_before_activation": 0, "published_without_broker": 0}
    diagnostics = {"published_after_cutoff": 0, "pending_residual": 0}
    for row in evidence["final_outbox"]:
        require(
            row["event_id"] in known and row["event_id"] not in seen,
            f"{label}: unexpected or repeated final outbox row {row['event_id']!r}",
        )
        seen.add(row["event_id"])
        if row["state"] != "PUBLISHED":
            diagnostics["pending_residual"] += 1
            continue
        stamp = parse_ns(row["published_at"])
        if stamp < activation:
            faults["published_before_activation"] += 1
        elif stamp > cutoff:
            diagnostics["published_after_cutoff"] += 1
        elif row["event_id"] not in brokered:
            faults["published_without_broker"] += 1
        else:
            counted.append(stamp)
    require(len(seen) == FIXTURE_ROWS, f"{label}: final outbox is missing seeded rows")
    published = len(counted)
    completed = published == FIXTURE_ROWS
    active_ns = (max(counted) - activation) if completed else CUTOFF_NS
    require(active_ns > 0, f"{label}: no positive active drain duration")
    first_to_last = (max(counted) - min(counted)) if counted else 0
    samples = seeded.get("resource_samples") or []
    final_claims = samples[-1].get("active_claims") if samples else None
    arm: dict[str, Any] = {
        "index": index,
        "mode": mode,
        "completed": completed,
        "distinct_published": published,
        "residual": FIXTURE_ROWS - published,
        "active_duration_ns": active_ns,
        "rows_per_active_second": published / (active_ns / SECOND),
        "first_to_last_ns": first_to_last,
        "broker_copies": len(evidence["broker"]),
        "duplicate_broker_copies": len(evidence["broker"]) - len(brokered),
        "poll_wakeups": evidence["wakeups"]["poll"],
        "final_active_claims": final_claims,
        "activation_marker_cross_checked": marker_checked,
        "diagnostics": diagnostics,
    }
    if first_to_last > 0:
        arm["rows_per_first_to_last_second"] = published / (first_to_last / SECOND)
    require(
        final_claims == 0 and not any(faults.values()),
        f"{label}: seeded evidence is not clean (active claims {final_claims!r}, faults {faults})",
    )
    return arm


def compare_arm(label: str, arm: dict[str, Any], recorded: dict[str, Any]) -> None:
    """Hard-fail when the recomputation differs from the harness verdict."""
    for key in (
        "completed",
        "distinct_published",
        "residual",
        "active_duration_ns",
        "first_to_last_ns",
        "broker_copies",
        "duplicate_broker_copies",
    ):
        require(
            arm[key] == recorded[key],
            f"{label}: recomputed {key} {arm[key]!r} differs from verdict {recorded[key]!r}",
        )
    for key in ("rows_per_active_second", "rows_per_first_to_last_second"):
        if key in arm or key in recorded:
            require(
                key in arm and key in recorded and close(arm[key], recorded[key]),
                f"{label}: recomputed {key} {arm.get(key)!r} differs from verdict "
                f"{recorded.get(key)!r}",
            )


def workflow_findings(row: dict[str, Any]) -> list[str]:
    """Structural checks of a verdict workflow-drain row (not a J2 recomputation)."""
    bad = [
        key
        for key in ("sender_valid", "checked", "coverage_ok", "replay_verified")
        if row.get(key) is not True
    ]
    if row.get("admitted") != ABOUND or row.get("checked_population") != ABOUND:
        bad.append("population")
    if row.get("step_verdict") not in STEP_VERDICTS:
        bad.append("step_verdict")
    if row.get("drain") == "pass":
        if not (
            0 < row["drain_ns"] <= CUTOFF_NS
            and QUIET_NS <= row["quiet_ns"] <= row["drain_ns"]
            and row["succeeded"] == row["admitted"]
            and row["unpublished"] == 0
            and row["active_claims"] == 0
        ):
            bad.append("passing drain")
    elif row.get("drain") == "drain_failure":
        if row["drain_ns"] != CUTOFF_NS or row["quiet_ns"] != 0:
            bad.append("expiry bounds")
    else:
        bad.append("drain")
    return bad


def workflow_summary(row: dict[str, Any]) -> dict[str, Any]:
    keys = (
        "mode",
        "drain",
        "drain_ns",
        "quiet_ns",
        "step_verdict",
        "admitted",
        "succeeded",
        "unpublished",
        "active_claims",
        "run_id",
        "seed",
        "normalized_slots_sha256",
    )
    return {key: row[key] for key in keys if key in row}


def invalid_reason(packet: Packet) -> dict[str, Any]:
    reason: dict[str, Any] = {}
    for name in ("status", "stop"):
        member = f"{EVIDENCE}/{name}.json"
        if packet.has(member):
            reason[name] = packet.json(member)
    return reason


def stopped_identity(packet: Packet) -> tuple[str, int]:
    """Identify an unsealed packet from evidence or its retained artifact name."""
    names = {
        match.groups()
        for name in (packet.path.stem, packet.path.parent.name)
        if (match := ARTIFACT.fullmatch(name))
    }
    require(len(names) <= 1, f"{packet.label}: conflicting artifact names")
    named_kind, _, named_number = next(iter(names), (None, None, None))
    job = None
    kind = None
    if packet.has(f"{EVIDENCE}/job.json"):
        meta = packet.json(f"{EVIDENCE}/job.json")
        job, kind = meta.get("job"), meta.get("kind")
    if packet.has(f"{EVIDENCE}/status.json"):
        status = packet.json(f"{EVIDENCE}/status.json")
        status_job, status_kind = status.get("job", job), status.get("kind", kind)
        require(
            job in (None, status_job) and kind in (None, status_kind),
            f"{packet.label}: conflicting stopped job identity",
        )
        job, kind = status_job, status_kind
    if job is None:
        for name in sorted(packet.infos):
            if re.fullmatch(rf"{EVIDENCE}/seed-identity-\d+\.json", name):
                runner = re.search(r"/hosted/(\d+)$", str(packet.json(name).get("runner", "")))
                if runner:
                    job, kind = int(runner[1]), "pair"
                    break
    if named_number is not None:
        number = int(named_number)
        require(
            job in (None, number) and kind in (None, named_kind),
            f"{packet.label}: packet identity differs from its artifact name",
        )
        job, kind = number, named_kind
    if kind is None:
        kind = "bridge" if job == 0 else "pair"
    if type(job) is not int or not (  # bool is not a job number
        (kind == "pair" and job in PLANNED_PAIRS)
        or ((kind == "bridge" or kind in QUALIFICATIONS) and job == 0)
    ):
        raise ReportError(f"{packet.label}: no registered job identity")
    return str(kind), job


def report_packet(path: Path, campaign: str) -> dict[str, Any]:
    packet = Packet(path)
    try:
        return build_packet(packet, campaign)
    except (KeyError, TypeError, IndexError, AttributeError) as error:
        raise ReportError(f"{packet.label}: malformed packet evidence: {error!r}") from error
    finally:
        packet.close()


def build_packet(packet: Packet, campaign: str) -> dict[str, Any]:
    report: dict[str, Any] = {
        "packet": packet.label,
        "sha256": stream_sha256(packet.path),
        "bytes": packet.path.stat().st_size,
    }
    if not packet.has("verdict.json"):
        kind, job = stopped_identity(packet)
        detail = invalid_reason(packet)
        stop = detail.get("stop", {})
        status = detail.get("status", {})
        require(
            status.get("campaign", campaign) == campaign,
            f"{packet.label}: stopped campaign differs",
        )
        step = stop.get("step_stop")
        if step is not None:
            require(
                step["schema"] == "j9a.step-stop.v1"
                and step["campaign"] == campaign
                and (step["kind"], step["job"]) == (kind, job)
                and status["status"] == "INVALID"
                and status["reason"] == step["reason"]
                and status["head"] == step["head"]
                and status["arm_verdict"] == "incomplete"
                and (status["arm_index"], status["mode"], status["run_id"])
                == (step["arm_index"], step["mode"], step["run_id"]),
                f"{packet.label}: inconsistent structured step stop",
            )
            require(
                step["episode_path"] == f"profile/workflow-arm-{step['arm_index']}",
                f"{packet.label}: unexpected raw episode path",
            )
            report.update(
                step_stop=step,
                head=step["head"],
                arm_verdict="incomplete",
                unstarted_cells=status["unstarted_cells"],
                cleanup_verified=status["cleanup_verified"],
            )
            residual = f"{EVIDENCE}/{step['episode_path']}/drain-result.json"
            if packet.has(residual):
                drain = packet.json(residual)
                report["checked_residual"] = {
                    name: drain[name]
                    for name in (
                        "classification",
                        "drain_seconds",
                        "check_status",
                        "admitted",
                        "succeeded",
                        "unpublished",
                        "claimed",
                    )
                    if name in drain
                }
            report["completed_workflow_arms"] = [
                workflow_summary(packet.json(member))
                for index in range(1, step["arm_index"])
                if packet.has(member := f"{EVIDENCE}/workflow-{index}.json")
            ]
        early = (
            stop.get("stage") in {"preflight", "bootstrap"}
            and not stop.get("classification")
            and status.get("status") != "INVALID"
        )
        report.update(
            classification="unperformed" if early else "invalid",
            kind=kind,
            job=job,
            valid=False,
            passing=False,
            detail=detail,
            campaign_verified=step is not None or "campaign" in status,
            note="No verdict.json: the harness did not seal a verdict for this packet.",
        )
        for key in ("actions_run_id", "harness_elapsed_seconds"):
            if key in status:
                report[key] = status[key]
        return report
    verdict = packet.json("verdict.json")
    meta = verdict["meta"]
    require(
        meta.get("campaign") == campaign,
        f"{packet.label}: verdict campaign {meta.get('campaign')!r} is not {campaign!r}",
    )
    status = packet.json(f"{EVIDENCE}/status.json") if packet.has(f"{EVIDENCE}/status.json") else {}
    kind = meta.get("kind")
    require(kind in {"pair", "bridge"}, f"{packet.label}: unsupported packet kind {kind!r}")
    report.update(
        classification=kind,
        job=meta["job"],
        head=meta["head"],
        campaign_verified=True,
        cleanup_verified=meta.get("cleanup_verified"),
        status=status.get("status"),
    )
    problems: list[str] = []
    if status.get("status") != "PASS":
        problems.append(f"status.json status is {status.get('status')!r}, not PASS")
    if meta.get("cleanup_verified") is not True:
        problems.append("cleanup was not verified")
    rows = verdict["workflow_drain"]
    for number, row in enumerate(rows, start=1):
        member = f"{EVIDENCE}/workflow-{number}.json"
        require(
            not packet.has(member) or packet.json(member) == row,
            f"{packet.label}: {member} differs from the verdict workflow row {number}",
        )
    for row in rows:
        problems.extend(f"workflow {row.get('mode')}: {item}" for item in workflow_findings(row))
    report["workflow_drain"] = [workflow_summary(row) for row in rows]
    if kind == "bridge":
        if [arm["mode"] for arm in meta["arms"]] != ["off"] or len(rows) != 1:
            problems.append("bridge is not a single legacy off arm")
        report.update(
            valid=not problems,
            passing=False,
            problems=problems,
            note="The bridge is context for legacy drain, outside the same-runner gain criterion.",
        )
        return report
    job = meta["job"]
    modes = tuple(arm["mode"] for arm in meta["arms"])
    require(ORDERS.get(job) == modes, f"{packet.label}: arm order {modes} differs for job {job}")
    require(len(rows) == 2, f"{packet.label}: expected two workflow arms")
    require(
        [row["mode"] for row in rows] == list(modes) and len(verdict["rates"]) == 2,
        f"{packet.label}: verdict arm order is inconsistent",
    )
    if (
        len({row["normalized_slots_sha256"] for row in rows}) != 1
        or len({row["seed"] for row in rows}) != 1
    ):
        problems.append("workflow cohorts differ within the pair")
    arms = []
    for i, (mode, recorded) in enumerate(zip(modes, verdict["rates"], strict=True), start=1):
        arm = recompute_arm(packet, i, mode)
        compare_arm(f"{packet.label} arm {i} ({mode})", arm, recorded)
        arms.append(arm)
    on = next(arm for arm in arms if arm["mode"] == "on")
    off = next(arm for arm in arms if arm["mode"] == "off")
    both = on["completed"] and off["completed"]
    ratio = on["rows_per_active_second"] / off["rows_per_active_second"]
    # Exact integer form of rate_on >= 3 * rate_off, immune to display rounding.
    passes = both and (
        on["distinct_published"] * off["active_duration_ns"]
        >= GAIN_FLOOR * off["distinct_published"] * on["active_duration_ns"]
    )
    if both:
        require(
            close(ratio, verdict["on_to_off_rate_ratio"]),
            f"{packet.label}: recomputed ratio {ratio!r} differs from verdict "
            f"{verdict['on_to_off_rate_ratio']!r}",
        )
    require(
        passes == verdict["registered_pair_gain"],
        f"{packet.label}: recomputed gain {passes} differs from verdict "
        f"{verdict['registered_pair_gain']!r}",
    )
    valid = not problems
    report.update(
        valid=valid,
        passing=valid and passes,
        problems=problems,
        order=list(modes),
        arms=arms,
        on_to_off_rate_ratio=ratio if both else None,
        ratio_floor=GAIN_FLOOR,
        ratio_meets_floor=passes,
        verdict_ratio=verdict.get("on_to_off_rate_ratio"),
        recomputed_matches_verdict=True,
    )
    return report


def disposition(packets: list[dict[str, Any]]) -> dict[str, Any]:
    reasons: list[str] = []
    by_job: dict[tuple[str, int], dict[str, Any]] = {}
    for item in packets:
        kind = item.get("kind", "bridge" if item["classification"] == "bridge" else "pair")
        key = (kind, item["job"])
        require(key not in by_job, f"two packets for {kind} job {item['job']}")
        by_job[key] = item
        if kind in QUALIFICATIONS:
            reasons.append(f"{kind} job 0 stopped: {stop_reason(item)}")
    pairs = []
    for job in PLANNED_PAIRS:
        found = by_job.get(("pair", job))
        if found is None:
            state, why = "unperformed", "no packet supplied"
        elif found["classification"] in {"invalid", "unperformed"}:
            state, why = found["classification"], stop_reason(found)
        elif not found["valid"]:
            state, why = "invalid", "; ".join(found["problems"])
        elif found["passing"]:
            state, why = "valid_passing", "per-pair ratio meets the floor"
        else:
            state, why = "valid_failing", "per-pair ratio is below the floor"
        pairs.append({"job": job, "state": state, "detail": why})
        if state != "valid_passing":
            reasons.append(f"pair {job} is {state}: {why}")
    bridge = by_job.get(("bridge", 0))
    if bridge is None:
        bridge_state = "unperformed"
    elif bridge["valid"]:
        bridge_state = "valid"
    else:
        bridge_state = "unperformed" if bridge["classification"] == "unperformed" else "invalid"
    if bridge_state != "valid":
        stop_detail = stop_reason(bridge) if bridge else None
        suffix = f": {stop_detail}" if stop_detail else ""
        reasons.append(f"bridge is {bridge_state}{suffix}")
    return {
        "gain_claim": "WITHHELD" if reasons else "ELIGIBLE",
        "withheld_reasons": reasons,
        "pairs": pairs,
        "bridge": bridge_state,
        "not_checked_by_this_tool": [
            "qualification controls and independent checker replay",
            "J2 sender, checker and drain recomputation (verdict.json values are used)",
            "seeded release bracket, batch order and wakeup-count replay",
        ],
    }


def stop_reason(item: dict[str, Any]) -> str:
    stop = item.get("detail", {}).get("stop", {})
    step = item.get("step_stop", {})
    reason: str = step.get("reason") or stop.get("detail") or "no verdict.json"
    return reason


def render(report: dict[str, Any]) -> str:
    lines = [
        f"J9a report for {report['campaign']}",
        "",
        "| Packet | Class | Job | Valid | on rows/s | off rows/s | on/off ratio | Floor 3.00 |",
        "| --- | --- | ---: | --- | ---: | ---: | ---: | --- |",
    ]
    for item in report["packets"]:
        rates = {arm["mode"]: arm["rows_per_active_second"] for arm in item.get("arms", [])}
        ratio = item.get("on_to_off_rate_ratio")
        lines.append(
            f"| {item['packet']} | {item['classification']} | {item['job']} | {item['valid']} "
            f"| {rates['on']:.3f} | {rates['off']:.3f} | {ratio:.6f} | "
            f"{'met' if item['ratio_meets_floor'] else 'not met'} |"
            if rates and ratio is not None
            else f"| {item['packet']} | {item['classification']} | {item['job']} "
            f"| {item['valid']} | - | - | - | - |"
        )
    decision = report["campaign_disposition"]
    lines += ["", f"Registered gain: {decision['gain_claim']}"]
    lines += [f"- {reason}" for reason in decision["withheld_reasons"]]
    for item in [*report["packets"], *report.get("qualification_stops", [])]:
        if (step := item.get("step_stop")) is None:
            continue
        affected = (
            ", ".join(
                f"{name} (gap {step['series'][name]['maximum_gap_ns']} ns, "
                f"empty bins {step['series'][name]['empty_bins']})"
                for name in step["affected_series"]
            )
            or "none"
        )
        lines.append(
            f"- {step['kind']} job {step['job']} {step['mode']} arm {step['arm_index']} "
            f"{step['cohort']} status {step['j2_status']}, gap {step['gate_maximum_gap_ns']} ns "
            f"(allowed {step['allowed_maximum_gap_ns']} ns), affected metrics {affected}, "
            f"failed queries {step['failed_queries']}, failed scrapes {step['failed_scrapes']}. "
            f"Raw episode {item['packet']}!/{EVIDENCE}/{step['episode_path']}/"
        )
    return "\n".join(lines)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--campaign", required=True)
    parser.add_argument("--packet", action="append", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    try:
        packets = [report_packet(path, args.campaign) for path in args.packet]
        report = {
            "schema": SCHEMA,
            "campaign": args.campaign,
            "tolerance": TOLERANCE,
            "max_member_bytes": MAX_MEMBER,
            "packets": [item for item in packets if item.get("kind") not in QUALIFICATIONS],
            "qualification_stops": [item for item in packets if item.get("kind") in QUALIFICATIONS],
            "campaign_disposition": disposition(packets),
        }
    except (ReportError, OSError, zipfile.BadZipFile) as error:
        print(f"j9a_report: error: {error}", file=sys.stderr)
        return 1
    text = json.dumps(report, indent=2, sort_keys=True) + "\n"
    args.out.write_bytes(text.encode("utf-8"))  # LF on every platform
    print(render(report))
    return 0


if __name__ == "__main__":
    sys.exit(main())
