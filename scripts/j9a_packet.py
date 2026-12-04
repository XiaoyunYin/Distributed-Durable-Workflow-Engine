"""Package J9a evidence under its registered compressed byte cap."""

from __future__ import annotations

import argparse
import re
import shutil
import stat
import time
import zipfile
from collections import defaultdict
from pathlib import Path, PurePosixPath, PureWindowsPath
from typing import Any, TypedDict

from j9a_workflow import json_bytes, read, require, sha, write

CAP = 500 << 20
TOTAL_CAP = 4000 << 20
MEASUREMENT_LIMIT = CAP * 4 // 5
LARGE_JSON = 64 << 20
EVIDENCE = "evidence"
EQUALITIES = "equalities.json"
INDEX = "index.json"
STATUS = "evidence/status.json"
RECEIPT = "qualification.json"
OBSERVER_RECEIPT = "observer-qualification.json"
WORKFLOW_ARM = "evidence/profile/workflow-arm-1/"


class Equality(TypedDict):
    source: str
    sha256: str


def checked_name(name: str) -> PurePosixPath:
    target = PurePosixPath(name)
    if (
        not target.parts
        or target.is_absolute()
        or PureWindowsPath(name).drive
        or target.as_posix() != name
        or "\\" in name
        or ".." in target.parts
    ):
        raise ValueError("unsafe J9a packet member")
    return target


def files_under(root: Path) -> dict[str, Path]:
    files = {}
    for member in sorted(root.rglob("*")):
        if member.is_symlink():
            raise ValueError("J9a packet contains a symbolic link")
        if member.is_dir():
            continue
        require(member.is_file(), "J9a packet contains a non-regular file")
        name = checked_name(member.relative_to(root).as_posix()).as_posix()
        files[name] = member
    return files


def record_equalities(evidence: Path) -> None:
    """Bind aliases before sealing the full logical inventory."""
    by_size: dict[int, list[str]] = defaultdict(list)
    files = files_under(evidence)
    for name, path in files.items():
        if name not in {INDEX, EQUALITIES, "status.json"}:
            by_size[path.stat().st_size].append(name)
    aliases: dict[str, Equality] = {}
    for names in by_size.values():
        if len(names) < 2:
            continue
        sources: dict[str, str] = {}
        for name in sorted(names, key=lambda name: Path(name).name.startswith("recomputed-")):
            digest = sha(files[name])
            source = sources.setdefault(digest, name)
            if source != name:
                aliases[name] = {"source": source, "sha256": digest}
    write(evidence / EQUALITIES, aliases)


def indexed_equalities(evidence: Path, inventory: set[str], *, packed: bool) -> dict[str, Equality]:
    if INDEX not in inventory and EQUALITIES not in inventory:
        return {}  # Stopped and bounded packets do not carry a seal.
    require(INDEX in inventory, "J9a packet is missing its evidence index")
    index = read(evidence / INDEX)
    inputs = index["inputs"]
    require(
        index["schema"] == "j9a.bundle.v1" and isinstance(inputs, dict),
        "invalid J9a packet index",
    )
    aliases: dict[str, Equality] = {}
    if EQUALITIES in inputs:
        require(
            EQUALITIES in inventory and sha(evidence / EQUALITIES) == inputs[EQUALITIES],
            "unbound J9a equality record",
        )
        values = read(evidence / EQUALITIES)
        require(isinstance(values, dict), "invalid J9a equality record")
        for alias, row in values.items():
            checked_name(alias)
            require(isinstance(row, dict), "invalid J9a equality record")
            source, digest = row.get("source"), row.get("sha256")
            if not isinstance(source, str) or not isinstance(digest, str):
                raise ValueError("invalid J9a equality record")
            checked_name(source)
            require(
                alias not in {EQUALITIES, INDEX, "status.json"}
                and source not in {EQUALITIES, INDEX, "status.json"}
                and source not in values
                and re.fullmatch(r"[a-f0-9]{64}", digest) is not None
                and inputs.get(alias) == inputs.get(source) == digest,
                "invalid J9a equality record",
            )
            aliases[alias] = {"source": source, "sha256": digest}
    expected = {*inputs, INDEX}
    if packed:
        expected.difference_update(aliases)
    require(inventory == expected, "J9a packet is missing or has extra indexed evidence")
    return aliases


def equal_source(evidence: Path, row: Equality, verified: set[str]) -> Path:
    source = evidence / row["source"]
    if row["source"] not in verified:
        require(sha(source) == row["sha256"], "J9a equality source hash differs")
        verified.add(row["source"])
    return source


def report_sizes(packet: zipfile.ZipFile, aliases: dict[str, Equality]) -> None:
    sizes: dict[str, list[int]] = defaultdict(lambda: [0, 0, 0])
    members = {member.filename: member for member in packet.infolist()}
    for name, member in members.items():
        row = sizes[PurePosixPath(name).parent.as_posix()]
        row[0] += member.file_size
        row[1] += member.file_size
        row[2] += member.compress_size
    for name, equality in aliases.items():
        source = f"{EVIDENCE}/{equality['source']}"
        if source in members:
            directory = PurePosixPath(EVIDENCE, name).parent.as_posix()
            sizes[directory][0] += members[source].file_size
    for directory, (raw, stored, compressed) in sorted(sizes.items()):
        print(f"J9a {directory}: raw={raw} stored_raw={stored} compressed={compressed} bytes")


def qualification_sizes(
    output: Path,
    members: list[zipfile.ZipInfo],
    aliases: dict[str, Equality],
    *,
    observer: bool = False,
) -> dict[str, int | str]:
    by_name = {member.filename: member for member in members}
    arm_sizes = []
    for prefix in (WORKFLOW_ARM, WORKFLOW_ARM.replace("arm-1", "arm-2"))[: 2 if observer else 1]:
        workflow_names = {name for name in by_name if name.startswith(prefix)}
        workflow_names.update(
            f"{EVIDENCE}/{row['source']}"
            for name, row in aliases.items()
            if f"{EVIDENCE}/{name}".startswith(prefix)
        )
        size = sum(by_name[name].compress_size for name in workflow_names)
        require(size > 0, "qualification packet is missing a workflow arm")
        arm_sizes.append(size)
    compressed = output.stat().st_size
    raw = sum(member.file_size for member in members)
    saved = sum(by_name[f"{EVIDENCE}/{row['source']}"].file_size for row in aliases.values())
    overhead = compressed - sum(member.compress_size for member in members)
    return {
        "raw_bytes": raw,
        "logical_raw_bytes": raw + saved,
        "compressed_bytes": compressed,
        "workflow_1_compressed_bytes": arm_sizes[0],
        # Keep the entire qualification, including diagnostics and candidate
        # pins, and budget one more full-volume workflow arm and its ZIP headers.
        "projected_pair_compressed_bytes": compressed
        + (0 if observer else arm_sizes[0])
        + overhead,
        **({"workflow_2_compressed_bytes": arm_sizes[1]} if observer else {}),
        "sha256": sha(output),
    }


def require_measurement_margin(receipt: object) -> None:
    packet = receipt.get("packet") if isinstance(receipt, dict) else None
    if not isinstance(packet, dict):
        raise ValueError("missing J9a qualification size forecast")
    compressed = packet.get("compressed_bytes")
    projected = packet.get("projected_pair_compressed_bytes")
    require(
        type(compressed) is int
        and type(projected) is int
        and 0 < compressed < projected <= MEASUREMENT_LIMIT,
        f"J9a measurement evidence projection {projected!r} exceeds the "
        f"{MEASUREMENT_LIMIT}-byte (80%) limit or is invalid",
    )


def require_campaign_storage(regular: dict[str, Any], observer: dict[str, Any]) -> None:
    require_measurement_margin(regular)
    require_measurement_margin(observer)
    base, full = regular["packet"], observer["packet"]
    measured_arm = max(full[f"workflow_{i}_compressed_bytes"] for i in (1, 2))
    increase = max(0, measured_arm - base["workflow_1_compressed_bytes"])
    require(
        base["projected_pair_compressed_bytes"] + increase <= MEASUREMENT_LIMIT,
        "candidate campaign projected pair with the larger observer arm exceeds the 80% limit",
    )
    require(
        base["compressed_bytes"] + full["compressed_bytes"] + 4 * CAP <= TOTAL_CAP,
        "candidate campaign total storage reservation exceeds its cap",
    )


def pack(source: Path, output: Path) -> None:
    started = time.monotonic()
    files = files_under(source)
    retained: list[tuple[Path, zipfile.ZipInfo]] = []
    limited = False
    evidence_names = {
        name.removeprefix(f"{EVIDENCE}/") for name in files if name.startswith(f"{EVIDENCE}/")
    }
    receipt_names = {RECEIPT, OBSERVER_RECEIPT} & files.keys()
    require(len(receipt_names) <= 1, "J9a packet has competing qualification receipts")
    if "verdict.json" in files or receipt_names:
        require(INDEX in evidence_names, "J9a packet is missing its evidence index")
    aliases = indexed_equalities(source / EVIDENCE, evidence_names, packed=False)
    verified: set[str] = set()
    for alias, row in aliases.items():
        equal_source(source / EVIDENCE, row, verified)
        require(sha(source / EVIDENCE / alias) == row["sha256"], "J9a alias hash differs")
    receipt_name = next(iter(receipt_names), RECEIPT)
    draft = files.pop(receipt_name, None)
    if draft is not None:
        require(
            read(files[STATUS])["status"] == "PASS" and "verdict.json" in files,
            "attempt without a passing verdict cannot issue a receipt",
        )
    stop = read(files["evidence/stop.json"]) if "evidence/stop.json" in files else {}
    step = stop.get("step_stop")
    stop_members = {STATUS, "evidence/stop.json"}
    priority: set[str] = set()
    raw_priority: set[str] = set()
    if step is not None:
        episode = f"evidence/{checked_name(step['episode_path'])}"
        priority.update(
            f"{episode}/{name}"
            for name in (
                "schedule.json",
                "cell-scrape-evidence.json",
                "drain-result.json",
                "exporter-attempt-capture.json",
            )
        )
        raw_priority.update(
            f"{episode}/{name}"
            for name in (
                "prometheus-samples.json",
                "exporter-attempts.jsonl",
                "independent-checker.json",
            )
        )
        priority.update(
            name for name in files if re.fullmatch(r"evidence/workflow-[1-2]\.json", name)
        )
    with zipfile.ZipFile(output, "x", compression=zipfile.ZIP_DEFLATED, compresslevel=1) as packet:
        if STATUS not in files:
            packet.writestr(
                STATUS, '{"status":"UNPERFORMED","stop":"preflight","cleanup_verified":false}'
            )
            report_sizes(packet, {})
            return
        central_bytes = 4096
        for name, member in sorted(
            files.items(),
            key=lambda item: (
                item[0] not in stop_members,
                item[0] not in priority,
                item[0] not in raw_priority,
            ),
        ):
            if name.startswith(f"{EVIDENCE}/") and name.removeprefix(f"{EVIDENCE}/") in aliases:
                continue
            method = (
                zipfile.ZIP_LZMA
                if member.suffix == ".json" and member.stat().st_size >= LARGE_JSON
                else zipfile.ZIP_DEFLATED
            )
            packet.write(member, name, compress_type=method)
            central_bytes += len(name.encode()) + 80
            assert packet.fp is not None
            if packet.fp.tell() + central_bytes > CAP:
                limited = True
                break
            retained.append((member, packet.getinfo(name)))
        report_sizes(packet, aliases)
    receipt_bytes = b""
    if draft is not None and not limited and output.stat().st_size <= CAP:
        with zipfile.ZipFile(output) as packet:
            sizes = qualification_sizes(
                output, packet.infolist(), aliases, observer=receipt_name == OBSERVER_RECEIPT
            )
        receipt_bytes = json_bytes(
            {
                **read(draft),
                "packet": sizes,
                "packaging_seconds": int(time.monotonic() - started) + 1,
            }
        )
        limited = output.stat().st_size + len(receipt_bytes) > CAP
    if limited or output.stat().st_size > CAP:
        output.unlink()
        with zipfile.ZipFile(
            output, "x", compression=zipfile.ZIP_DEFLATED, compresslevel=1
        ) as packet:
            for member, info in retained:
                if info.filename not in {
                    STATUS,
                    "verdict.json",
                    f"{EVIDENCE}/{INDEX}",
                    f"{EVIDENCE}/{EQUALITIES}",
                }:
                    packet.write(member, info.filename, compress_type=info.compress_type)
            status = read(files[STATUS]) if step is not None else {}
            packet.writestr(
                STATUS,
                json_bytes(
                    {
                        **status,
                        "status": "INVALID",
                        "stop": "compressed evidence byte cap",
                        "bounded": True,
                    }
                ),
            )
        if output.stat().st_size > CAP:
            output.unlink()
            raise ValueError("J9a partial packet could not fit the registered byte cap")
        print(f"J9a bounded diagnostic packet: compressed={output.stat().st_size} bytes")
        raise ValueError("J9a packet exceeds its compressed evidence cap")
    if receipt_bytes:
        output.with_suffix(f".{receipt_name}").write_bytes(receipt_bytes)
    print(f"J9a packet: compressed={output.stat().st_size} bytes including ZIP headers")


def unpack(
    source: Path, directory: Path, receipt: Path | None = None, *, observer: bool = False
) -> None:
    size = source.stat().st_size
    if receipt is not None:
        size += receipt.stat().st_size
    require(size <= CAP, "J9a input packet exceeds its registered compressed cap")
    if receipt is not None:
        document = read(receipt)
        report = document["packet"]
        require(
            not observer or document.get("kind") == "observer-qualification",
            "expected an observer qualification receipt",
        )
        require(
            report["compressed_bytes"] == source.stat().st_size and report["sha256"] == sha(source),
            "qualification receipt does not bind this J9a packet",
        )
    directory.mkdir()
    try:
        with zipfile.ZipFile(source) as packet:
            members = packet.infolist()
            available = shutil.disk_usage(directory).free
            names: set[str] = set()
            for member in members:
                name = checked_name(member.filename)
                available -= member.file_size
                require(
                    available >= 0
                    and not stat.S_ISLNK(member.external_attr >> 16)
                    and member.filename not in names,
                    "invalid J9a packet size or member",
                )
                names.add(member.filename)
                target = directory.joinpath(*name.parts)
                target.parent.mkdir(parents=True, exist_ok=True)
                with packet.open(member) as stream, target.open("xb") as out:
                    shutil.copyfileobj(stream, out, length=64 << 10)
        evidence = directory / EVIDENCE
        inventory = {
            name.removeprefix(f"{EVIDENCE}/") for name in names if name.startswith(f"{EVIDENCE}/")
        }
        require(
            not names.intersection({RECEIPT, OBSERVER_RECEIPT}),
            "receipt must be separate from packet",
        )
        if receipt is not None or "verdict.json" in names:
            require(INDEX in inventory, "J9a packet is missing its evidence index")
        verified: set[str] = set()
        aliases = indexed_equalities(evidence, inventory, packed=True)
        for alias, row in aliases.items():
            original = equal_source(evidence, row, verified)
            available -= original.stat().st_size
            require(available >= 0, "insufficient space to restore J9a evidence aliases")
            target = evidence / alias
            target.parent.mkdir(parents=True, exist_ok=True)
            with original.open("rb") as stream, target.open("xb") as out:
                shutil.copyfileobj(stream, out)
        if receipt is not None:
            require(
                report == qualification_sizes(source, members, aliases, observer=observer),
                "qualification receipt storage forecast differs from packed evidence",
            )
            receipt_name = OBSERVER_RECEIPT if observer else RECEIPT
            with receipt.open("rb") as stream, (directory / receipt_name).open("xb") as out:
                shutil.copyfileobj(stream, out)
    except Exception:
        shutil.rmtree(directory)
        raise


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=("pack", "unpack"))
    parser.add_argument("source", type=Path)
    parser.add_argument("destination", type=Path)
    receipts = parser.add_mutually_exclusive_group()
    receipts.add_argument("--qualification-receipt", type=Path)
    receipts.add_argument("--observer-receipt", type=Path)
    args = parser.parse_args()
    if args.command == "pack":
        pack(args.source, args.destination)
    else:
        unpack(
            args.source,
            args.destination,
            args.qualification_receipt or args.observer_receipt,
            observer=args.observer_receipt is not None,
        )


if __name__ == "__main__":
    main()
