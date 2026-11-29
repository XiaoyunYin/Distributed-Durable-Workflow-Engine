"""Package J9a evidence under its registered compressed byte cap."""

from __future__ import annotations

import argparse
import json
import shutil
import stat
import zipfile
from pathlib import Path, PurePosixPath, PureWindowsPath

CAP = 500 << 20


def checked_name(name: str) -> PurePosixPath:
    target = PurePosixPath(name)
    if (
        target.is_absolute()
        or PureWindowsPath(name).drive
        or target.as_posix() != name
        or "\\" in name
        or ".." in target.parts
    ):
        raise ValueError("unsafe J9a packet member")
    return target


def pack(source: Path, output: Path) -> None:
    retained: list[tuple[Path, str]] = []
    limited = False
    status = "evidence/status.json"
    with zipfile.ZipFile(output, "x", compression=zipfile.ZIP_DEFLATED, compresslevel=1) as packet:
        if not (source / "evidence" / "status.json").is_file():
            packet.writestr(
                "evidence/status.json",
                json.dumps(
                    {"status": "UNPERFORMED", "stop": "preflight", "cleanup_verified": False}
                ),
            )
            return
        for member in sorted(source.rglob("*")):
            if member.is_symlink():
                raise ValueError("J9a packet contains a symbolic link")
            if member.is_dir():
                continue
            name = checked_name(member.relative_to(source).as_posix()).as_posix()
            packet.write(member, name)
            require_spare = 4096 + sum(len(path.encode()) + 64 for _, path in retained)
            assert packet.fp is not None
            if packet.fp.tell() + require_spare > CAP:
                limited = True
                break
            retained.append((member, name))
    if limited or output.stat().st_size > CAP:
        output.unlink()
        with zipfile.ZipFile(
            output, "x", compression=zipfile.ZIP_DEFLATED, compresslevel=1
        ) as packet:
            for member, name in retained:
                if name not in {
                    status,
                    "qualification.json",
                    "verdict.json",
                    "evidence/index.json",
                }:
                    packet.write(member, name)
            packet.writestr(
                status,
                json.dumps(
                    {"status": "INVALID", "stop": "compressed evidence byte cap", "bounded": True}
                ),
            )
        if output.stat().st_size > CAP:
            output.unlink()
            raise ValueError("J9a partial packet could not fit the registered byte cap")
        raise ValueError("J9a packet exceeds its compressed evidence cap")


def unpack(source: Path, directory: Path) -> None:
    if source.stat().st_size > CAP:
        raise ValueError("J9a input packet exceeds its registered compressed cap")
    directory.mkdir()
    with zipfile.ZipFile(source) as packet:
        available = shutil.disk_usage(directory).free
        for member in packet.infolist():
            name = checked_name(member.filename)
            available -= member.file_size
            if available < 0 or stat.S_ISLNK(member.external_attr >> 16):
                raise ValueError("invalid J9a packet size or member")
            target = directory.joinpath(*name.parts)
            target.parent.mkdir(parents=True, exist_ok=True)
            with packet.open(member) as stream, target.open("xb") as out:
                shutil.copyfileobj(stream, out)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=("pack", "unpack"))
    parser.add_argument("source", type=Path)
    parser.add_argument("destination", type=Path)
    args = parser.parse_args()
    (pack if args.command == "pack" else unpack)(args.source, args.destination)


if __name__ == "__main__":
    main()
