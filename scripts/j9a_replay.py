"""Replay the complete J9a comparison after independently opening four packets."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from j9a_hosted import run, verify
from j9a_workflow import J2_HEAD, require


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--j2-source", type=Path, required=True)
    parser.add_argument(
        "--pair", nargs=2, metavar=("DIR", "INDEX_SHA"), action="append", required=True
    )
    parser.add_argument("--bridge", nargs=2, metavar=("DIR", "INDEX_SHA"), required=True)
    args = parser.parse_args()
    require(
        run(["git", "rev-parse", "HEAD"], cwd=args.j2_source) == J2_HEAD,
        "unreviewed J2 replay tools",
    )
    require(len(args.pair) == 3, "three unique measured pairs required")
    sys.path.insert(0, str(args.j2_source / "scripts"))
    binary = args.binary.resolve()
    pairs = [verify(binary, Path(folder), digest, retained=True) for folder, digest in args.pair]
    bridge = verify(binary, Path(args.bridge[0]), args.bridge[1], retained=True)
    result = run(
        [str(binary), "campaign"], data=json.dumps({"pairs": pairs, "bridge": bridge}).encode()
    )
    print(result)


if __name__ == "__main__":
    main()
