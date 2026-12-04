"""Check current vendor metadata for fixes to the sealed High exceptions."""

import gzip
import hashlib
import json
import lzma
import re
import subprocess
import sys
import tempfile
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from functools import cache
from pathlib import Path
from urllib.request import Request, urlopen

from packaging import tags
from packaging.requirements import Requirement
from packaging.specifiers import SpecifierSet
from packaging.utils import canonicalize_name, parse_wheel_filename
from packaging.version import Version

TRACKER = "https://security-tracker.debian.org/tracker/data/json"
OSV = "https://api.osv.dev/v1/vulns/"
PYPI = "https://pypi.org"
KEYS = "https://ftp-master.debian.org/keys/"
POCKETS = {
    "trixie": (
        "https://deb.debian.org/debian/dists/trixie",
        (
            ("archive-key-13.asc", "04B54C3CDCA79751B16BC6B5225629DF75B188BD"),
            ("release-13.asc", "41587F7DB8C774BCCF131416762F67A0B2C39DE4"),
        ),
    ),
    "trixie-security": (
        "https://deb.debian.org/debian-security/dists/trixie-security",
        (("archive-key-13-security.asc", "5E04A1E3223A19A20706E20F9904613D4CCE68C6"),),
    ),
}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def utcnow():
    return datetime.now(UTC)


def fetch(url, limit, headers=None):
    request = Request(url, headers={"Cache-Control": "no-cache", **(headers or {})})
    with urlopen(request, timeout=15) as response:
        require(response.geturl() == url, "unexpected metadata redirect")
        data = response.read(limit + 1)
        require(len(data) <= limit, "metadata response exceeds its size bound")
        return data, response.headers.get("Content-Encoding")


@cache
def get_json(url, limit=8 << 20):
    data, encoding = fetch(url, limit, {"Accept-Encoding": "gzip"})
    if encoding == "gzip":
        data = gzip.decompress(data)
    require(len(data) <= limit, "expanded metadata exceeds its size bound")
    return json.loads(data)


@cache
def debian_at_least(version, fixed):
    result = subprocess.run(
        ["dpkg", "--compare-versions", version, "ge", fixed],
        capture_output=True,
        check=False,
    )
    require(result.returncode in (0, 1) and not result.stderr, "invalid Debian version")
    return result.returncode == 0


def fields(paragraph):
    return dict(re.findall(r"^([A-Za-z0-9-]+): (.+)$", paragraph, re.MULTILINE))


@cache
def verified_release(suite):
    origin, keys = POCKETS[suite]
    url = origin + "/InRelease"
    with tempfile.TemporaryDirectory(prefix="j8-debian-") as temp:
        work = Path(temp)
        keyring = work / "trusted.gpg"
        signed = work / "InRelease"
        payload = work / "Release"
        signed.write_bytes(fetch(url, 2 << 20)[0])
        with keyring.open("wb") as output:
            for filename, fingerprint in keys:
                key = fetch(KEYS + filename, 64 << 10)[0]
                listed = (
                    subprocess.run(
                        ["gpg", "--homedir", temp, "--batch", "--with-colons", "--show-keys"],
                        input=key,
                        capture_output=True,
                        check=True,
                    )
                    .stdout.decode()
                    .splitlines()
                )
                primaries = [line for line in listed if line.startswith("pub:")]
                fingerprints = [line.split(":")[9] for line in listed if line.startswith("fpr:")]
                require(
                    len(primaries) == 1 and fingerprints and fingerprints[0] == fingerprint,
                    "archive signing key mismatch",
                )
                output.write(
                    subprocess.run(
                        ["gpg", "--homedir", temp, "--batch", "--dearmor"],
                        input=key,
                        capture_output=True,
                        check=True,
                    ).stdout
                )
        subprocess.run(
            ["gpgv", "--keyring", str(keyring), "--output", str(payload), str(signed)],
            capture_output=True,
            check=True,
        )
        release = payload.read_text(encoding="utf-8")
    headers = fields(release)
    require(
        headers.get("Codename") == suite and headers.get("Origin") == "Debian", "wrong Debian suite"
    )
    now = utcnow()
    require(parsedate_to_datetime(headers["Date"]) <= now, "Debian Release is future dated")
    if suite == "trixie-security" or "Valid-Until" in headers:
        require(now < parsedate_to_datetime(headers["Valid-Until"]), "Debian Release expired")
    _, marker, entries = release.partition("\nSHA256:\n")
    require(marker, "Debian Release has no SHA256 index")
    digests = re.findall(r"^ ([0-9a-f]{64})\s+(\d+)\s+(\S+)$", entries, re.MULTILINE)
    return url, {name: (digest, int(size)) for digest, size, name in digests}


@cache
def debian_binary_index(suite):
    url, digests = verified_release(suite)
    packages = {}
    sources = [url]
    paths = ["main/binary-amd64/Packages.xz"]
    if "main/binary-all/Packages.xz" in digests:
        paths.append("main/binary-all/Packages.xz")
    for path in paths:
        digest, size = digests[path]
        require(0 < size <= 32 << 20, "invalid Debian binary index size")
        index = f"{POCKETS[suite][0]}/{path.rsplit('/', 1)[0]}/by-hash/SHA256/{digest}"
        raw, _ = fetch(index, size)
        require(
            len(raw) == size and hashlib.sha256(raw).hexdigest() == digest,
            "Debian index hash mismatch",
        )
        sources.append(index)
        for paragraph in lzma.decompress(raw).decode("utf-8").split("\n\n"):
            package = fields(paragraph)
            if package.get("Architecture") not in {"amd64", "all"}:
                continue
            name = package["Package"]
            source = package.get("Source", name)
            match = re.fullmatch(r"([^ ]+)(?: \(([^)]+)\))?", source)
            require(match, "invalid Debian source package field")
            version = match[2] or re.sub(r"\+b\d+$", "", package["Version"])
            packages.setdefault(name, []).append((match[1], version))
    return packages, sources


def debian_fix(request):
    advisory = request["VendorAdvisory"] or request["Advisory"]
    source = request["Source"]
    entry = get_json(TRACKER, 160 << 20)[source][advisory]["releases"]["trixie"]
    status = entry["status"]
    fixed = entry.get("fixed_version")
    sources = [TRACKER, f"https://security-tracker.debian.org/tracker/{advisory}"]
    if status == "open" and not fixed:
        return (
            False,
            "Debian lists the trixie source package as open with no fixed version",
            sources,
        )
    require(
        status in {"open", "resolved"} and fixed and fixed != "0",
        "unresolved Debian fix applicability",
    )
    require(
        not debian_at_least(request["Installed"], fixed),
        "Debian says the installed source is already fixed",
    )
    for suite in POCKETS:
        packages, indices = debian_binary_index(suite)
        sources.extend(indices)
        for candidate_source, version in packages.get(request["Name"], []):
            if candidate_source == source and debian_at_least(version, fixed):
                return (
                    True,
                    f"{suite} publishes a corrected binary from {source} {version}",
                    sources,
                )
    return (
        False,
        f"Debian fixed source {fixed} has no matching binary in trixie or trixie-security",
        sources,
    )


def python_ranges(entries):
    ranges, explicit = [], set()
    for entry in entries:
        explicit.update(Version(v) for v in entry.get("versions", []))
        for interval in entry.get("ranges", []):
            require(
                interval["type"] in {"ECOSYSTEM", "SEMVER"},
                "unsupported PyPI advisory version range",
            )
            start = None
            for event in interval["events"]:
                require(len(event) == 1, "invalid OSV event")
                kind, value = next(iter(event.items()))
                if kind == "introduced":
                    require(start is None, "overlapping OSV events")
                    start = Version(value)
                    continue
                require(
                    start is not None and kind in {"fixed", "last_affected"}, "unresolved OSV event"
                )
                end = Version(value)
                require(end >= start, "reversed OSV interval")
                ranges.append((start, kind, end))
                start = None
            if start is not None:
                ranges.append((start, "open", None))
    require(ranges, "PyPI advisory has no supported affected ranges")
    return ranges, explicit


def affected(version, ranges, explicit):
    return version in explicit or any(
        start <= version
        and (end is None or version < end or (kind == "last_affected" and version == end))
        for start, kind, end in ranges
    )


@cache
def python_target():
    dockerfile = Path("deploy/local/Dockerfile.worker").read_text(encoding="utf-8")
    match = re.match(r"FROM python:(3\.12\.\d+)-slim-trixie@sha256:[0-9a-f]{64}\n", dockerfile)
    require(match, "worker Python release or Debian suite needs a reviewed fix-check configuration")
    platforms = [
        *(f"manylinux_2_{minor}_x86_64" for minor in range(41, 4, -1)),
        "manylinux2014_x86_64",
        "manylinux2010_x86_64",
        "manylinux1_x86_64",
        "linux_x86_64",
    ]
    supported = set(tags.cpython_tags((3, 12), ["cp312"], platforms))
    supported.update(tags.compatible_tags((3, 12), "cp312", platforms))
    return match[1], supported


def compatible_file(file, python, supported):
    if file["yanked"] or not SpecifierSet(file.get("requires_python") or "").contains(python):
        return False
    filename = file["filename"]
    if filename.endswith(".whl"):
        return bool(parse_wheel_filename(filename)[3] & supported)
    # The worker installation allows source distributions. An available
    # compatible sdist blocks the exception without executing build hooks.
    return filename.endswith((".tar.gz", ".zip"))


@cache
def python_pins(python):
    env = {
        "implementation_name": "cpython",
        "implementation_version": python,
        "os_name": "posix",
        "platform_machine": "x86_64",
        "platform_system": "Linux",
        "platform_python_implementation": "CPython",
        "python_full_version": python,
        "python_version": "3.12",
        "sys_platform": "linux",
        "extra": "",
    }
    lines = Path("requirements-worker.txt").read_text(encoding="utf-8").splitlines()
    pins = {}
    for line in lines:
        line = line.strip()
        if not line or line.startswith(("#", "--hash=")):
            continue
        requirement = Requirement(line.rstrip("\\").strip())
        if requirement.marker and not requirement.marker.evaluate(env):
            continue
        name = canonicalize_name(requirement.name)
        specifiers = list(requirement.specifier)
        require(
            len(specifiers) == 1
            and specifiers[0].operator == "=="
            and "*" not in specifiers[0].version
            and not requirement.url
            and name not in pins,
            "unsupported worker dependency lock",
        )
        pins[name] = (specifiers[0].version, requirement.extras)
    return pins, env


def constraints_allow(name, version, python):
    pins, env = python_pins(python)
    chosen = {pkg: pin for pkg, (pin, _) in pins.items()}
    chosen[name] = str(version)
    sources = []
    for pkg, selected in chosen.items():
        url = f"{PYPI}/pypi/{pkg}/{selected}/json"
        metadata = get_json(url)["info"]
        require(canonicalize_name(metadata["name"]) == pkg, "incorrect PyPI release metadata")
        sources.append(url)
        extras = pins.get(pkg, ("", ()))[1]
        for dep_text in metadata.get("requires_dist") or []:
            dep = Requirement(dep_text)
            if dep.marker and not any(
                dep.marker.evaluate({**env, "extra": extra}) for extra in ("", *extras)
            ):
                continue
            installed = chosen.get(canonicalize_name(dep.name))
            # Only report incompatibility when the selected worker versions
            # prove it. Unlocked dependencies could be resolved on rebuild.
            if (
                installed is not None
                and dep.specifier
                and not dep.specifier.contains(installed, prereleases=True)
            ):
                return False, sources
    return True, sources


def pypi_fix(request):
    name = canonicalize_name(request["Source"])
    require(re.fullmatch(r"[a-z0-9]+(?:-[a-z0-9]+)*", name), "invalid PyPI distribution name")
    advisory = request["VendorAdvisory"] or request["Advisory"]
    osv_url = OSV + advisory
    osv = get_json(osv_url)
    require(
        not osv.get("withdrawn")
        and osv["id"] == advisory
        and request["Advisory"] in {advisory, *osv.get("aliases", [])},
        "unbound PyPI advisory",
    )
    entries = [
        row
        for row in osv["affected"]
        if row["package"]["ecosystem"] == "PyPI"
        and canonicalize_name(row["package"]["name"]) == name
    ]
    ranges, explicit = python_ranges(entries)
    installed = Version(request["Installed"])
    require(
        affected(installed, ranges, explicit),
        "PyPI advisory does not confirm the installed version",
    )
    if not any(end is not None for _, _, end in ranges):
        return False, "PyPI advisory has no corrected version for this distribution", [osv_url]

    python, supported = python_target()
    index = f"{PYPI}/simple/{name}/"
    raw, _ = fetch(index, 16 << 20, {"Accept": "application/vnd.pypi.simple.v1+json"})
    project = json.loads(raw)
    require(
        canonicalize_name(project["name"]) == name
        and project["meta"]["api-version"].startswith("1."),
        "incorrect PyPI index",
    )
    sources = [osv_url, index]
    for version in sorted({Version(v) for v in project["versions"]}, reverse=True):
        if version <= installed or affected(version, ranges, explicit):
            continue
        # Verify actual files for this exact version using the versioned API.
        # The Simple index supplies the complete version inventory.
        url = f"{PYPI}/pypi/{name}/{version}/json"
        metadata = get_json(url)
        sources.append(url)
        require(
            canonicalize_name(metadata["info"]["name"]) == name
            and Version(metadata["info"]["version"]) == version,
            "incorrect PyPI candidate metadata",
        )
        if not any(compatible_file(file, python, supported) for file in metadata["urls"]):
            continue
        allowed, constraints = constraints_allow(name, version, python)
        sources.extend(constraints)
        if allowed:
            return (
                True,
                f"PyPI publishes compatible corrected release {name} {version}",
                sorted(set(sources)),
            )
    return False, "PyPI has no corrected release compatible with the worker", sorted(set(sources))


def main():
    results = []
    for request in json.load(sys.stdin):
        key = request["VendorAdvisory"] or request["Advisory"]
        require(
            re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9._-]{0,79}", key),
            "invalid vendor advisory identity",
        )
        if request["Ecosystem"] == "deb":
            applicable, detail, sources = debian_fix(request)
        elif request["Ecosystem"] == "python":
            applicable, detail, sources = pypi_fix(request)
        else:
            raise ValueError("no validated fix source for this High finding's package ecosystem")
        results.append(
            {
                "Request": request,
                "Applicable": applicable,
                "Detail": detail,
                "Sources": sources,
                "CheckedAt": utcnow().isoformat(),
            }
        )
    json.dump(results, sys.stdout)


if __name__ == "__main__":
    try:
        main()
    except (KeyError, ValueError, OSError, subprocess.SubprocessError) as exc:
        sys.exit(f"J8 live fix check could not establish applicability: {exc}")
