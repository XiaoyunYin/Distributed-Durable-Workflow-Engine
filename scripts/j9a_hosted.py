"""Run a registered J9a job on an isolated public Actions runner."""

from __future__ import annotations

import argparse
import base64
import json
import os
import re
import shutil
import subprocess
import time
import zipfile
from collections.abc import Iterator
from contextlib import ExitStack
from pathlib import Path
from threading import Event, Lock
from typing import Any

from j2_observation_errors import error_record
from j9a_packet import record_equalities, require_measurement_margin
from j9a_runner_io import MAX_INTERVAL_NS, MIN_INTERVAL_NS, RunnerIOWatch
from j9a_workflow import (
    J2_HEAD,
    json_bytes,
    load_hosted_tools,
    phase_histogram,
    read,
    replay_episode,
    require,
    run_episode,
    schedule,
    sha,
    tool,
    write,
)

ROOT = Path(__file__).resolve().parents[1]
CLUSTER = "j9a-measure"
OWNER_LABEL = "j9a.measure=owned"
KIND_LABEL = f"io.x-k8s.kind.cluster={CLUSTER}"
COMMAND_TAIL_BYTES = 4 << 10
RESTORE_BACKOFF_SECONDS = (5, 10)
RESTORE_TIMEOUT_SECONDS = 480
SCREEN_OFFSETS_SECONDS = (0, 15, 30, 45, 60)
SEED_URL = (
    "https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/releases/download/"
    "j2-load-envelope-v1-evidence/"
    "j2-load-envelope-v1--r46167877628--a1--job-1--grid-A--artifact-15272458585.zip"
)
CAP = {"qualification": 150, "pair": 210, "bridge": 120}
ARM = (("off", "on"), ("on", "off"), ("off", "on"))
CONTROL = ("short", "failing-broker", "claim-error", "finalization-error", "cancellation", "drain")
RELAY = "RUNTIME_RELAY_FULL_BATCH_LOOP"
TIMING = "RUNTIME_J9A_STAGE_TIMINGS"
REPLAY_SHA = "117260e029f438be1aa37fd15d566459cb77d2b4ab2c8e3f188d29e1cd460196"
RECEIPT_SHA = "acdef33728c6b32e364ad8f5b3e1303e3022535ef73d988ce066f593f963f6f2"


def seeded_runner_io() -> dict[str, str]:
    with Path("/proc/stat").open(encoding="ascii") as stream:
        stat = stream.readline()
    return {"stat": stat, "pressure/io": Path("/proc/pressure/io").read_text(encoding="ascii")}


class RunnerScreenStop(RuntimeError):
    """The once-per-job pre-arm runner screen stopped the job before any setup."""

    def __init__(self, reason: str, detail: str, evidence: dict[str, Any]) -> None:
        super().__init__(f"{reason}: {detail}")
        self.reason = reason
        self.evidence = evidence


def never_images(manifest: Any) -> Iterator[object]:
    if isinstance(manifest, list):
        for item in manifest:
            yield from never_images(item)
    elif isinstance(manifest, dict):
        for field in ("containers", "initContainers", "ephemeralContainers"):
            for container in manifest.get(field, []):
                if container.get("imagePullPolicy") == "Never":
                    yield container.get("image")
        for field in ("items", "spec", "template", "jobTemplate"):
            yield from never_images(manifest.get(field))


def credential_patterns(driver: Any = None, env: dict[str, str] | None = None) -> set[bytes]:
    secrets = [
        source.get(name, "")
        for source in (os.environ, env or {})
        for name in ("GITHUB_TOKEN", "GH_TOKEN")
    ]
    secrets.extend(
        str(getattr(driver, name, "")) for name in ("password", "monitor_password", "demand_token")
    )
    patterns = {value.encode() for value in secrets if len(value) >= 12}
    return patterns | {base64.b64encode(value) for value in patterns}


def command_tail(data: bytes, patterns: set[bytes]) -> str:
    start = max(0, len(data) - COMMAND_TAIL_BYTES)
    parts: list[bytes] = []
    if patterns:
        regex = re.compile(b"|".join(map(re.escape, sorted(patterns, key=len, reverse=True))))
        # Read past the cut so a credential or path straddling it is redacted too.
        for match in regex.finditer(data, max(0, start - max(map(len, patterns)))):
            if match.end() > start:
                parts.extend((data[start : match.start()], b"[REDACTED]"))
                start = match.end()
    parts.append(data[start:])
    tail = b"".join(parts).decode("utf-8", errors="replace").encode()
    return tail[-COMMAND_TAIL_BYTES:].decode("utf-8", errors="ignore")


class CommandError(ValueError):
    def __init__(self, detail: str, **command: str | int | None) -> None:
        super().__init__(detail)
        self.command = command


def run(
    args: list[str],
    *,
    cwd: Path = ROOT,
    out: Path | None = None,
    data: bytes | None = None,
    timeout: int = 180,
    env: dict[str, str] | None = None,
    driver: Any = None,
    paths: tuple[Path, ...] = (),
) -> str:
    with ExitStack() as stack:
        file = stack.enter_context(out.open("w+b")) if out is not None else None
        try:
            result = subprocess.run(
                args,
                cwd=cwd,
                input=data,
                stdout=file if file is not None else subprocess.PIPE,
                stderr=subprocess.PIPE,
                timeout=timeout,
                env=env,
                check=False,
            )
            if result.returncode == 0:
                return result.stdout.decode().strip() if file is None else ""
            stdout, stderr = result.stdout or b"", result.stderr
            returncode = result.returncode
            outcome = f"exited {returncode}"
        except subprocess.TimeoutExpired as error:
            stdout, stderr = error.stdout or b"", error.stderr or b""
            returncode = None
            outcome = f"timed out after {timeout}s"
        except OSError as error:
            stdout, stderr = b"", (error.strerror or "").encode()
            returncode = None
            outcome = f"could not start (errno {error.errno})"

        patterns = credential_patterns(driver, env)
        patterns.update(os.fsencode(path) for path in (ROOT, cwd, *paths) if path.is_absolute())
        patterns.update(
            os.fsencode(value)
            for source in (os.environ, env or {})
            for name in ("GITHUB_WORKSPACE", "RUNNER_TEMP", "RUNNER_WORKSPACE", "HOME")
            if (value := source.get(name)) and Path(value).is_absolute() and Path(value).name
        )
        if file is not None:
            end = file.seek(0, os.SEEK_END)
            file.seek(max(0, end - COMMAND_TAIL_BYTES - max(map(len, patterns), default=0)))
            stdout = file.read()
        command = command_tail(os.fsencode(Path(args[0]).name), patterns)
        raise CommandError(
            f"{command} {outcome}",
            name=command,
            returncode=returncode,
            stdout_tail=command_tail(stdout, patterns),
            stderr_tail=command_tail(stderr, patterns),
        )


def admission(args: argparse.Namespace) -> str:
    head = run(["git", "rev-parse", "HEAD"])
    require(
        os.environ.get("GITHUB_EVENT_NAME") == "workflow_dispatch"
        and os.environ.get("RUNNER_ENVIRONMENT") == "github-hosted"
        and os.environ.get("GITHUB_RUN_ATTEMPT") == "1"
        and head == os.environ.get("GITHUB_SHA") == args.reviewed_head
        and re.fullmatch(r"[0-9a-f]{40}", head) is not None,
        "attempt-1 reviewed head required",
    )
    repository = os.environ["GITHUB_REPOSITORY"]
    require(
        run(["gh", "api", f"repos/{repository}", "--jq", ".private"]) == "false",
        "public repository required",
    )
    require(re.fullmatch(r"j9a-[a-z0-9-]{1,48}", args.campaign) is not None, "invalid campaign")
    require(
        run(["git", "rev-parse", "HEAD"], cwd=args.j2_source) == J2_HEAD,
        "unreviewed J2 tooling checkout",
    )
    if args.kind == "pair":
        require(1 <= args.job <= 3, "unregistered pair")
    else:
        require(args.job == 0, "unregistered job number")
    return head


class Job:
    def __init__(self, args: argparse.Namespace) -> None:
        self.args = args
        self.head = args.reviewed_head
        self.out: Path = args.output
        self.scratch: Path = args.scratch
        self.kind: str = args.kind
        self.binary = self.scratch / "j9a-harness"
        self.histogram = self.scratch / "j9a-stage-histograms"
        self.sender = self.scratch / "j2-sender"
        self.sender_pin = self.out / "j2-sender-build.json"
        self.checker = self.scratch / "j2-checker"
        self.fixture = self.scratch / "fixture.json"
        self.driver: Any = None
        self.arm_rows: list[dict[str, Any]] = []
        self.seed_rows: list[dict[str, Any]] = []
        self.started = time.monotonic() - max(0, time.time() - int(os.environ["J9A_STARTED"]))
        self.finish = self.started + CAP[self.kind] * 60
        self.observed: dict[str, int] = {}
        self.pending: list[str] = (
            list(ARM[args.job - 1])
            if self.kind == "pair"
            else (["off", "on"] if self.kind == "qualification" else ["off"])
        )
        self.stage = "preflight"
        self.render: Any = None
        self.inspected_images: set[str] = set()
        self.addresses: Any = None
        self.exporter: Any = None
        self.layout: Path = self.out / "candidate" / "runtime"
        self.qualification: dict[str, Any] = {}
        self.job_number = int(args.job or 1)
        self.error_lock = Lock()
        self.error_refs: dict[int, BaseException] = {}
        self.errors: list[dict[str, Any]] = []

    def run(self, args: list[str], **kwargs: Any) -> str:
        return run(args, driver=self.driver, paths=(self.scratch, self.out), **kwargs)

    def record_observation_error(self, error: BaseException, source: str) -> None:
        current: BaseException | None = error
        with self.error_lock:
            while current is not None and id(current) not in self.error_refs:
                self.error_refs[id(current)] = current
                row: dict[str, Any] = {"stage": self.stage, **error_record(current, source)}
                if isinstance(current, CommandError):
                    row["command"] = current.command
                self.errors.append(row)
                cause = current.__cause__ or (
                    None if current.__suppress_context__ else current.__context__
                )
                # A numbered timeout already records this subprocess failure.
                if row["command_sequence"] is not None and isinstance(
                    cause, subprocess.TimeoutExpired
                ):
                    break
                current = cause

    def record_stop(self, error: Exception) -> dict[str, Any]:
        classification = {}
        if getattr(error, "classification", None) == "runner-io-fault":
            classification = {
                "classification": "runner-io-fault",
                "runner_io_fault": getattr(error, "evidence", None),
            }
        record = {
            "stage": self.stage,
            "type": type(error).__name__,
            "unperformed": self.pending,
            "detail": str(error)[:500],
            **classification,
        }
        if isinstance(error, CommandError):
            record["command"] = error.command
        if isinstance(error, RunnerScreenStop):
            record["reason"] = error.reason
            record["runner_screen"] = error.evidence
        with self.error_lock:
            write(self.out / "stop.json", {**record, "errors": self.errors})
            commands = [row for row in self.errors if "command" in row]
            if commands:
                write(self.out / "command-failures.json", commands)
        return classification

    def budget(self, completed: int) -> None:
        observed = dict(self.observed)
        q = self.qualification.get("comparable_stage_seconds", {})
        for key in (
            "setup",
            "seeded",
            "load",
            "drain",
            "checked-export",
            "reset-and-verification",
            "closeout",
        ):
            if key in q:
                observed[key] = max(observed.get(key, 0), int(q[key]))
        if self.kind == "bridge":
            observed.pop("seeded", None)
        if self.kind == "qualification":
            observed = {k: v for k, v in observed.items() if k in {"setup", "closeout"}}
        elapsed = max(0, int(time.monotonic() - self.started) + 1)
        result = json.loads(
            self.run(
                [str(self.binary), "forecast", self.kind, str(elapsed), str(completed)],
                data=json.dumps(observed).encode(),
            )
        )
        write(
            self.out / "forecast" / f"{completed:02}.json",
            {
                "elapsed_seconds": elapsed,
                "observed_seconds": observed,
                **result,
            },
        )

    def screen_runner(self) -> None:
        """Read the R480 runner sources once at 0, 15, 30, 45 and 60 s, with no probe.

        Runs at bootstrap entry, before any build, restore or cluster exists.
        Stops on the registered two-consecutive-crossing rule or on incomplete
        coverage. There is no rescreen, and no screen history reaches an arm.
        """
        require(
            self.stage == "bootstrap" and self.driver is None and not self.seed_rows,
            "runner screen is pre-arm setup only",
        )
        watcher = RunnerIOWatch(Event())
        readings: list[dict[str, Any]] = []
        valid: list[int] = []  # upper monotonic stamp of each valid reading, else -1
        start = time.monotonic()
        for offset in SCREEN_OFFSETS_SECONDS:
            time.sleep(max(0.0, start + offset - time.monotonic()))
            row: dict[str, Any] = {"offset_seconds": offset}
            try:
                lower_mono, lower_unix = time.monotonic_ns(), time.time_ns()
                value = seeded_runner_io()
                row["runner"] = {
                    "lower_mono_ns": lower_mono,
                    "lower_unix_ns": lower_unix,
                    "upper_unix_ns": time.time_ns(),
                    "upper_mono_ns": time.monotonic_ns(),
                    "value": value,
                }
                watcher.observe(row["runner"])
                valid.append(row["runner"]["upper_mono_ns"])
            except (OSError, ValueError, KeyError) as error:
                row["error"] = str(error)
                self.record_observation_error(error, "runner-screen")
                watcher.observe(None)
                valid.append(-1)
            if watcher.crossing is not None:
                row["runner_io_crossing"] = watcher.crossing
            if watcher.fault is not None:
                row["runner_io_fault"] = watcher.fault
            readings.append(row)
            if watcher.fault is not None:
                break
        spans = [
            end - begin if begin >= 0 and end >= 0 else None
            for begin, end in zip(valid, valid[1:], strict=False)
        ]
        complete = len(valid) == len(SCREEN_OFFSETS_SECONDS) and all(
            span is not None and MIN_INTERVAL_NS <= span < MAX_INTERVAL_NS for span in spans
        )
        outcome = "pressure" if watcher.fault is not None else "pass" if complete else "incomplete"
        evidence = {
            "offsets_seconds": list(SCREEN_OFFSETS_SECONDS),
            "outcome": outcome,
            "complete_coverage": complete,
            "interval_spans_ns": spans,
            "crossings": watcher.crossings,
            "runner_io_fault": watcher.fault,
            "readings": readings,
        }
        write(self.out / "runner-screen.json", evidence)
        if outcome == "pressure":
            raise RunnerScreenStop(
                "J9A_RUNNER_SCREEN_PRESSURE",
                "two consecutive joint I/O crossings before setup",
                evidence,
            )
        if outcome == "incomplete":
            raise RunnerScreenStop(
                "J9A_RUNNER_SCREEN_INCOMPLETE",
                "the pre-arm runner screen did not cover five adjacent valid readings",
                evidence,
            )

    def bootstrap(self) -> None:
        self.stage = "bootstrap"
        self.screen_runner()
        for package, output in (
            ("j9a-harness", self.binary),
            ("j9a-stage-histograms", self.histogram),
        ):
            self.run(
                [
                    "go",
                    "build",
                    "-p",
                    "1",
                    "-buildvcs=false",
                    "-trimpath",
                    "-o",
                    str(output),
                    f"./cmd/{package}",
                ],
                timeout=240,
                env={**os.environ, "CGO_ENABLED": "0", "GOOS": "linux", "GOARCH": "amd64"},
            )
        write(
            self.out / "j2-hosted-tools.json",
            {
                "pinned_j2_head": J2_HEAD,
                "reviewed_head": self.head,
                "hosted_files": load_hosted_tools(self.args.j2_source),
            },
        )
        if self.kind != "qualification":
            self.load_qualification()
        self.budget(0)
        j2 = self.args.j2_source
        self.accepted_baseline()
        j2head = self.run(["git", "rev-parse", "HEAD"], cwd=j2)
        tool("j2_build_sender").build(
            j2head,
            self.sender,
            self.sender_pin,
            package="./cmd/j2-sender",
            dispatch_journal="precommit-v1",
        )
        tool("j2_checker").build(self.checker)
        setup_deadline = min(self.started + 30 * 60, self.finish - 15 * 60)
        self.restore_j2_images(setup_deadline)
        kind = tool("j2_harness").kind
        kind.CLUSTER, kind.LABEL = CLUSTER, OWNER_LABEL
        (self.out / "profile").mkdir()
        (self.scratch / "driver").mkdir()
        self.driver = tool("j2_step_rehearsal").DrainHarness(
            self.out / "profile", self.scratch / "driver", self.checker
        )
        self.driver.record_observation_error = self.record_observation_error
        self.driver.env.pop("GITHUB_TOKEN", None)
        self.driver.env.pop("GH_TOKEN", None)
        self.driver.live_reservation = CAP[self.kind] * 60 + 900
        self.driver.deadline = setup_deadline
        self.addresses, self.exporter = tool("j2_verify_overlay").start_profile(
            self.driver, self.scratch / "j2-images-layouts", self.scratch / "j2-exporter-layouts"
        )
        candidate = None if self.kind == "bridge" else self.candidate_image()
        self.verify_node_images(candidate)
        self.render = self.driver.render

        apply = self.driver.apply

        def guarded_apply(manifest: Any) -> None:
            self.check_never_images(manifest)
            apply(manifest)

        self.driver.apply = guarded_apply
        write(
            self.out / "registered-seeds.json",
            {
                str(job): schedule(self.args.campaign, job, "off", "j2-harness", 1)["seed"]
                for job in range(1, 4)
            },
        )
        if self.kind != "bridge":
            grid = self.scratch / "grid-a.zip"
            self.run(
                [
                    "curl",
                    "--fail",
                    "--silent",
                    "--show-error",
                    "--location",
                    "--output",
                    str(grid),
                    SEED_URL,
                ],
                timeout=120,
            )
            self.run([str(self.binary), "fixture", str(grid)], out=self.fixture, timeout=35)
            write(self.out / "manifest.json", read(self.fixture)["ordered_manifest"])
        self.observed["setup"] = int(time.monotonic() - self.started) + 1
        self.budget(1)

    def restore_j2_images(self, deadline: float) -> None:
        require(
            self.stage == "bootstrap"
            and self.driver is None
            and not self.seed_rows
            and not self.arm_rows,
            "J2 artifact restore is pre-arm setup only",
        )
        j2: Path = self.args.j2_source
        env = {
            **os.environ,
            "RUNNER_TEMP": str(self.scratch),
            "GH_TOKEN": os.environ["GITHUB_TOKEN"],
        }
        attempts: list[dict[str, Any]] = []
        for attempt, backoff in enumerate((0, *RESTORE_BACKOFF_SECONDS), 1):
            # Reserve both 10-second ownership probes and the outer watchdog margin.
            require(
                deadline - time.monotonic() > backoff + 25, "J2 restore setup deadline exhausted"
            )
            if backoff:
                time.sleep(backoff)
            proof = self.ownership_proof()
            require(proof["status"] == "PASS", "J2 restore requires an empty ownership inventory")
            seconds = min(RESTORE_TIMEOUT_SECONDS, int(deadline - time.monotonic()) - 5)
            require(seconds > 0, "J2 restore setup deadline exhausted")
            start = time.monotonic()
            row: dict[str, Any] = {"attempt": attempt, "timeout_seconds": seconds}
            attempts.append(row)
            try:
                # Bound the entire script process group so its children cannot write
                # into a layout after we remove it for the next attempt.
                self.run(
                    [
                        "timeout",
                        "--signal=KILL",
                        str(seconds),
                        "bash",
                        str(j2 / "scripts/j2_restore_images.sh"),
                    ],
                    cwd=j2,
                    timeout=seconds + 5,
                    env=env,
                )
                row["status"] = "PASS"
                return
            except CommandError as error:
                row.update(status="FAIL", detail=str(error), command=error.command)
                self.record_observation_error(error, f"bootstrap:j2-restore:{attempt}")
                for kind in ("images", "exporter"):
                    (self.scratch / f"j2-{kind}.zip").unlink(missing_ok=True)
                    layout = self.scratch / f"j2-{kind}-layouts"
                    if layout.exists():
                        shutil.rmtree(layout)
                if attempt > len(RESTORE_BACKOFF_SECONDS):
                    raise
            finally:
                row["elapsed_seconds"] = round(time.monotonic() - start, 3)
                write(self.out / "j2-restore-attempts.json", attempts)

    def ownership_proof(self) -> dict[str, Any]:
        inventory: dict[str, Any] = {}
        errors = {}
        # Docker-backed kind identifies its clusters by their node containers,
        # including stopped nodes. This works before the pinned kind binary is installed.
        for name, label in (("owned_containers", OWNER_LABEL), ("owned_nodes", KIND_LABEL)):
            try:
                inventory[name] = self.run(
                    ["docker", "ps", "-aq", "--filter", f"label={label}"],
                    timeout=10,
                ).splitlines()
            except CommandError as error:
                self.record_observation_error(error, f"ownership-proof:{name}")
                errors[name] = str(error)
                inventory[name] = None
        return {
            **inventory,
            "cluster_name": CLUSTER,
            "ownership_label": OWNER_LABEL,
            "kind_cluster_label": KIND_LABEL,
            "status": "FAIL" if errors or any(inventory.values()) else "PASS",
            "errors": errors,
        }

    def accepted_baseline(self) -> None:
        base = SEED_URL.rsplit("/", 1)[0]
        for name, artifact, digest in (
            ("replay", 15279960430, REPLAY_SHA),
            ("replay-receipt", 15279960441, RECEIPT_SHA),
        ):
            filename = (
                f"j2-load-envelope-v1--r46167877628--a1--shared--{name}--artifact-{artifact}.zip"
            )
            local = self.scratch / filename
            self.run(
                [
                    "curl",
                    "--fail",
                    "--silent",
                    "--show-error",
                    "--location",
                    "--output",
                    str(local),
                    f"{base}/{filename}",
                ],
                timeout=120,
            )
            require(sha(local) == digest, "accepted J2 artifact hash differs")
            with zipfile.ZipFile(local) as z:
                if name == "replay":
                    record = json.loads(z.read("campaign-replay.json"))
                    require(
                        record["status"] == "complete" and not record["errors"],
                        "accepted J2 replay changed",
                    )
            shutil.copyfile(local, self.out / f"j2-{name}.zip")
        shutil.copyfile(
            self.args.j2_source / "experiments/portfolio/load-envelope/images.lock.json",
            self.out / "j2-image-lock.json",
        )

    def load_qualification(self) -> None:
        folder: Path = self.args.qualification
        bundle = folder / "evidence"
        receipt = folder / "qualification.json"
        require(self.args.qualification_sha == sha(receipt), "qualification receipt hash differs")
        self.qualification = read(receipt)
        require(
            self.qualification["head"] == self.head
            and self.qualification["campaign"] == self.args.campaign
            and self.qualification["status"] == "PASS"
            and self.qualification["attempt"] == 1,
            "qualification does not cover this head",
        )
        require_measurement_margin(self.qualification)
        require(
            sha(bundle / "index.json") == self.qualification["index_sha256"],
            "qualification index differs",
        )
        self.layout = bundle / "candidate" / "runtime"
        verified = verify(
            self.binary, bundle, self.qualification["index_sha256"], retained=True, job=self
        )
        require(verified["meta"]["kind"] == "qualification", "receipt is for a different job kind")

    def candidate_image(self) -> str:
        if self.kind != "qualification":
            reference = str(self.qualification["runtime_reference"])
            tool("j2_oci").restore(self.layout, reference)
            return reference
        layer = self.scratch / "layer"
        layer.mkdir()
        shutil.copyfile(self.binary, layer / "j9a-harness")
        base = "j9a-runtime-base:sealed"
        self.run(
            [
                "docker",
                "build",
                "--platform=linux/amd64",
                "--provenance=false",
                "--target",
                "runtime",
                "-f",
                "deploy/k8s/Dockerfile",
                "-t",
                base,
                ".",
            ],
            timeout=660,
        )
        (layer / "Dockerfile").write_text(
            f"FROM {base}\nCOPY --chmod=0555 j9a-harness /j9a-harness\n"
        )
        tag = "localhost:5001/dur053-runtime:j9a-candidate"
        self.run(["docker", "build", "--provenance=false", "-t", tag, str(layer)], timeout=180)
        self.run(["docker", "push", tag], timeout=120)
        (reference,) = json.loads(
            self.run(["docker", "inspect", "--format", "{{json .RepoDigests}}", tag])
        )
        tool("j2_oci").retain(self.layout, reference)
        return str(reference)

    def verify_node_images(self, candidate: str | None) -> None:
        driver = self.driver
        nodes = driver.command(["kind", "get", "nodes", "--name", CLUSTER]).stdout.split()
        require(bool(nodes), "J9A_IMAGE_NOT_ON_NODE: no kind nodes discovered")
        if candidate is not None:
            driver.images["runtime"] = candidate
        for reference in dict.fromkeys(driver.images.values()):
            is_candidate = reference == candidate
            reason = "J9A_CANDIDATE_NOT_ON_NODE" if is_candidate else "J9A_IMAGE_NOT_ON_NODE"
            require(
                re.fullmatch(r"[^@\s]+@sha256:[0-9a-f]{64}", reference) is not None,
                f"{reason}: invalid image reference {reference}",
            )
            for node in nodes:
                try:
                    if is_candidate:
                        driver.command(
                            [
                                "docker",
                                "exec",
                                node,
                                "ctr",
                                "--namespace",
                                "k8s.io",
                                "images",
                                "pull",
                                "--hosts-dir",
                                "/etc/containerd/certs.d",
                                reference,
                            ],
                            timeout=180,
                        )
                    self.wait_for_cri_image(node, reference)
                except (ValueError, OSError) as error:
                    raise ValueError(f"{reason}: {node}: {reference}: {error}") from error
            self.inspected_images.add(reference)

    def wait_for_cri_image(self, node: str, reference: str) -> None:
        # Containerd registers images pulled with ctr in the CRI store asynchronously.
        command = ["docker", "exec", node, "crictl", "inspecti", reference]
        deadline = time.monotonic() + 30
        while (remaining := deadline - time.monotonic()) > 0:
            inspected = self.driver.command(command, allowed=True, timeout=remaining)
            if inspected.returncode == 0:
                image = json.loads(inspected.stdout)
                status = image.get("status") if isinstance(image, dict) else None
                digests = status.get("repoDigests") if isinstance(status, dict) else None
                if (
                    isinstance(digests, list)
                    and reference in digests
                    and time.monotonic() < deadline
                ):
                    return
            time.sleep(min(1, max(0, deadline - time.monotonic())))
        raise TimeoutError("exact reference missing from CRI repoDigests after 30 s")

    def check_never_images(self, manifest: Any) -> None:
        for reference in never_images(manifest):
            require(
                isinstance(reference, str) and reference in self.inspected_images,
                f"J9A_IMAGE_NOT_ON_NODE: unverified Never-policy image {reference!r}",
            )

    def configure(self, mode: str, seeded: bool) -> None:
        original = self.render

        def render(*args: Any, **kwargs: Any) -> tuple[Any, list[Any]]:
            buf, docs = original(*args, **kwargs)
            result = []
            for doc in docs:
                kind, name = doc["kind"], doc["metadata"]["name"]
                if seeded and (
                    (kind == "Deployment" and name != "relay")
                    or kind in {"ScaledObject", "PodDisruptionBudget"}
                ):
                    continue
                if kind == "Deployment" and name == "relay" and self.kind != "bridge":
                    spec = doc["spec"]["template"]["spec"]
                    (relay,) = spec["containers"]
                    relay["env"].extend(
                        [
                            {"name": RELAY, "value": "1" if mode == "on" else "0"},
                            {"name": TIMING, "value": "1"},
                        ]
                    )
                    if seeded:
                        relay["command"], relay["args"] = ["/j9a-harness"], ["park"]
                        relay.pop("livenessProbe", None)
                        relay.pop("readinessProbe", None)
                        relay.pop("startupProbe", None)
                        spec.setdefault("volumes", []).append(
                            {"name": "j9a-marker", "emptyDir": {}}
                        )
                        spec.setdefault("securityContext", {})["fsGroup"] = 65532
                        relay.setdefault("volumeMounts", []).append(
                            {"name": "j9a-marker", "mountPath": "/j9a-marker"}
                        )
                result.append(doc)
            self.check_never_images(result)
            return buf, result

        self.driver.render = render

    def reset(self, name: str) -> None:
        driver = self.driver
        write(driver.output / "episode-cleanup.json", driver.remove_episode())
        driver.wait_for_departed_consumers()
        driver.reset_transport()
        package = driver.scratch / "package-kind"
        if package.exists():
            shutil.rmtree(package)
        driver.output = self.out / name
        driver.output.mkdir(parents=True, exist_ok=True)

    def run_seeded_window(
        self, pod: str, verb: str, mode: str, marker: str, manifest: bytes
    ) -> subprocess.CompletedProcess[str]:
        driver = self.driver
        diagnostics = tool("j2_integrated_diagnostics")
        bracketed = tool("j2_relay_diagnostics").bracketed
        # A fresh watcher per seeded window: no streak crosses windows or episodes.
        watcher = diagnostics.RunnerIOWatch(Event())
        interval = diagnostics.INTERVAL_SECONDS
        args = driver.exec_args("/j9a-harness", verb, mode, marker, pod=pod, stdin=True)
        deadline = time.monotonic() + driver.time_left(700)

        with (driver.output / "runner-io-samples.jsonl").open("wb") as stream:

            def sample(phase: str) -> None:
                row: dict[str, Any] = {"phase": phase, "unix_ns": time.time_ns()}
                try:
                    value, bounds = bracketed(seeded_runner_io)
                    row["runner"] = {**bounds, "value": value}
                    fault = watcher.observe(row["runner"])
                    if watcher.crossing is not None:
                        row["runner_io_crossing"] = watcher.crossing
                    if fault is not None:
                        row["runner_io_fault"] = fault
                except (OSError, ValueError, KeyError) as error:
                    row["error"] = str(error)
                    self.record_observation_error(error, "seeded-runner-sampler")
                    watcher.observe(None)
                stream.write(json_bytes(row))
                stream.flush()
                watcher.check()

            sample("armed")
            next_sample = time.monotonic() + interval
            data: bytes | None = manifest
            output: tuple[bytes, bytes] | None = None
            with subprocess.Popen(
                args,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                env=driver.env,
            ) as process:
                try:
                    while True:
                        remaining = min(next_sample, deadline) - time.monotonic()
                        try:
                            output = process.communicate(data, timeout=max(0, remaining))
                        except subprocess.TimeoutExpired:
                            data = None  # communicate resumes the original write and read
                            if time.monotonic() >= deadline:
                                sample("deadline")
                                raise
                        else:
                            sample("returned")
                            break
                        sample("interval")
                        next_sample = time.monotonic() + interval
                except Exception as error:
                    try:
                        if process.poll() is None:
                            process.kill()
                        sequence = driver.command_output(*(output or process.communicate()))
                    except Exception as stop_error:
                        self.record_observation_error(stop_error, "seeded-command-retention")
                        raise error from stop_error
                    if isinstance(error, subprocess.TimeoutExpired):
                        raise TimeoutError(f"command-{sequence:03d}-kubectl-timeout") from error
                    raise
        stdout, stderr = output
        if process.returncode != 0:
            driver.command_output(stdout, stderr)
        return subprocess.CompletedProcess(
            args,
            process.returncode,
            stdout.decode("utf-8", "replace"),
            stderr.decode("utf-8", "replace"),
        )

    def seeded(self, mode: str, index: int) -> None:
        driver = self.driver
        harness = tool("j2_harness")
        self.stage = f"seeded-{mode}"
        self.configure(mode, True)
        driver.output = self.out / f"seed-{index}"
        driver.output.mkdir(parents=True, exist_ok=True)
        initial_topics = driver.transport("seeded-before", empty=True)
        tool("j2_verify_overlay").apply_app(
            driver, self.addresses, harness.APP, harness.DB, harness.OTHER
        )
        podrow = driver.pod(harness.APP, "relay")
        pod = podrow["metadata"]["name"]
        arm = self.arm_identity(mode, podrow, initial_topics, self.job_number)
        self.seed_rows.append(arm)
        write(self.out / f"seed-identity-{index}.json", arm)

        def command(verb: str, *args: str, data: str | None = None, timeout: int = 40) -> Any:
            return driver.k(
                "-n",
                harness.APP,
                "exec",
                "-i",
                pod,
                "--",
                "/j9a-harness",
                verb,
                *args,
                data=data,
                record=False,
                timeout=timeout,
                allowed=True,
            )

        require(
            command("restore", data=self.fixture.read_text(encoding="utf-8")).returncode == 0,
            "clean seeded restore failed",
        )
        start = time.monotonic()
        verb = "diagnostic" if self.kind == "qualification" else "seeded"
        marker_path = "/j9a-marker/activation.json"

        def retain_marker(timeout: int) -> None:
            marker = command("activation", marker_path, timeout=timeout)
            if marker.returncode == 0:
                write(self.out / f"activation-{index}.json", json.loads(marker.stdout))

        try:
            result = self.run_seeded_window(
                pod, verb, mode, marker_path, (self.out / "manifest.json").read_bytes()
            )
        except tool("j2_integrated_diagnostics").RunnerIOFault:
            # The exec client can exit without terminating its remote process.
            # Keep the marker if reachable, then request pod termination before closeout.
            try:
                retain_marker(5)
            except Exception as error:
                self.record_observation_error(error, "seeded-cancel:activation")
            try:
                driver.k(
                    "-n",
                    harness.APP,
                    "delete",
                    "pod",
                    pod,
                    "--ignore-not-found",
                    "--grace-period=1",
                    "--wait=false",
                    timeout=5,
                )
            except Exception as error:
                self.record_observation_error(error, "seeded-cancel:pod")
            raise
        require(result.stdout.startswith("{"), "seeded relay returned no evidence")
        raw = json.loads(result.stdout)
        profiles = raw.pop("profiles", None)
        if profiles is not None:
            directory = self.out / "profiles" / mode
            write(directory / "window.json", profiles["window"])
            for key, file in (
                ("cpu", "cpu.pprof"),
                ("goroutine_before", "goroutine-before.pprof"),
                ("goroutine_after", "goroutine-after.pprof"),
            ):
                (directory / file).write_bytes(base64.b64decode(profiles[key], validate=True))
        write(self.out / f"seeded-{index}.json", raw)
        retain_marker(40)
        require(result.returncode == 0, "seeded relay did not satisfy its registered gates")
        observed = raw["evidence"]["clock"]
        # Durable DB timestamps define the rated window. Checked export may
        # finish after it, within the independently reserved closeout.
        require(observed["activation"] and observed["release_upper"], "incomplete activation")
        self.observed["seeded"] = max(
            self.observed.get("seeded", 0), int(time.monotonic() - start + 0.999999)
        )
        write(driver.output / "topic-ids.json", initial_topics)
        if self.kind == "qualification" and mode == "on":
            self.stage = "controls"
            for name in CONTROL:
                driver.sql("TRUNCATE engine.workflow_definitions CASCADE;", harness.DB)
                require(
                    command("restore", data=self.fixture.read_text(encoding="utf-8")).returncode
                    == 0,
                    "control restore failed",
                )
                tested = command("control", name)
                write(self.out / "controls" / f"{name}.json", json.loads(tested.stdout))
                require(tested.returncode == 0, f"registered {name} control failed")

    def workflow(self, mode: str, index: int, job: int) -> None:
        self.stage = f"workflow-{mode}"
        driver = self.driver
        self.configure(mode, False)
        started = time.monotonic()
        # Pinned J2 applies the application before it renders the overlay.
        overlay = tool("j2_verify_overlay")
        self.check_never_images(
            overlay.render(overlay.NS, self.addresses["192.0.2.1"], self.exporter)
        )
        identity = driver.fresh_episode(
            f"workflow-arm-{index}", self.addresses, self.exporter, None
        )
        helm = tool("j2_harness")
        podrow = driver.pod(helm.APP, "relay")
        arm = self.arm_identity(mode, podrow, identity, job)
        self.arm_rows.append(arm)
        tool("j2_measure_telemetry").fresh_telemetry(driver, self.exporter, helm.DB)
        self.workflow_relay_scrape("before")
        self.observed["reset-and-verification"] = max(
            self.observed.get("reset-and-verification", 0), int(time.monotonic() - started) + 1
        )
        run_episode(
            driver,
            self.sender,
            self.sender_pin,
            self.args.campaign,
            job,
            mode,
            self.kind,
        )
        export_started = time.monotonic()
        self.workflow_relay_scrape("after")
        checked = tool("j2_integrated_report").checker_replay(driver.output, self.checker, 240)
        write(driver.output / "independent-checker.json", checked)
        phase_histogram(self.histogram, driver.output)
        proof = replay_episode(driver.output, mode, self.out)
        write(self.out / f"workflow-{index}.json", proof)
        drain = read(driver.output / "drain-result.json")
        for stage, seconds in (
            ("load", 2220),
            ("drain", drain["drain_seconds"]),
            (
                "checked-export",
                max(0, drain["checked_export_seconds"] - drain["drain_seconds"])
                + time.monotonic()
                - export_started,
            ),
        ):
            self.observed[stage] = max(self.observed.get(stage, 0), int(seconds + 0.999999))

    def workflow_relay_scrape(self, cut: str) -> None:
        driver = self.driver
        app = tool("j2_harness").APP
        raw = driver.k(
            "get",
            "--raw",
            f"/api/v1/namespaces/{app}/services/relay:http/proxy/metrics",
            record=False,
        ).stdout
        require(
            ("# TYPE durable_j9a_relay_stage_seconds histogram" in raw) == (self.kind != "bridge")
            and len(raw) > 0,
            "workflow relay scrape does not match the registered timing mode",
        )
        (driver.output / f"relay-{cut}.prom").write_text(raw, encoding="utf-8")

    def arm_identity(
        self, mode: str, pod: dict[str, Any], identity: Any, job: int
    ) -> dict[str, Any]:
        driver = self.driver
        helm = tool("j2_harness")
        current = driver.k("-n", helm.APP, "get", "namespace", helm.APP, "-o", "json")
        namespace = json.loads(current.stdout)["metadata"]["uid"]
        database = driver.sql(
            "SELECT oid FROM pg_database WHERE datname=current_database();", helm.DB
        )
        versions = driver.sql(
            "SELECT version FROM engine.schema_migrations ORDER BY version;", helm.DB
        )
        columns = driver.sql(
            "SELECT table_name, column_name, udt_schema, udt_name, is_nullable, column_default "
            "FROM information_schema.columns WHERE table_schema = 'engine' "
            "ORDER BY table_name, ordinal_position;",
            helm.DB,
        )
        require(versions and columns, "running database schema inventory is empty")
        write(
            driver.output / "migration-inventory.json",
            {"versions": versions.splitlines(), "columns": columns.splitlines()},
        )
        topics = json.dumps(identity, sort_keys=True)
        arm = {
            "mode": mode,
            "runtime": driver.images["runtime"].split("@")[-1],
            "worker": driver.images["worker"].split("@")[-1],
            "runner": f"{os.environ['GITHUB_RUN_ID']}/{os.environ['GITHUB_JOB']}/{self.args.job}",
            "seed": schedule(self.args.campaign, job, mode, helm.APP, 1)["seed"],
            "timings": self.kind != "bridge",
            "schema_sha256": sha(driver.output / "migration-inventory.json"),
            "namespace": namespace,
            "database": database,
            "topic_generation": topics,
        }
        relay = pod["spec"]["containers"][0]
        effective = {e["name"]: e.get("value") for e in relay["env"]}
        images = pod["status"]["containerStatuses"]
        require(
            len(images) == 1 and images[0]["imageID"].endswith(arm["runtime"]),
            "live relay digest differs",
        )
        require(
            (effective.get(RELAY), effective.get(TIMING))
            == ((None, None) if self.kind == "bridge" else ("1" if mode == "on" else "0", "1")),
            "running relay environment differs",
        )
        layout = read(driver.output / "application-rendered.json")
        for doc in layout:
            for cont in (
                doc.get("spec", {}).get("template", {}).get("spec", {}).get("containers", [])
            ):
                cont["env"] = [e for e in cont.get("env", []) if e["name"] != RELAY]
        write(driver.output / "common-overlay.json", layout)
        arm["common_overlay_sha256"] = sha(driver.output / "common-overlay.json")
        return arm

    def perform(self) -> None:
        self.bootstrap()
        self.driver.deadline = self.finish - 15 * 60
        if self.kind == "bridge":
            self.workflow("off", 1, 1)
            self.pending.clear()
            return
        if self.kind == "qualification":
            for i, mode in enumerate(("off", "on"), 1):
                self.seeded(mode, i)
                self.reset(f"reset-seeded-{i}")
            self.workflow("on", 1, 1)
            self.pending.clear()
            return
        for i, mode in enumerate(ARM[self.args.job - 1], 1):
            self.budget(1 + (i - 1) * 5)
            self.seeded(mode, i)
            self.reset(f"reset-seeded-{i}")
            self.workflow(mode, i, self.args.job)
            self.pending.pop(0)
            if i == 1:
                self.reset("reset-pair")

    def closeout(self) -> bool:
        driver = self.driver
        if driver is None:
            if self.stage != "bootstrap":
                return False
            proof = self.ownership_proof()
            write(self.out / "profile" / "cleanup.json", proof)
            return bool(proof["status"] == "PASS")
        driver.deadline = self.finish - 2 * 60
        diagnostic_errors = []
        errors = {}

        def diagnostic_error(error: Exception, source: str) -> None:
            self.record_observation_error(error, f"closeout:diagnostics:{source}")
            diagnostic_errors.append(str(error))

        try:
            driver.retain_stop(on_error=diagnostic_error)
        except Exception as error:
            diagnostic_error(error, "stop")
        if driver.cluster_started:
            try:
                write(driver.output / "episode-cleanup.json", driver.remove_episode())
            except Exception as error:
                self.record_observation_error(error, "closeout:episode-cleanup")
                errors["episode_cleanup"] = str(error)
        driver.output = driver.evidence
        try:
            cleanup = driver.cleanup()
            if cleanup.get("no_resources_started") is True and self.stage == "bootstrap":
                proof = self.ownership_proof()
                cleanup.update(proof)
                errors.update(proof["errors"])
        except Exception as error:
            self.record_observation_error(error, "closeout:cluster-cleanup")
            errors["cluster_cleanup"] = str(error)
            cleanup = {}
        verified = not errors and cleanup.get("status") == "PASS"
        write(
            driver.evidence / "cleanup.json",
            {
                **cleanup,
                "status": "PASS" if verified else "FAIL",
                "errors": errors,
                "diagnostics_gap": "; ".join(diagnostic_errors) or None,
            },
        )
        return verified


def freeze(job: Job, cleaned: bool) -> None:
    arm = job.arm_rows
    if job.kind == "qualification":
        arm = job.seed_rows
    write(
        job.out / "job.json",
        {
            "campaign": job.args.campaign,
            "head": job.head,
            "kind": job.kind,
            "job": job.args.job,
            "attempt": 1,
            "arms": arm,
            "cleanup_verified": cleaned,
            "elapsed_seconds": max(1, int(time.monotonic() - job.started)),
        },
    )
    record_equalities(job.out)
    job.run([str(job.binary), "seal", str(job.out)], out=job.scratch / "index.json")
    shutil.copyfile(job.scratch / "index.json", job.out / "index.json")
    digest = sha(job.out / "index.json")
    outcome = verify(job.binary, job.out, digest, job=job)
    write(job.args.output.parent / "verdict.json", outcome)
    if job.kind == "qualification":
        write(
            job.args.output.parent / "qualification.json",
            {
                "head": job.head,
                "campaign": job.args.campaign,
                "status": "PASS",
                "attempt": 1,
                "runtime_reference": job.driver.images["runtime"],
                "index_sha256": digest,
                "comparable_stage_seconds": job.observed,
            },
        )


def verify(
    binary: Path, bundle: Path, digest: str, *, retained: bool = False, job: Job | None = None
) -> dict[str, Any]:
    invoke = job.run if job is not None else run
    result: dict[str, Any] = json.loads(
        invoke([str(binary), "replay", str(bundle), digest], timeout=180)
    )
    for row in result["workflow_drain"]:
        require(
            replay_episode(bundle / row["checked_episode_path"], row["mode"], bundle) == row,
            "independent J2 replay differs from retained workflow result",
        )
    if retained:
        require(
            (bundle.parent / "verdict.json").read_bytes() == json_bytes(result),
            "replayed J9a verdict differs from retained verdict",
        )
    return result


def redact(job: Job) -> bool:
    patterns = credential_patterns(job.driver)
    if not patterns:
        return False
    overlap = max(map(len, patterns))
    redacted = []
    for path in job.out.rglob("*"):
        if not path.is_file() or path.is_symlink():
            continue
        leaked = False
        tail = b""
        with path.open("rb") as stream:
            while chunk := stream.read(1 << 20):
                combined = tail + chunk
                if any(raw in combined for raw in patterns):
                    leaked = True
                    break
                tail = combined[-overlap:]
        if leaked:
            # Withhold the entire tainted member so transformed data cannot
            # accidentally become a passing evidence witness.
            path.unlink()
            redacted.append(path.relative_to(job.out).as_posix())
    if redacted:
        write(
            job.out / "redaction.json",
            {"withheld": sorted(redacted), "reason": "private credential"},
        )
    return bool(redacted)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--kind", choices=CAP, required=True)
    parser.add_argument("--job", type=int, default=0)
    parser.add_argument("--campaign", required=True)
    parser.add_argument("--reviewed-head", required=True)
    parser.add_argument("--j2-source", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--scratch", type=Path, required=True)
    parser.add_argument("--qualification", type=Path)
    parser.add_argument("--qualification-sha")
    args = parser.parse_args()
    args.output.mkdir(parents=True)
    args.scratch.mkdir(parents=True)
    job = Job(args)
    failure = None
    try:
        job.head = admission(args)
        job.perform()
    except Exception as error:
        failure = error
        job.record_observation_error(error, "main")
    try:
        cleaned = job.closeout()
    except Exception as error:
        cleaned = False
        job.record_observation_error(error, "closeout")
        if failure is None:
            failure = error
    if failure is None and not cleaned:
        failure = RuntimeError("J9A_CLEANUP_UNVERIFIED")
        job.record_observation_error(failure, "closeout")
    classification = job.record_stop(failure) if failure is not None else {}
    tainted = redact(job)
    status = "PASS" if failure is None and cleaned and not tainted else "STOPPED"
    write(
        job.out / "status.json",
        {
            "status": "INVALID" if classification else status,
            "stage": job.stage,
            "unperformed": job.pending,
            "cleanup_verified": cleaned,
            **classification,
        },
    )
    if status != "PASS":
        return 1
    try:
        freeze(job, cleaned)
    except Exception as error:
        job.stage = "replay"
        job.record_observation_error(error, "main")
        job.record_stop(error)
        for metadata in (
            job.out / "equalities.json",
            job.out / "index.json",
            job.out.parent / "verdict.json",
            job.out.parent / "qualification.json",
        ):
            metadata.unlink(missing_ok=True)
        write(
            job.out / "status.json",
            {
                "status": "INVALID",
                "stage": "replay",
                "type": type(error).__name__,
                "detail": str(error)[:500],
                "cleanup_verified": cleaned,
            },
        )
        redact(job)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
