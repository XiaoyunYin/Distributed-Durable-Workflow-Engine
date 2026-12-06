"""Job-owned kind node, sibling fixtures and the read-only termination observer."""

import base64
import contextlib
import hashlib
import hmac
import ipaddress
import json
import os
import re
import secrets
import shlex
import ssl
import subprocess
import threading
import time
import traceback
import urllib.request
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, quote, urlsplit

from dur053_k3 import TRANSIENT_PULL_ERROR, configure_calico, lock_addon_images
from j6_checker import build as build_checker
from j6_overlay import CHECKER, CONSUMERS, FIXTURE, ROLE, ROOT, STATE, encode, image_digest, sha
from j6_plan import (
    DIAGNOSTIC_FIELD_CHARS,
    DIAGNOSTICS_SCHEMA,
    PLATFORM_MANIFESTS,
    REGISTRY,
    RESTART_MESSAGE_CHARS,
    RESTART_NAME_CHARS,
    RESTART_ROWS,
    RESTARTS_SCHEMA,
    build_registration,
    built_images,
    git,
    has_git,
    require,
    stage_context,
)

LOCK = json.loads(FIXTURE.read_bytes())
TOPICS = ("durable-agent.tasks.v1", "durable-agent.events.v1")
KAFKA_CONFIG = {
    "retention.ms": "86400000",
    "retention.bytes": "-1",
    "cleanup.policy": "delete",
    "max.message.bytes": "1048576",
}
REGISTRY_DIR = "/etc/containerd/certs.d"
MANIFEST_ACCEPT = ", ".join(
    (
        *sorted(PLATFORM_MANIFESTS),
        "application/vnd.oci.image.index.v1+json",
        "application/vnd.docker.distribution.manifest.list.v2+json",
    )
)
RESOURCES = {"postgres": {"cpu": "1", "memory": "1Gi"}, "kafka": {"cpu": "1", "memory": "2Gi"}}


# Failures must be diagnosable from the retained packet and the job log alone, and
# must never carry a credential into either. This repository and its Actions logs
# are public, so redaction does not trust a command to echo a secret in the form
# it was generated in: every representation of a registered value (raw, base64,
# base64url, hex and percent-encoded, as it appears in a DSN, a Kubernetes
# Secret's `data` or a log line) is masked whole, any run of eight or more
# characters of any representation is masked even when a stream was cut inside
# the value, and credential-looking assignments, URL credentials and bearer
# tokens are masked by shape. Sensitive probes publish allowlisted fields only.
TAIL_BYTES = 2000
ARGS_CHARS = 1500
STOP_CHARS = 8000
SECRET_NAME = re.compile(r"PASSWORD|TOKEN|SECRET|KEY", re.IGNORECASE)
ASSIGNMENT = re.compile(r"^(-{0,2}[A-Za-z0-9_.-]+)=", re.DOTALL)
REDACTED = "<redacted>"
FRAGMENT = 8
FRAGMENT_END = 2
MAX_GRAMMED = 4096
URL_CREDENTIAL = re.compile(r"(?i)(\b[a-z][a-z0-9+.-]*://[^/\s:@]*:)[^@\s/]+(@)")
BEARER = re.compile(r"(?i)(\bbearer\s+)[A-Za-z0-9._~+/=-]{8,}")
NAMED_VALUE = re.compile(
    r"(?i)((?:password|passwd|pwd|secret|token|api[_-]?key|dsn|credential|authorization)"
    r"[\w.-]*[\"']?\s*[:=]\s*[\"']?)(?!<redacted>)[^\s\"',;&]+"
)
SENSITIVE_LINE = re.compile(
    r"(?i)password|passwd|\bdsn\b|token|secret|credential|bearer|authorization|api[_-]?key"
)
WITHHELD = "[line withheld: credential-like content]"
SECRETS = set()
GRAMS = set()
DIAGNOSTIC_TIMEOUT = 15
DIAGNOSTIC_BUDGET = 90
DIAGNOSTIC_STDOUT_BYTES = 16000
# A diagnostic child is read for at most this many bytes, and the last
# DIAGNOSTIC_STDOUT_BYTES (plus a redaction margin) are kept; past it the child
# is killed. Memory stays bounded however noisy the child is.
DIAGNOSTIC_READ_LIMIT = 1 << 20
CAPTURE_MARGIN = 4096
READ_CHUNK = 1 << 16
# Teardown commands are short; a hung one must not eat the cleanup reserve.
TEARDOWN_LIST_SECONDS = 10
TEARDOWN_REMOVE_SECONDS = 30
KIND_DELETE_SECONDS = 120
# Add-on images are pulled through CRI so that the kubelet (imagePullPolicy Never)
# finds them: a `ctr` pull stores the name but does not register it in the CRI image store.
ADDON_PULL_SECONDS = 180
ADDON_PULL_BACKOFF = (5, 15, None)
READINESS_SECONDS = 90
# The `kind` Docker network is created by J6 with an explicit subnet: Docker accepts
# `docker run --ip` only on a network whose subnet was configured by the user, and the
# network that `kind create cluster` makes has none. The broker needs its static address
# (certificate SAN, witness egress rule, advertised listeners). The first candidate that
# overlaps no existing Docker network is used, so the choice is deterministic.
KIND_SUBNETS = (
    *(f"172.{n}.0.0/16" for n in range(18, 32)),
    *(f"10.{n}.0.0/16" for n in range(200, 208)),
)
KIND_MTU = 1500
KIND_NETWORK_SECONDS = 30
READINESS_SUCCESSES = 2
CRI_REGISTRATION_SECONDS = 30


class StopRequested(Exception):
    """A runner or deadline stop. Nothing that swallows exceptions may swallow this.

    `diagnose` is true for the work deadline (the failure it causes is worth its
    evidence) and false for a signal (a cancelled job must stop at once).
    """

    def __init__(self, message, diagnose=False):
        super().__init__(message)
        self.diagnose = diagnose


def forms(value):
    """Every representation of a secret that a log, a DSN or a Kubernetes Secret may show."""
    data = value if isinstance(value, bytes) else str(value).encode()
    text = data.decode("utf-8", "replace")
    out = {text, data.hex(), quote(text, safe="")}
    for encoder in (base64.b64encode, base64.urlsafe_b64encode):
        encoded = encoder(data).decode()
        out.update({encoded, encoded.rstrip("=")})
    return {f for f in out if len(f) >= FRAGMENT}


def register_secret(value):
    """Mask every representation of this value in every later error, diagnostic and packet."""
    if len(value) >= FRAGMENT:
        for form in forms(value):
            SECRETS.add(form)
            if len(form) <= MAX_GRAMMED:
                GRAMS.update(form[i : i + FRAGMENT] for i in range(len(form) - FRAGMENT + 1))
    return value


def redact(text):
    """Whole registered representations only: safe on any packet text (no false positives)."""
    for secret in sorted(SECRETS, key=len, reverse=True):
        text = text.replace(secret, REDACTED)
    return text


def mask_fragments(text):
    """Mask every run of `FRAGMENT` or more characters of any registered representation."""
    if not GRAMS or len(text) < FRAGMENT:
        return text
    hits = [i for i in range(len(text) - FRAGMENT + 1) if text[i : i + FRAGMENT] in GRAMS]
    if not hits:
        return text
    out, last, stop = [], 0, -1
    start = None
    for i in hits:
        if start is not None and i > stop:
            out.append(text[last:start] + REDACTED)
            last, start = stop, None
        if start is None:
            start = i
        stop = i + FRAGMENT
    out.append(text[last:start] + REDACTED)
    out.append(text[stop:])
    return "".join(out)


def trim_fragments(text, *, start=False, end=False):
    """Drop a registered value's cut-off prefix or suffix of fewer than `FRAGMENT` characters.

    A stream cut by a timeout, a kill or a retention window can end (or begin)
    inside a secret, leaving a piece too short for `mask_fragments` to see.
    """
    if not SECRETS:
        return text
    sizes = range(FRAGMENT - 1, FRAGMENT_END - 1, -1)
    if end:
        for size in sizes:
            if len(text) >= size and any(f.startswith(text[-size:]) for f in SECRETS):
                text = text[:-size]
                break
    if start:
        for size in sizes:
            if len(text) >= size and any(text.startswith(f[-size:]) for f in SECRETS):
                text = text[size:]
                break
    return text


def scrub(text, *, start=False, end=False):
    """Text from a child or an exception: no registered value, fragment or credential shape."""
    text = mask_fragments(redact(trim_fragments(str(text), start=start, end=end)))
    text = URL_CREDENTIAL.sub(r"\1" + REDACTED + r"\2", text)
    text = BEARER.sub(r"\1" + REDACTED, text)
    return NAMED_VALUE.sub(r"\1" + REDACTED, text)


def withhold(text):
    """Allowlist-style line filter: a credential-looking line is replaced, not published."""
    return "\n".join(WITHHELD if SENSITIVE_LINE.search(line) else line for line in text.split("\n"))


def redact_tree(value):
    """The same value with every registered representation masked in every string."""
    if isinstance(value, str):
        return redact(value)
    if isinstance(value, dict):
        return {redact(k) if isinstance(k, str) else k: redact_tree(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [redact_tree(item) for item in value]
    return value


def redact_arg(arg):
    arg = str(arg)
    named = ASSIGNMENT.match(arg)
    if named and SECRET_NAME.search(named.group(1)):
        arg = named.group(0) + REDACTED
    elif arg.startswith("pass:"):
        arg = "pass:" + REDACTED
    return scrub(arg)


def describe(args):
    """The full argument list, redacted and bounded."""
    text = shlex.join(redact_arg(arg) for arg in args)
    if len(text) <= ARGS_CHARS:
        return text
    return f"{text[:ARGS_CHARS]}...[{len(text) - ARGS_CHARS} chars omitted]"


def tail(raw, limit=TAIL_BYTES, *, cut=False, dropped=0):
    """The last `limit` bytes of scrubbed output (scrubbing runs before the cut).

    `cut` marks a stream that did not end on its own (timeout, kill, size cap), so
    it may end inside a secret; `dropped` counts bytes lost before `raw`.
    """
    if raw is None:
        return ""
    text = raw.decode("utf-8", "replace") if isinstance(raw, bytes) else raw
    text = scrub(text, start=bool(dropped), end=cut)
    data = text.rstrip("\n").encode("utf-8")
    if len(data) <= limit and not dropped:
        return data.decode("utf-8", "replace")
    omitted = f"[{len(data) - min(limit, len(data)) + dropped} earlier bytes omitted]\n"
    return omitted + data[-limit:].decode("utf-8", "replace")


def bounded(text, limit=STOP_CHARS):
    text = scrub(text)
    return text if len(text) <= limit else f"{text[:limit]}...[{len(text) - limit} chars omitted]"


UNEXPECTED_MESSAGE_CHARS = 1000


def deliberate_stop(error):
    """A stop the job raises on purpose, whose own text already says what happened."""
    if isinstance(error, (InterruptedError, StopRequested, subprocess.TimeoutExpired)):
        return True
    return isinstance(error, ValueError) and (
        type(error) is ValueError or type(error).__module__.startswith("j6_")
    )


def innermost_frame(error):
    """`file:line in function` of the innermost repository frame of a raised exception."""
    for frame in reversed(traceback.extract_tb(error.__traceback__)):
        try:
            where = Path(frame.filename).resolve().relative_to(ROOT)
        except ValueError:
            continue
        return f"{where.as_posix()}:{frame.lineno} in {frame.name}"
    return "no repository frame" if error.__traceback__ else "no traceback"


def stop_text(error):
    """The stop reason for a job failure: one scrubbed, bounded first line for any bug.

    A deliberate J6 stop keeps its own text. Anything else (a `KeyError` from a field a
    pod does not carry yet, say) would print only its message, so it names its type and
    the innermost repository frame, e.g. `KeyError 'containerID' at scripts/x.py:41 in f`.
    """
    if deliberate_stop(error):
        return bounded(error)
    message = clip(" ".join(str(error).split()), UNEXPECTED_MESSAGE_CHARS)
    name = type(error).__name__
    head = f"{name} {message}" if message else name
    return bounded(f"{head} at {innermost_frame(error)}")


def command_text(what, args_text, stdout, stderr):
    return (
        f"{what}: {args_text}\nstderr (last {TAIL_BYTES} bytes):\n{stderr}\n"
        f"stdout (last {TAIL_BYTES} bytes):\n{stdout}"
    )


class CommandError(ValueError):
    """A command that exited non-zero, with its redacted arguments and output tails."""

    def __init__(self, args_text, returncode, stdout, stderr):
        super().__init__(
            command_text(f"J6 command failed ({returncode})", args_text, stdout, stderr)
        )
        self.returncode = returncode
        self.args_text, self.stdout_tail, self.stderr_tail = args_text, stdout, stderr


class CommandTimeout(subprocess.TimeoutExpired):
    """A timed-out command. `str()` never repeats the raw argument list."""

    def __init__(self, args_text, timeout, stdout, stderr):
        super().__init__(args_text, timeout, output=stdout, stderr=stderr)

    def __str__(self):
        return command_text(
            f"J6 command timed out after {self.timeout:g} s", self.cmd, self.output, self.stderr
        )


def command(*args, data=None, timeout=30, env=None, cwd=None):
    try:
        result = subprocess.run(
            args, input=data, capture_output=True, timeout=timeout, env=env, cwd=cwd
        )
    except subprocess.TimeoutExpired as err:
        # The original exception holds the raw argument list: do not chain it. A
        # timed-out stream may end inside a secret, so its tail is trimmed.
        raise CommandTimeout(
            describe(args), timeout, tail(err.stdout, cut=True), tail(err.stderr, cut=True)
        ) from None
    if result.returncode:
        raise CommandError(
            describe(args), result.returncode, tail(result.stdout), tail(result.stderr)
        )
    return result.stdout


class Captured:
    """The retained tail of a child's output, with what was dropped and why it stopped."""

    def __init__(self, returncode, stdout=b"", stderr=b"", *, dropped=(0, 0), reason=None):
        self.returncode = returncode
        self.stdout, self.stderr = stdout, stderr
        self.dropped = dropped
        self.reason = reason


def read_capped(stream, keep, limit, state, slot):
    """Read a pipe in chunks, keeping only the last `keep` bytes and counting the rest."""
    buffer = bytearray()
    dropped = 0
    try:
        while chunk := stream.read(READ_CHUNK):
            buffer += chunk
            if len(buffer) > 2 * keep:
                dropped += len(buffer) - keep
                del buffer[:-keep]
            with state["lock"]:
                state["total"] += len(chunk)
                if state["total"] > limit:
                    state["over"] = True
            if state["over"]:
                break
    except (OSError, ValueError):
        pass
    if len(buffer) > keep:
        dropped += len(buffer) - keep
        del buffer[:-keep]
    state[slot] = (bytes(buffer), dropped)


def run_capped(args, *, timeout, merge, out_bytes, err_bytes, limit=DIAGNOSTIC_READ_LIMIT):
    """Run a child with its stdin closed, bounded in time and in bytes read *during* capture.

    At most `limit` bytes are read; past it, or past `timeout`, the child is
    killed and its pipes are closed. Only the last `out_bytes` (`err_bytes`) plus
    a redaction margin are ever held in memory.
    """
    proc = subprocess.Popen(
        args,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT if merge else subprocess.PIPE,
    )
    state = {"lock": threading.Lock(), "total": 0, "over": False}
    pipes = [(proc.stdout, out_bytes + CAPTURE_MARGIN, "out")]
    if not merge:
        pipes.append((proc.stderr, err_bytes + CAPTURE_MARGIN, "err"))
    threads = [
        threading.Thread(target=read_capped, args=(s, keep, limit, state, slot), daemon=True)
        for s, keep, slot in pipes
    ]
    for thread in threads:
        thread.start()
    reason = None
    deadline = time.monotonic() + timeout
    try:
        while proc.poll() is None:
            if state["over"]:
                reason = f"output over {limit} bytes: killed"
                break
            if time.monotonic() >= deadline:
                reason = f"timed out after {timeout:g} s"
                break
            time.sleep(0.02)
    finally:
        # A stop signal raised here, or any exit above, never leaves a running child.
        if proc.poll() is None:
            proc.kill()
        with contextlib.suppress(subprocess.TimeoutExpired, OSError):
            proc.wait(timeout=5)
        for thread in threads:
            thread.join(timeout=2)
        for stream, _keep, _slot in pipes:
            with contextlib.suppress(OSError, ValueError):
                stream.close()
    if reason is None and state["over"]:
        reason = f"output over {limit} bytes: killed"
    out, out_dropped = state.get("out", (b"", 0))
    err, err_dropped = state.get("err", (b"", 0))
    return Captured(
        None if reason else proc.returncode,
        out,
        err,
        dropped=(out_dropped, err_dropped),
        reason=reason,
    )


def registry_fetch(name, kind, digest):
    """One manifest or blob exactly as the job-local registry serves it."""
    request = urllib.request.Request(
        f"http://127.0.0.1:5001/v2/{name}/{kind}/{digest}", headers={"Accept": MANIFEST_ACCEPT}
    )
    with urllib.request.urlopen(request, timeout=30) as response:
        return response.read(), response.headers.get_content_type()


def platform_manifest(fetch, ref):
    """Require that a pushed reference addresses one linux/amd64 image manifest, not an index."""
    repo, digest = ref.split("@")
    name = repo.split("/", 1)[1]
    raw, media_type = fetch(name, "manifests", digest)
    require(
        "sha256:" + hashlib.sha256(raw).hexdigest() == digest,
        "J6 registry manifest differs from its digest reference",
    )
    manifest = json.loads(raw)
    require(
        media_type in PLATFORM_MANIFESTS
        and manifest.get("mediaType", media_type) == media_type
        and "manifests" not in manifest
        and isinstance(manifest.get("config"), dict)
        and bool(manifest.get("layers")),
        "J6 registry manifest is not a single-platform image manifest",
    )
    config_digest = manifest["config"]["digest"]
    config_raw, _ = fetch(name, "blobs", config_digest)
    require(
        "sha256:" + hashlib.sha256(config_raw).hexdigest() == config_digest,
        "J6 registry image config differs from its digest",
    )
    config = json.loads(config_raw)
    require(
        config.get("os") == "linux" and config.get("architecture") == "amd64",
        "J6 built image is not linux/amd64",
    )
    return {
        "media_type": media_type,
        "manifest_sha256": digest,
        "config_digest": config_digest,
        "layers": len(manifest["layers"]),
        "os": config["os"],
        "architecture": config["architecture"],
    }


WAIT_LAST_CHARS = 1_500


def expired_wait(label, last):
    """The failure of a wait that ran out: its name and, if known, its last observation."""
    text = "J6 bounded wait expired"
    if label:
        text += f": {clip(label, 128)}"
    if last is not None:
        try:
            observed = clip(str(last()), WAIT_LAST_CHARS)
        except Exception as err:
            observed = clip(f"unavailable ({type(err).__name__})", 128)
        if observed:
            text += f"; last observation: {observed}"
    return ValueError(text)


def wait_for(fn, end, *, interval=0.2, label=None, last=None):
    """Poll `fn` until it is truthy. An expired wait names itself and reports `last()`."""
    while True:
        if time.monotonic() >= end:
            raise expired_wait(label, last)
        result = fn()
        if result:
            if time.monotonic() > end:
                raise expired_wait(label, last)
            return result
        remaining = end - time.monotonic()
        if remaining <= 0:
            raise expired_wait(label, last)
        time.sleep(min(interval, remaining))


def download(entry, path):
    with urllib.request.urlopen(entry["url"], timeout=60) as data:
        raw = data.read()
    require(sha(raw) == entry["sha256"], f"J6 tool digest mismatch: {path.name}")
    path.write_bytes(raw)
    path.chmod(0o755)


def tls_files(directory, ip):
    directory.mkdir(mode=0o700)
    command(
        "openssl",
        "req",
        "-x509",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-keyout",
        str(directory / "key.pem"),
        "-out",
        str(directory / "cert.pem"),
        "-days",
        "1",
        "-subj",
        "/CN=J6 fixture",
        "-addext",
        f"subjectAltName=IP:{ip}",
    )
    return directory


FINISHED_AT = re.compile(
    r"(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})(?:\.(\d{1,9}))?(Z|[+-]\d{2}:\d{2})"
)


def finished_ns(value):
    """Nanoseconds since the epoch of a CRI `finishedAt`, or 0 for the zero time.

    `crictl inspect` prints RFC 3339 text (the CRI field is nanoseconds, which crictl
    reformats); an integer or digit string is accepted too. Anything else raises.
    """
    if isinstance(value, int) and not isinstance(value, bool):
        return max(value, 0)
    text = str(value)
    if re.fullmatch(r"\d{1,19}", text):
        return int(text)
    match = FINISHED_AT.fullmatch(text)
    if match is None:
        raise ValueError(f"unrecognised finishedAt {clip(text, 40)!r}")
    year, month, day, hour, minute, second = (int(match[i]) for i in range(1, 7))
    zone = match[8]
    offset = timedelta(0)
    if zone != "Z":
        offset = timedelta(hours=int(zone[1:3]), minutes=int(zone[4:6]))
        offset = offset if zone[0] == "+" else -offset
    moment = datetime(year, month, day, hour, minute, second, tzinfo=timezone(offset))
    seconds = int(moment.timestamp())
    if seconds <= 0:
        return 0
    return seconds * 10**9 + int((match[7] or "").ljust(9, "0"))


class Terminations:
    def __init__(self, cluster, gateway):
        self.cluster = cluster
        self.token = register_secret(secrets.token_hex(32))
        self.tls = tls_files(cluster.scratch / "node-tls", gateway)
        self.known = {}
        self.reasons = {}
        self.recorded = {}
        self.lock = threading.Lock()
        source = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_args):
                pass

            def do_GET(self):
                query = urlsplit(self.path)
                if query.path != "/termination" or not hmac.compare_digest(
                    self.headers.get("Authorization", ""), "Bearer " + source.token
                ):
                    self.send_error(403)
                    return
                values = parse_qs(query.query)
                uid = values.get("pod_uid", [""])[0]
                cid = values.get("container_id", [""])[0]
                result = source.read(uid, cid)
                if not result:
                    self.send_error(404)
                    return
                body = encode(result)
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        self.server = ThreadingHTTPServer((gateway, 0), Handler)
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(self.tls / "cert.pem", self.tls / "key.pem")
        self.server.socket = context.wrap_socket(self.server.socket, server_side=True)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.url = f"https://{gateway}:{self.server.server_port}/termination"

    def follow(self, pods):
        with self.lock:
            self.known = dict.fromkeys(pod_ids(pods))
            self.reasons = {}
            self.recorded = {}

    def record(self, uid, cid):
        """Inspect a container right after its kill, before its pod is deleted (R569).

        A receipt is cached, so `/termination` answers from the cache once the
        kubelet has removed the container; otherwise the reason is kept as the
        pre-deletion reason. It never raises.
        """
        receipt = self.read(uid, cid)
        with self.lock:
            if (uid, cid) in self.known:
                self.recorded[(uid, cid)] = self.reasons.get((uid, cid), "")
        return receipt

    def reason(self, uid, cid):
        """Why the last lookup of a followed container gave no receipt (empty if it did).

        A different reason from the pre-deletion inspection is named too.
        """
        with self.lock:
            last = self.reasons.get((uid, cid), "")
            first = getattr(self, "recorded", {}).get((uid, cid), "")
        if first and first != last:
            return f"before deletion: {first}; last: {last}"
        return last

    def read(self, uid, cid):
        identity = (uid, cid)
        with self.lock:
            if identity not in self.known or not re.fullmatch(r"containerd://[a-f0-9]{64}", cid):
                return None
            if self.known[identity] is not None:
                return self.known[identity]
        try:
            receipt, reason = self.inspect(uid, cid)
        except Exception as err:
            # Whatever the node or crictl returned, the lookup answers "no proof yet" and
            # keeps the reason; an exception here would drop the connection unexplained.
            receipt, reason = None, f"{type(err).__name__}: {err}"
        with self.lock:
            if identity in self.known:
                self.known[identity] = receipt
                self.reasons[identity] = "" if receipt else clip(reason, RESTART_MESSAGE_CHARS)
        return receipt

    def inspect(self, uid, cid):
        status = json.loads(
            self.cluster.node_exec("crictl", "inspect", cid.split("//")[1], timeout=2)
        )["status"]
        checks = (
            (status["id"] == cid.split("//")[1], "container id differs"),
            (status["labels"]["io.kubernetes.pod.uid"] == uid, "pod uid label differs"),
            (status["metadata"]["name"] == "consumer", "container is not the consumer"),
            (status["state"] == "CONTAINER_EXITED", f"state is {clip(status['state'], 64)}"),
        )
        for held, reason in checks:
            if not held:
                return None, reason
        finished = finished_ns(status["finishedAt"])
        if not finished:
            return None, "finishedAt is the zero time"
        code = status.get("exitCode")
        if not isinstance(code, int) or isinstance(code, bool):
            return None, "exitCode is absent or not an integer"
        from j2_schedule import timestamp

        return {
            "pod_uid": uid,
            "container_id": cid,
            "finished_at": timestamp(finished),
            "exit_code": code,
        }, ""

    def close(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join()


def probe(name, args, deadline, merge, *, filtered=True):
    """One diagnostic command with a timeout and an output cap. It never raises.

    The one exception is a stop: a runner or deadline stop that lands while a
    probe runs ends the probing at once (the child is killed first). Output is
    line-filtered unless `filtered` is false, for a caller that parses it and then
    allowlists, scrubs and filters each field it keeps.
    """
    keep = withhold if filtered else (lambda text: text)
    row = {"name": name, "args": describe(args)}
    remaining = deadline - time.monotonic()
    if remaining <= 1:
        row["error"] = "skipped: diagnostics budget exhausted"
        return row
    try:
        got = run_capped(
            args,
            timeout=min(DIAGNOSTIC_TIMEOUT, remaining),
            merge=merge,
            out_bytes=DIAGNOSTIC_STDOUT_BYTES,
            err_bytes=TAIL_BYTES,
        )
        cut = got.reason is not None
        if got.returncode is not None:
            row["returncode"] = got.returncode
        if cut:
            row["error"] = got.reason
        # Output that could carry a credential is replaced line by line, never published raw.
        row["stdout"] = keep(
            tail(got.stdout, DIAGNOSTIC_STDOUT_BYTES, cut=cut, dropped=got.dropped[0])
        )
        row["stderr"] = keep(tail(got.stderr, cut=cut, dropped=got.dropped[1]))
        if any(got.dropped):
            row["dropped_bytes"] = sum(got.dropped)
    except (InterruptedError, StopRequested):
        raise
    except Exception as err:
        row["error"] = bounded(f"{type(err).__name__}: {err}", 500)
    return row


def render_diagnostics(diagnostics, limit=DIAGNOSTIC_FIELD_CHARS):
    """The same evidence as plain text for the job log, bounded per command."""
    lines = [f"J6 setup diagnostics ({diagnostics['error_type']}):"]
    for row in diagnostics.get("steps", []):
        lines.append(f"  step {row['step']}: {row['status']} {row['seconds']} s")
    for row in diagnostics["commands"]:
        lines.append(f"--- {row['name']}: {row['args']}")
        for field in ("error", "stdout", "stderr"):
            if row.get(field):
                lines.append(row[field][-limit:])
    if "diagnostics_error" in diagnostics:
        lines.append(diagnostics["diagnostics_error"])
    return redact("\n".join(lines))


# A pod that restarted, or is not Ready, when a run stops: its last termination and the
# tail of its previous container's log are what explain the restart, and they are gone
# once the cluster is torn down. Every field is allowlisted, scrubbed and bounded.
RESTART_BUDGET = 45
RESTART_LOG_LINES = 200
RESTART_SHORT_CHARS = 128
RESTART_TIME_CHARS = 64
RESTART_SUMMARY_ROWS = 4
RESTART_SUMMARY_CHARS = 400
KUBE_NAME = re.compile(r"[a-z0-9]([-a-z0-9.]{0,251}[a-z0-9])?")
POD_LISTING = (
    r'{range .items[*]}{.metadata.name}{"\t"}{.status.phase}{"\t"}'
    r'{.status.containerStatuses[*].ready}{"\t"}{.status.containerStatuses[*].restartCount}'
    r'{"\n"}{end}'
)


def pod_id(p):
    """`(pod uid, container ID)`, or None while the container has not started.

    The API omits `containerID` for a container still being created (ContainerCreating),
    so a status without one, or an empty one, means "not started yet", not a bug.
    """
    statuses = (p.get("status") or {}).get("containerStatuses") or []
    container = statuses[0].get("containerID") if statuses else None
    return (p["metadata"]["uid"], container) if container else None


def pod_ids(pods):
    """The identities of the pods whose container has started."""
    return {identity for identity in map(pod_id, pods) if identity is not None}


class ContainerNotStarted(ValueError):
    """A step that needs a started container met one that has no container ID yet."""


def started_pod_id(p):
    identity = pod_id(p)
    if identity is None:
        name = p["metadata"].get("name", p["metadata"]["uid"])
        raise ContainerNotStarted(f"J6 container of pod {clip(name, 80)} has no container ID yet")
    return identity


def clip(value, limit):
    """Scrubbed text of at most `limit` characters; anything else is empty text."""
    return scrub(value)[:limit] if isinstance(value, str) else ""


def number(value):
    return value if isinstance(value, int) and not isinstance(value, bool) else None


def abnormal_pods(listing):
    """Pods that restarted or are not Ready, the restarted ones first, from the compact listing."""
    restarted, waiting = [], []
    for line in listing.splitlines():
        parts = line.split("\t")
        if (
            len(parts) != 4
            or not KUBE_NAME.fullmatch(parts[0])
            or len(parts[0]) > RESTART_NAME_CHARS
        ):
            continue
        name, phase, ready, counts = parts
        phase = clip(phase, RESTART_SHORT_CHARS)
        if any(count != "0" for count in counts.split()):
            restarted.append((name, phase))
        elif phase != "Running" or not ready or any(flag != "true" for flag in ready.split()):
            waiting.append((name, phase))
    return [*restarted, *waiting]


def container_rows(pod, phase, status):
    """One allowlisted row per container from a probe of `.status.containerStatuses`."""
    try:
        statuses = json.loads(status.get("stdout", ""))
        require(isinstance(statuses, list), "container statuses are not a list")
    except ValueError:
        return [
            {
                "pod": pod,
                "container": "",
                "phase": phase,
                "ready": False,
                "restart_count": 0,
                "probe_error": clip(
                    status.get("error") or status.get("stderr") or "container statuses unreadable",
                    RESTART_MESSAGE_CHARS,
                ),
            }
        ]
    rows = []
    for item in statuses:
        if not isinstance(item, dict):
            continue
        name = item.get("name")
        count = number(item.get("restartCount"))
        state, last = item.get("state"), item.get("lastState")
        row = {
            "pod": pod,
            "container": name if isinstance(name, str) and KUBE_NAME.fullmatch(name) else "",
            "phase": phase,
            "ready": item.get("ready") is True,
            "restart_count": count if count is not None and 0 <= count <= 1_000_000 else 0,
        }
        waiting = state.get("waiting") if isinstance(state, dict) else None
        if isinstance(waiting, dict) and waiting.get("reason"):
            row["waiting_reason"] = clip(waiting["reason"], RESTART_SHORT_CHARS)
        terminated = last.get("terminated") if isinstance(last, dict) else None
        if isinstance(terminated, dict):
            row["terminated"] = {
                "reason": clip(terminated.get("reason"), RESTART_SHORT_CHARS),
                "exit_code": number(terminated.get("exitCode")),
                "message": withhold(clip(terminated.get("message"), RESTART_MESSAGE_CHARS)),
                "started_at": clip(terminated.get("startedAt"), RESTART_TIME_CHARS),
                "finished_at": clip(terminated.get("finishedAt"), RESTART_TIME_CHARS),
            }
        rows.append(row)
    return rows


def restart_summary(record):
    """One short line per restarted or not-Ready container for the stop text and the job log."""
    lines = []
    for row in record["pods"][:RESTART_SUMMARY_ROWS]:
        bits = [
            f"J6 pod {row['pod']} container {row['container'] or '?'}: phase {row['phase']}, "
            f"ready {str(row['ready']).lower()}, restarts {row['restart_count']}"
        ]
        last = row.get("terminated")
        if last:
            reason, code = last["reason"] or "unknown", last["exit_code"]
            bits.append(f"last terminated reason {reason}, exit code {code}")
        if row.get("waiting_reason"):
            bits.append(f"waiting {row['waiting_reason']}")
        written = [x for x in row.get("previous_log", "").splitlines() if x.strip()]
        if written:
            bits.append("last log line: " + clip(written[-1].strip(), 200))
        lines.append(clip("; ".join(bits), RESTART_SUMMARY_CHARS))
    if record.get("error"):
        lines.append(clip("J6 pod restart evidence: " + record["error"], RESTART_SUMMARY_CHARS))
    return lines


class Cluster:
    def __init__(self, scratch, run):
        self.scratch = scratch
        self.name = f"j6-{run}"
        self.node = self.name + "-control-plane"
        self.context = "kind-" + self.name
        self.kubeconfig = scratch / "kubeconfig"
        self.postgres = self.name + "-postgres"
        self.pg_volume = self.name + "-pgdata"
        self.kafka = self.name + "-kafka"
        self.registry = self.name + "-registry"
        self.registry_started = False
        self.state = scratch / "state"
        self.tools = scratch / "bin"
        self.password = register_secret(secrets.token_hex(24))
        self.db = "j6_arm"
        self.namespace = None
        self.node_reader = None
        self.forwarders = []
        self.bootstrap_started = False
        self.existing_kind_network = False
        self.kind_network_created = False
        self.kind_network = None
        self.broker_attempted = False
        self.images = {}
        self.setup_steps = []
        self.setup_diagnostics = None

    def k(self, *args, data=None, timeout=30):
        return command(
            str(self.tools / "kubectl"),
            "--kubeconfig",
            str(self.kubeconfig),
            "--context",
            self.context,
            *args,
            data=data,
            timeout=timeout,
        )

    def ns(self, *args, **kwargs):
        return self.k("-n", self.namespace, *args, **kwargs)

    def node_exec(self, *args, **kwargs):
        return command("docker", "exec", self.node, *args, **kwargs)

    def cid(self, name):
        return json.loads(command("docker", "inspect", name))[0]

    def address(self, name):
        return self.cid(name)["NetworkSettings"]["Networks"]["kind"]["IPAddress"]

    def build(self, head, recipe):
        """Build both application images from the committed bytes of the exact head.

        The Docker context is staged from the same Git blobs that the registered
        input hash covers (raw files only for a tree without `.git`), so what is
        hashed is what is built. Both arms later use these identical digests
        (EQ1). Nothing is published outside the job: the registry container is
        removed at teardown.
        """
        require(recipe == build_registration(), "J6 build recipe or input hash drift")
        if has_git():
            require(
                git("rev-parse", "HEAD").decode().strip() == head,
                "J6 checkout is not the reviewed head",
            )
        context = self.scratch / "context"
        context.mkdir()
        staged = stage_context(context)
        require(
            sha(encode(staged)) == recipe["inputs_sha256"],
            "J6 staged build context differs from the registered input hash",
        )
        self.registry_started = True
        command(
            "docker",
            "run",
            "-d",
            "--name",
            self.registry,
            "-p",
            "127.0.0.1:5001:5000",
            LOCK["registry"],
            timeout=180,
        )
        images, targets, manifests = {}, {}, {}
        for role, target in recipe["targets"].items():
            tag = f"{REGISTRY}/j6-{role}:candidate"
            command(
                "docker",
                "build",
                "--provenance=false",
                f"--platform={recipe['platform']}",
                "--build-arg",
                f"{recipe['revision_arg']}={head}",
                "--target",
                target,
                "-t",
                tag,
                "-f",
                recipe["dockerfile"],
                ".",
                timeout=900,
                cwd=context,
            )
            command("docker", "push", tag, timeout=180)
            refs = json.loads(
                command("docker", "inspect", "--format", "{{json .RepoDigests}}", tag)
            )
            require(len(refs) == 1 and "@sha256:" in refs[0], "J6 built image digest missing")
            images[role] = refs[0]
            manifests[role] = platform_manifest(registry_fetch, refs[0])
            targets[role] = {"target": target, "tag": tag, "ref": refs[0]}
        built_images(images)
        return images, {
            "recipe": recipe,
            "head": head,
            "tree": git("rev-parse", "HEAD^{tree}").decode().strip() if has_git() else None,
            "source": "git-blobs-at-head" if has_git() else "exported-files",
            "inputs": staged,
            "inputs_sha256": recipe["inputs_sha256"],
            "images": images,
            "targets": targets,
            "registry_manifests": manifests,
            "docker": json.loads(command("docker", "version", "--format", "{{json .}}")),
        }

    def prepare_tools(self):
        self.state.mkdir()
        self.tools.mkdir()
        for name in ("kind", "kubectl"):
            download(LOCK["tools"][name], self.tools / name)
        os.environ["PATH"] = str(self.tools) + os.pathsep + os.environ["PATH"]
        os.environ["KUBECONFIG"] = str(self.kubeconfig)

    def create_node(self):
        """Create the pinned single-node kind cluster and verify the node image digest."""
        config = json.loads((ROOT / "deploy/k8s/kind-cluster.yaml").read_bytes())
        config["nodes"][0]["extraMounts"] = [{"hostPath": str(self.state), "containerPath": STATE}]
        cfg = self.scratch / "kind.json"
        cfg.write_bytes(encode(config))
        self.existing_kind_network = (
            b"kind"
            in command(
                "docker", "network", "ls", "--format", "{{.Name}}", timeout=TEARDOWN_LIST_SECONDS
            ).splitlines()
        )
        self.bootstrap_started = True
        if not self.existing_kind_network:
            self.create_kind_network()
        command(
            str(self.tools / "kind"),
            "create",
            "cluster",
            "--name",
            self.name,
            "--kubeconfig",
            str(self.kubeconfig),
            "--config",
            str(cfg),
            "--image",
            LOCK["node"],
            "--wait",
            "0s",
            timeout=300,
        )
        node = self.cid(self.node)
        require(
            any(
                ref.endswith("@" + image_digest(LOCK["node"]))
                for ref in json.loads(command("docker", "image", "inspect", node["Image"]))[0][
                    "RepoDigests"
                ]
            ),
            "J6 kind node digest drift",
        )
        return config, node

    def create_kind_network(self):
        """Create the `kind` Docker network with an explicit IPv4 subnet and gateway.

        `kind create cluster` reuses a network of that name. The network it would create
        itself has no user-configured subnet, so Docker refuses `docker run --ip` on it
        (exit 125) and the broker could not take its static address. The subnet is the
        first of `KIND_SUBNETS` that overlaps no existing Docker network; the MTU is the
        default bridge's, else 1500. Teardown removes the network because J6 made it.
        """
        ids = command(
            "docker", "network", "ls", "--format", "{{.ID}}", timeout=TEARDOWN_LIST_SECONDS
        ).split()
        existing = (
            json.loads(
                command(
                    "docker",
                    "network",
                    "inspect",
                    *(item.decode() for item in ids),
                    timeout=KIND_NETWORK_SECONDS,
                )
            )
            if ids
            else []
        )
        used, mtu = [], KIND_MTU
        for item in existing:
            for entry in (item.get("IPAM") or {}).get("Config") or []:
                if entry.get("Subnet") and ":" not in entry["Subnet"]:
                    used.append(ipaddress.ip_network(entry["Subnet"], strict=False))
            if item.get("Name") == "bridge":
                mtu = int((item.get("Options") or {}).get("com.docker.network.driver.mtu") or mtu)
        require(576 <= mtu <= 9216, f"J6 kind network MTU is implausible: {mtu}")
        subnet = next(
            (
                net
                for net in map(ipaddress.ip_network, KIND_SUBNETS)
                if not any(net.overlaps(other) for other in used)
            ),
            None,
        )
        require(subnet is not None, "J6 found no free private /16 for the kind network")
        gateway = str(next(subnet.hosts()))
        self.kind_network = {
            "subnet": str(subnet),
            "gateway": gateway,
            "mtu": mtu,
            "occupied": sorted(str(net) for net in used),
        }
        # Set before the command: a create that times out may still have made the network.
        self.kind_network_created = True
        command(
            "docker",
            "network",
            "create",
            "-d",
            "bridge",
            "--subnet",
            str(subnet),
            "--gateway",
            gateway,
            "-o",
            "com.docker.network.bridge.enable_ip_masquerade=true",
            "-o",
            f"com.docker.network.driver.mtu={mtu}",
            "kind",
            timeout=KIND_NETWORK_SECONDS,
        )
        made = json.loads(
            command("docker", "network", "inspect", "kind", timeout=KIND_NETWORK_SECONDS)
        )[0]
        require(
            any(
                entry.get("Subnet") == str(subnet) and entry.get("Gateway") == gateway
                for entry in (made.get("IPAM") or {}).get("Config") or []
            ),
            "J6 kind network does not carry the requested subnet and gateway",
        )

    def pull_addon(self, image):
        """Pull one add-on image through CRI and confirm the kubelet will find it.

        `crictl pull` registers the digest in the CRI image store before it returns;
        a `ctr` pull stores the name only, so a pod with imagePullPolicy Never sat in
        ErrImageNeverPull. Transient registry errors are retried inside one bounded
        deadline, then `crictl inspecti` must find the image.
        """
        deadline = time.monotonic() + ADDON_PULL_SECONDS
        for delay in ADDON_PULL_BACKOFF:
            remaining = deadline - time.monotonic()
            require(remaining > 0, f"J6 add-on image pull deadline exceeded: {image}")
            try:
                self.node_exec("crictl", "pull", image, timeout=remaining)
                break
            except CommandError as err:
                transient = TRANSIENT_PULL_ERROR.search(err.stderr_tail + chr(10) + err.stdout_tail)
                if delay is None or not transient or deadline - time.monotonic() <= delay:
                    raise
                time.sleep(delay)
        self.node_exec("crictl", "inspecti", image, timeout=30)

    def cri_known(self, image):
        """Whether the CRI image store (what the kubelet reads) has the image."""
        try:
            self.node_exec("crictl", "inspecti", image, timeout=15)
            return True
        except (ValueError, subprocess.TimeoutExpired):
            return False

    def pull_images(self, images, head):
        """Pull the built references by digest into the node's `k8s.io` namespace."""
        built_images(images)
        # The job-local registry serves only the two built images, by digest.
        command("docker", "network", "connect", "kind", self.registry)
        local = f"http://{self.registry}:5000"
        hosts = REGISTRY_DIR + "/" + REGISTRY
        self.node_exec("mkdir", "-p", hosts)
        command(
            "docker",
            "exec",
            "-i",
            self.node,
            "sh",
            "-c",
            f"cat > {hosts}/hosts.toml",
            data=(
                f'server = "{local}"\n[host."{local}"]\n  capabilities = ["pull", "resolve"]\n'
            ).encode(),
        )
        for image in dict.fromkeys(images.values()):
            self.node_exec(
                "ctr",
                "-n",
                "k8s.io",
                "images",
                "pull",
                "--platform",
                "linux/amd64",
                "--hosts-dir",
                REGISTRY_DIR,
                image,
                timeout=180,
            )
        for image in dict.fromkeys(images.values()):
            # The CRI store learns of a ctr pull from an asynchronous event.
            try:
                wait_for(
                    lambda image=image: self.cri_known(image),
                    time.monotonic() + CRI_REGISTRATION_SECONDS,
                    interval=1,
                    label="CRI image registration",
                )
            except ValueError as err:
                raise ValueError(f"{err}: image is not in the CRI image store: {image}") from None
        for role, image in images.items():
            digest = image_digest(image)
            content = json.loads(self.node_exec("ctr", "-n", "k8s.io", "content", "get", digest))
            require(
                "config" in content, "J6 reviewed application images must be platform manifests"
            )
            cfg_data = json.loads(
                self.node_exec("ctr", "-n", "k8s.io", "content", "get", content["config"]["digest"])
            )
            require(
                cfg_data["config"]["Labels"]["org.opencontainers.image.revision"] == head,
                "J6 image source revision differs from the exact head",
            )
            self.images[role] = {"image": image, "manifest": content, "config": cfg_data}

    @contextlib.contextmanager
    def step(self, name):
        """Record one setup step with its outcome and wall time."""
        row = {"step": name}
        started = time.monotonic()
        try:
            yield
        except BaseException:
            row["status"] = "FAILED"
            raise
        else:
            row["status"] = "ok"
        finally:
            row["seconds"] = round(time.monotonic() - started, 1)
            self.setup_steps.append(row)

    def setup(self, images, head):
        import yaml

        built_images(images)
        self.setup_steps = []
        with self.step("tools"):
            self.prepare_tools()
        with self.step("checker"):
            build_checker(self.scratch / "checker", head)
            checker = json.loads(CHECKER.read_bytes())
            require(
                sha((self.scratch / "checker").read_bytes()) == checker["sha256"],
                "J6 checker digest drift",
            )
        try:
            self.bring_up(yaml, images, head)
        except Exception as err:
            # The cluster exists from here on. A cancellation (a runner signal) skips
            # the probes so that cleanup is not delayed; the work deadline and every
            # other failure keep bounded evidence. Nothing here can replace the
            # error being raised, except a stop that arrives while probing.
            if not (
                isinstance(err, InterruptedError)
                or (isinstance(err, StopRequested) and not err.diagnose)
            ):
                try:
                    self.setup_diagnostics = self.diagnose(err)
                except (InterruptedError, StopRequested) as stop:
                    self.setup_diagnostics["diagnostics_error"] = bounded(
                        f"probing stopped: {type(stop).__name__}: {stop}", 500
                    )
                    raise
                except Exception as inner:
                    self.setup_diagnostics = {
                        "schema": DIAGNOSTICS_SCHEMA,
                        "error": bounded(err),
                        "error_type": type(err).__name__,
                        "diagnostics_error": bounded(f"{type(inner).__name__}: {inner}", 500),
                        "steps": self.setup_steps,
                        "commands": [],
                    }
            raise

    def bring_up(self, yaml, images, head):
        with self.step("kind-node"):
            config, node = self.create_node()
        with self.step("addon-images"):
            manifest = self.scratch / "calico.yaml"
            addon = LOCK["addons"]["calico"]
            download(addon, manifest)
            docs = [obj for obj in yaml.safe_load_all(manifest.read_bytes()) if obj]
            addons = lock_addon_images(docs, addon["images"])
            configure_calico(docs, config)
            for image in sorted(addons):
                self.pull_addon(image)
        with self.step("image-pull"):
            self.pull_images(images, head)
        with self.step("calico-apply"):
            self.k(
                "apply", "-f", "-", data=encode({"apiVersion": "v1", "kind": "List", "items": docs})
            )
        with self.step("calico-rollout"):
            self.k(
                "rollout",
                "-n",
                "kube-system",
                "status",
                "daemonset/calico-node",
                "--timeout=240s",
                timeout=250,
            )
        with self.step("node-ready"):
            self.k("wait", "node", "--all", "--for=condition=Ready", "--timeout=120s", timeout=130)
        with self.step("sibling-images"):
            for role in ("postgres", "kafka"):
                command("docker", "pull", LOCK[role], timeout=180)
        gateway = node["NetworkSettings"]["Networks"]["kind"]["Gateway"]
        self.node_reader = Terminations(self, gateway)
        with self.step("postgres-start"):
            command(
                "docker",
                "run",
                "-d",
                "--pull",
                "never",
                "--name",
                self.postgres,
                "--network",
                "kind",
                "--cpus",
                "1",
                "--memory",
                "1g",
                "--memory-swap",
                "1g",
                "--mount",
                f"type=volume,source={self.pg_volume},target=/var/lib/postgresql",
                "-e",
                "POSTGRES_USER=durable",
                "-e",
                "POSTGRES_DB=postgres",
                "-e",
                "POSTGRES_PASSWORD=" + self.password,
                LOCK["postgres"],
                "-c",
                "max_connections=100",
                "-c",
                "shared_preload_libraries=pg_stat_statements",
            )

        last = {}
        streak = [0]

        def ready():
            try:
                # The official image first starts a temporary server that listens on the
                # Unix socket only (listen_addresses=''), runs initdb and the init
                # scripts, stops it and starts the real server. A socket query can pass on
                # the temporary server and the next command then lands in the restart gap,
                # so the real server must also accept TCP connections, which the temporary
                # one cannot.
                command(
                    "docker",
                    "exec",
                    self.postgres,
                    "pg_isready",
                    "-h",
                    "127.0.0.1",
                    "-p",
                    "5432",
                    "-U",
                    "durable",
                    "-d",
                    "postgres",
                    timeout=15,
                )
                passed = self.sql("SELECT 1;").strip() == "1"
            except (ValueError, subprocess.TimeoutExpired) as err:
                # Keep the newest (already scrubbed) reason for the stop and the diagnostics.
                last["error"] = bounded(err, TAIL_BYTES * 2)
                passed = False
            # Consecutive successes, one poll interval apart, so one lucky poll is not enough.
            streak[0] = streak[0] + 1 if passed else 0
            return streak[0] >= READINESS_SUCCESSES

        with self.step("postgres-ready"):
            try:
                wait_for(ready, time.monotonic() + READINESS_SECONDS, label="postgres-ready")
            except ValueError as err:
                if "error" not in last:
                    raise
                raise ValueError(
                    f"{err}; last PostgreSQL readiness error:{chr(10)}{last['error']}"
                ) from None
        self.pg_baseline = self.cid(self.postgres)["State"]["StartedAt"]

    def diagnose(self, error):
        """Bounded cluster evidence for a failed setup; every probe is bounded and non-fatal.

        Probes of objects that can hold credentials (pods, daemonsets, Secrets) publish
        allowlisted fields only (names, phases, counts, reasons), never `describe`
        output, which includes container environments and arguments. Logs pass a
        line filter. The record is stored as it grows, so a stop that ends the
        probing leaves what was gathered.
        """
        deadline = time.monotonic() + DIAGNOSTIC_BUDGET
        kubectl = [str(self.tools / "kubectl"), "--kubeconfig", str(self.kubeconfig)]
        kubectl += ["--context", self.context]
        system = [*kubectl, "-n", "kube-system"]
        node = ["docker", "exec", self.node]
        calico = ["-l", "k8s-app=calico-node"]
        pod_columns = ",".join(
            (
                "NAME:.metadata.name",
                "PHASE:.status.phase",
                "READY:.status.containerStatuses[*].ready",
                "RESTARTS:.status.containerStatuses[*].restartCount",
                "WAITING:.status.containerStatuses[*].state.waiting.reason",
                "TERMINATED:.status.containerStatuses[*].lastState.terminated.reason",
                "INIT-WAITING:.status.initContainerStatuses[*].state.waiting.reason",
                "INIT-EXIT:.status.initContainerStatuses[*].state.terminated.exitCode",
                "NODE:.spec.nodeName",
            )
        )
        event_columns = ",".join(
            (
                "LAST:.lastTimestamp",
                "NAMESPACE:.metadata.namespace",
                "TYPE:.type",
                "REASON:.reason",
                "OBJECT:.involvedObject.name",
                "COUNT:.count",
                "MESSAGE:.message",
            )
        )
        daemonset_status = "jsonpath={.status}"
        probes = (
            ("pods", [*kubectl, "get", "pods", "-A", "-o", "wide"], False),
            ("nodes", [*kubectl, "get", "nodes", "-o", "wide"], False),
            (
                "calico-daemonset",
                [*system, "get", "daemonset/calico-node", "-o", daemonset_status],
                False,
            ),
            (
                "calico-pods",
                [*system, "get", "pods", *calico, "-o", "custom-columns=" + pod_columns],
                False,
            ),
            (
                "calico-logs",
                [*system, "logs", *calico, "--all-containers=true"]
                + ["--prefix=true", "--tail=60", "--ignore-errors=true"],
                False,
            ),
            (
                "events",
                [*kubectl, "get", "events", "-A", "--sort-by=.lastTimestamp"]
                + ["-o", "custom-columns=" + event_columns],
                False,
            ),
            ("containers", ["docker", "ps", "-a", "--format", "{{.Names}} {{.Status}}"], False),
            ("node-crictl", [*node, "crictl", "ps", "-a"], False),
            (
                "node-kubelet",
                [*node, "sh", "-c", "journalctl -u kubelet --no-pager | tail -n 100"],
                False,
            ),
            ("postgres-log", ["docker", "logs", "--tail", "50", self.postgres], True),
        )
        if self.broker_attempted:
            probes += (
                ("kafka-log", ["docker", "logs", "--tail", "50", self.kafka], True),
                ("kind-network", ["docker", "network", "inspect", "kind"], False),
            )
        record = {
            "schema": DIAGNOSTICS_SCHEMA,
            "error": bounded(error),
            "error_type": type(error).__name__,
            "steps": self.setup_steps,
            "commands": [],
        }
        self.setup_diagnostics = record
        for name, args, merge in probes:
            record["commands"].append(probe(name, args, deadline, merge))
        return record

    def restart_evidence(self):
        """Bounded, redacted evidence for pods that restarted or are not Ready, or None.

        It reads allowlisted fields only (`lastState.terminated` through jsonpath, never
        `describe`, whose output holds container environments) and the tail of each
        restarted container's previous log, through the capped runner with the shared
        line filter. A probe that fails is recorded and never raises, except a runner
        stop. A listing that works and shows no such pod gives None.
        """
        deadline = time.monotonic() + RESTART_BUDGET
        scope = [str(self.tools / "kubectl"), "--kubeconfig", str(self.kubeconfig)]
        scope += ["--context", self.context, "-n", self.namespace]
        listing = probe(
            "pods", [*scope, "get", "pods", "-o", "jsonpath=" + POD_LISTING], deadline, False
        )
        if listing.get("returncode") != 0:
            reason = listing.get("error") or listing.get("stderr") or "pod listing failed"
            return {
                "schema": RESTARTS_SCHEMA,
                "pods": [],
                "error": clip(reason, RESTART_MESSAGE_CHARS),
            }
        rows = []
        for name, phase in abnormal_pods(listing.get("stdout", "")):
            if len(rows) >= RESTART_ROWS:
                break
            status = probe(
                "pod-status",
                [*scope, "get", "pod", name, "-o", "jsonpath={.status.containerStatuses}"],
                deadline,
                False,
                filtered=False,
            )
            for row in container_rows(name, phase, status):
                if len(rows) >= RESTART_ROWS:
                    break
                if row["restart_count"] > 0 and row["container"]:
                    logs = probe(
                        "previous-logs",
                        [*scope, "logs", name, "-c", row["container"], "--previous"]
                        + [f"--tail={RESTART_LOG_LINES}"],
                        deadline,
                        True,
                    )
                    row["previous_log"] = logs.get("stdout", "")
                    if logs.get("returncode") != 0:
                        reason = (
                            logs.get("error") or logs.get("stdout") or "previous log unavailable"
                        )
                        row["log_error"] = clip(reason, RESTART_MESSAGE_CHARS)
                        row["previous_log"] = ""
                rows.append(row)
        return {"schema": RESTARTS_SCHEMA, "pods": rows} if rows else None

    def sql(self, sql, database="postgres"):
        return (
            command(
                "docker",
                "exec",
                "-i",
                self.postgres,
                "psql",
                "-X",
                "-v",
                "ON_ERROR_STOP=1",
                "-At",
                "-U",
                "durable",
                "-d",
                database,
                data=sql.encode(),
                timeout=30,
            )
            .decode()
            .strip()
        )

    def database(self, inventory, witness_password):
        self.sql(
            f'DROP DATABASE IF EXISTS "{self.db}" WITH (FORCE);\n'
            f'CREATE DATABASE "{self.db}";\nDROP ROLE IF EXISTS j6_witness;'
        )
        for row in inventory:
            raw = (ROOT / row["path"]).read_bytes()
            require(sha(raw) == row["sha256"], "J6 migration input changed during reset")
            self.sql(raw.decode(), self.db)
        self.sql((ROOT / "deploy/j6/witness-reader.sql").read_text(encoding="utf-8"), self.db)
        self.sql(
            f"ALTER ROLE j6_witness LOGIN PASSWORD '{witness_password}' CONNECTION LIMIT 1;",
            self.db,
        )
        actual = self.sql("SELECT version FROM engine.schema_migrations ORDER BY version;", self.db)
        expected = "\n".join(str(row["version"]) for row in inventory)
        require(actual == expected, "J6 applied migration inventory mismatch")
        tables = (
            "workflow_executions",
            "workflow_definitions",
            "activity_attempts",
            "outbox",
            "outbox_publications",
            "j6_claim_witnesses",
            "transition_history",
            "event_inbox",
        )
        counts = self.sql(
            " UNION ALL ".join(f"SELECT count(*) FROM engine.{table}" for table in tables) + ";",
            self.db,
        )
        require(counts.splitlines() == ["0"] * len(tables), "J6 recreated database is not fresh")
        return {
            "versions": actual.splitlines(),
            "empty_tables": list(tables),
            "database_oid": self.sql(f"SELECT oid FROM pg_database WHERE datname='{self.db}';"),
        }

    def kafka_cli(self, tool, *args, timeout=30):
        return command(
            "docker",
            "exec",
            self.kafka,
            f"/opt/kafka/bin/kafka-{tool}.sh",
            "--bootstrap-server",
            "localhost:19092",
            *args,
            timeout=timeout,
        ).decode()

    def broker(self, execution, group_password):
        self.broker_attempted = True
        network = json.loads(command("docker", "network", "inspect", "kind"))[0]
        subnet = next(
            ipaddress.ip_network(s["Subnet"])
            for s in network["IPAM"]["Config"]
            if ":" not in s["Subnet"]
        )
        used = {item["IPv4Address"].split("/")[0] for item in network["Containers"].values()}
        address = next(
            str(ip)
            for ip in (subnet.broadcast_address - n for n in range(2, 32))
            if ip in subnet and str(ip) not in used
        )
        secure = tls_files(self.scratch / f"{execution}-broker", address)
        password = register_secret(secrets.token_hex(16))
        command(
            "openssl",
            "pkcs12",
            "-export",
            "-in",
            str(secure / "cert.pem"),
            "-inkey",
            str(secure / "key.pem"),
            "-out",
            str(secure / "kafka.p12"),
            "-passout",
            "pass:" + password,
        )
        (secure / "kafka.p12").chmod(0o644)
        props = {
            "node.id": 1,
            "process.roles": "broker,controller",
            "controller.quorum.voters": "1@localhost:9093",
            "controller.listener.names": "CONTROLLER",
            "inter.broker.listener.name": "INTERNAL",
            "listener.security.protocol.map": (
                "CONTROLLER:PLAINTEXT,INTERNAL:PLAINTEXT,OBSERVER:SASL_SSL"
            ),
            "listeners": "CONTROLLER://:9093,INTERNAL://:19092,OBSERVER://:19093",
            "advertised.listeners": f"INTERNAL://{address}:19092,OBSERVER://{address}:19093",
            "listener.name.observer.sasl.enabled.mechanisms": "PLAIN",
            "listener.name.observer.plain.sasl.jaas.config": (
                "org.apache.kafka.common.security.plain.PlainLoginModule required "
                f'user_j6_witness="{group_password}";'
            ),
            "listener.name.observer.ssl.keystore.location": "/j6/kafka.p12",
            "listener.name.observer.ssl.keystore.type": "PKCS12",
            "listener.name.observer.ssl.keystore.password": password,
            "listener.name.observer.ssl.key.password": password,
            "authorizer.class.name": "org.apache.kafka.metadata.authorizer.StandardAuthorizer",
            "super.users": "User:ANONYMOUS",
            "auto.create.topics.enable": "false",
            "offsets.topic.replication.factor": 1,
            "transaction.state.log.replication.factor": 1,
            "transaction.state.log.min.isr": 1,
            "log.dirs": "/tmp/j6-kafka",
        }
        (secure / "server.properties").write_text(
            "".join(f"{k}={v}\n" for k, v in props.items()), encoding="utf-8"
        )
        (secure / "key.pem").unlink()
        secure.chmod(0o755)
        command(
            "docker",
            "run",
            "-d",
            "--pull",
            "never",
            "--name",
            self.kafka,
            "--network",
            "kind",
            "--ip",
            address,
            "--cpus",
            "1",
            "--memory",
            "2g",
            "--memory-swap",
            "2g",
            "--tmpfs",
            "/tmp/j6-kafka:uid=1000,gid=1000",
            "-e",
            "KAFKA_HEAP_OPTS=-Xms512m -Xmx1g",
            "-v",
            f"{secure}:/j6:ro",
            "--entrypoint",
            "/bin/bash",
            LOCK["kafka"],
            "-ec",
            "id=$(/opt/kafka/bin/kafka-storage.sh random-uuid); "
            '/opt/kafka/bin/kafka-storage.sh format -t "$id" -c /j6/server.properties; '
            "exec /opt/kafka/bin/kafka-server-start.sh /j6/server.properties",
        )

        def healthy():
            try:
                self.kafka_cli("topics", "--list", timeout=15)
                return True
            except (ValueError, subprocess.TimeoutExpired):
                return False

        wait_for(healthy, time.monotonic() + 85, interval=1, label="kafka-healthy")
        for topic in TOPICS:
            args = [arg for k, v in KAFKA_CONFIG.items() for arg in ("--config", f"{k}={v}")]
            self.kafka_cli(
                "topics",
                "--create",
                "--topic",
                topic,
                "--partitions",
                "8",
                "--replication-factor",
                "1",
                *args,
            )
        principal = ("--add", "--allow-principal", "User:j6_witness")
        self.kafka_cli(
            "acls",
            *principal,
            "--operation",
            "Read",
            "--operation",
            "Describe",
            "--topic",
            TOPICS[0],
        )
        self.kafka_cli("acls", *principal, "--operation", "Describe", "--group", execution)
        return address, secure

    def secret(self, name, values):
        for value in values.values():
            register_secret(value)
        obj = {
            "apiVersion": "v1",
            "kind": "Secret",
            "metadata": {"name": name, "namespace": self.namespace},
            "immutable": True,
            "data": {key: base64.b64encode(value).decode() for key, value in values.items()},
        }
        self.ns("create", "-f", "-", data=encode(obj))

    def consumer_pods(self):
        return json.loads(self.ns("get", "pods", "-l", f"{ROLE}=consumer", "-o", "json"))["items"]

    def state_read(self, path):
        try:
            return path.read_bytes()
        except PermissionError:
            return self.node_exec("cat", f"{STATE}/{path.relative_to(self.state).as_posix()}")

    def scale(self, count):
        self.ns("scale", "deployment", *CONSUMERS, f"--replicas={count}", timeout=4)

    def delete_consumers(self, pods):
        self.ns(
            "delete",
            "pod",
            *(p["metadata"]["name"] for p in pods),
            "--grace-period=0",
            "--force",
            "--wait=false",
            "--ignore-not-found",
            timeout=4,
        )

    def sibling_evidence(self):
        roles, raw = {}, {}
        for role, name in (("postgres", self.postgres), ("kafka", self.kafka)):
            info = self.cid(name)
            image = info["Config"]["Image"]
            image_id = image_digest(image)
            repo = json.loads(command("docker", "image", "inspect", info["Image"]))[0][
                "RepoDigests"
            ]
            require(
                any(ref.endswith("@" + image_id) for ref in repo) and image == LOCK[role],
                f"J6 {role} image digest mismatch",
            )
            state = info["State"]
            require(
                state["Running"]
                and not state["OOMKilled"]
                and not info["RestartCount"]
                and (role != "postgres" or state["StartedAt"] == self.pg_baseline),
                f"J6 unexpected {role} restart or OOM",
            )
            limits = RESOURCES[role]
            host = info["HostConfig"]
            require(
                host["NanoCpus"] == int(limits["cpu"]) * 10**9
                and host["Memory"] == int(limits["memory"].removesuffix("Gi")) * 1024**3,
                f"J6 {role} resource drift",
            )
            roles[role] = [
                {
                    "pod_uid": info["Id"],
                    "image": image,
                    "image_id": image_id,
                    "ready": True,
                    "restart_count": 0,
                    "resources": {"requests": limits, "limits": limits},
                    "switches": {key: None for key in self.switches},
                    "logs": [],
                }
            ]
            raw[role] = {
                "id": info["Id"],
                "image": image,
                "repo_digests": repo,
                "state": state,
                "memory": host["Memory"],
                "nano_cpus": host["NanoCpus"],
            }
        return roles, raw

    def reset_namespace(self):
        self.close_forwarders()
        namespace = self.namespace
        if self.namespace:
            self.ns(
                "delete",
                "namespace",
                self.namespace,
                "--ignore-not-found",
                "--wait=true",
                "--timeout=150s",
                timeout=160,
            )
            require(
                not self.k("get", "namespace", self.namespace, "--ignore-not-found", "-o", "name"),
                "J6 namespace cleanup unverified",
            )
            self.namespace = None
        if (
            self.kafka.encode()
            in command(
                "docker",
                "ps",
                "-a",
                "--format",
                "{{.Names}}",
                timeout=TEARDOWN_LIST_SECONDS,
            ).splitlines()
        ):
            command("docker", "rm", "-fv", self.kafka, timeout=45)
        return {
            "namespace": namespace,
            "namespace_absent": self.namespace is None,
            "broker_removed": True,
            "forwarders_closed": not self.forwarders,
        }

    def close_forwarders(self):
        for handle in self.forwarders:
            if handle.poll() is None:
                handle.terminate()
                handle.wait(timeout=5)
        self.forwarders.clear()

    def teardown(self):
        errors = []
        steps = [self.reset_namespace]
        if self.node_reader:
            steps.append(self.node_reader.close)
        if self.registry_started:
            steps.append(self.remove_registry)
        if self.bootstrap_started:
            steps.extend(
                [
                    lambda: (
                        command(
                            "docker", "rm", "-fv", self.postgres, timeout=TEARDOWN_REMOVE_SECONDS
                        )
                        if self.postgres.encode() in self.container_names()
                        else None
                    ),
                    lambda: command(
                        str(self.tools / "kind"),
                        "delete",
                        "cluster",
                        "--name",
                        self.name,
                        "--kubeconfig",
                        str(self.kubeconfig),
                        timeout=KIND_DELETE_SECONDS,
                    ),
                    self.remove_pg_volume,
                ]
            )
        for step in steps:
            try:
                step()
            except (ValueError, OSError, subprocess.SubprocessError) as err:
                errors.append(bounded(err, 2000))
        # Only a network that J6 created is removed, after the containers and the node are gone.
        if self.kind_network_created:
            try:
                if (
                    b"kind"
                    in command(
                        "docker",
                        "network",
                        "ls",
                        "--format",
                        "{{.Name}}",
                        timeout=TEARDOWN_LIST_SECONDS,
                    ).splitlines()
                ):
                    command("docker", "network", "rm", "kind", timeout=TEARDOWN_REMOVE_SECONDS)
            except (ValueError, OSError, subprocess.SubprocessError) as err:
                errors.append(bounded(err, 2000))
        if self.bootstrap_started or self.registry_started:
            residual = [
                name.decode()
                for name in self.container_names()
                if name.startswith(self.name.encode() + b"-")
            ]
        else:
            residual = []
        volumes = self.job_volumes() if self.bootstrap_started else []
        return {
            "verified": not (errors or residual or volumes or self.forwarders),
            "errors": errors,
            "containers": residual,
            "volumes": volumes,
            "listeners": len(self.forwarders),
            "namespace": self.namespace,
            "topics": [] if self.kafka not in residual else TOPICS,
        }

    def container_names(self):
        return command(
            "docker", "ps", "-a", "--format", "{{.Names}}", timeout=TEARDOWN_LIST_SECONDS
        ).splitlines()

    def remove_registry(self):
        if self.registry.encode() in self.container_names():
            command("docker", "rm", "-fv", self.registry, timeout=TEARDOWN_REMOVE_SECONDS)

    def job_volumes(self):
        return [
            v
            for v in command(
                "docker", "volume", "ls", "--format", "{{.Name}}", timeout=TEARDOWN_LIST_SECONDS
            )
            .decode()
            .splitlines()
            if v.startswith(self.name + "-")
        ]

    def remove_pg_volume(self):
        if self.pg_volume in self.job_volumes():
            command("docker", "volume", "rm", self.pg_volume, timeout=TEARDOWN_REMOVE_SECONDS)
