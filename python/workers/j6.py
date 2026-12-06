"""Opt-in J6 task consumption and direct-slot delivery."""

from __future__ import annotations

import hashlib
import hmac
import http.client
import json
import logging
import os
import threading
import time
import urllib.error
import uuid
from collections.abc import Callable
from dataclasses import dataclass, replace
from functools import partial
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, cast
from urllib.parse import parse_qs, urlsplit

from kafka import KafkaConsumer, TopicPartition
from kafka.errors import KafkaError, for_code
from kafka.protocol.fetch import FetchRequest
from kafka.record.memory_records import MemoryRecords
from kafka.structs import OffsetAndMetadata

from workers.control import Claim, ControlClient, ControlError
from workers.lifecycle import WorkerLifecycle
from workers.registry import default_registry
from workers.runner import ActivityRunner, ActivityTask

LOG = logging.getLogger(__name__)
TOPIC = "durable-agent.tasks.v1"
TASK_EVENTS = {"attempt.dispatch", "attempt.redispatch"}
DUPLICATES = {"DUPLICATE_ALREADY_CLAIMED", "STALE_SUPERSEDED"}
CLAIMED = "CLAIMED"
MAX_FETCH_BYTES = 1 << 20
FETCH_WAIT_MS = 100
FETCH_MIN_BYTES = 1
MAX_CONTROL_BYTES = 8192
ATTEMPT_KEYS = ("workflow_id", "node_id", "iteration", "attempt_number")
PERMIT_TIMEOUT = 1.0
# A committed claim is not dropped on a transient permit failure. The adapter
# re-requests the permit for the same binding while a retry can still start
# inside the registered 1 s delivery bound, measured from admission
# (protocol Amendment 3). Every try, the first included, runs against that one
# absolute deadline across connect, headers and body, and a permit accepted
# after it, or after an abort, is a failure. Status 0 is a call that got no
# HTTP response; a failure after a response keeps the received status.
DELIVERY_BOUND_NS = 1_000_000_000
PERMIT_RETRY_NS = 25_000_000
PERMIT_RETRY_STATUSES = frozenset({0, 409, 503})
PERMIT_REASON_CHARS = 256


class DeliveryError(RuntimeError):
    pass


class PermitError(DeliveryError):
    """A permit call that issued no usable permit, with its status and bounded reason.

    Every terminal permit failure is this type, so both adapters, which catch
    DeliveryError, release the slot instead of dying on a transport exception.
    """

    def __init__(self, status: int, reason: str) -> None:
        self.status, self.reason = status, reason[:PERMIT_REASON_CHARS]
        super().__init__(f"J6 witness permit failed: {status} {self.reason}")


@dataclass(frozen=True)
class Config:
    arm: str
    slots: tuple[int, int]
    trace_file: Path
    permit_url: str
    permit_token: str
    arm_file: Path | None
    offset_group: str = ""
    fresh_topic: bool = False
    address: str = ""
    delivery_token: str = ""

    @classmethod
    def from_environment(cls) -> Config | None:
        claim = os.getenv("RUNTIME_J6_CLAIM_BEFORE_ACK", "")
        arm = os.getenv("RUNTIME_J6_TASK_TRANSPORT", "")
        arm_file = os.getenv("RUNTIME_J6_KILL_AT_ACK_FILE", "")
        if claim in {"", "0"} and not arm and not arm_file:
            return None
        if claim != "1" or arm not in {"kafka", "pg"}:
            raise ValueError("J6 worker requires claim-before-ack and a J6 task transport")
        raw = json.loads(Path(os.environ["RUNTIME_J6_CONFIG"]).read_text(encoding="utf-8"))
        slots = tuple(raw["slots"])
        if slots not in {(0, 1), (2, 3)}:
            raise ValueError("J6 requires two registered slots per consumer pod")
        permit_url = raw["permit_url"]
        url = urlsplit(permit_url)
        if url.scheme not in {"http", "https"} or not url.hostname or url.username is not None:
            raise ValueError("J6 requires a configured witness endpoint")
        permit_token = read_token(raw["permit_token_file"])
        config = cls(
            arm,
            slots,
            Path(raw["trace_file"]),
            permit_url,
            permit_token,
            Path(arm_file) if arm_file else None,
        )
        if arm == "kafka":
            group = raw["offset_group"]
            fresh = raw.get("fresh_topic", False)
            if not isinstance(group, str) or not group.startswith("j6-") or len(group) <= 3:
                raise ValueError("J6 requires a run-scoped offset namespace")
            if not isinstance(fresh, bool):
                raise ValueError("J6 fresh_topic must be a verified boolean")
            return replace(config, offset_group=group, fresh_topic=fresh)
        address = raw["delivery_address"]
        token = read_token(raw["delivery_token_file"])
        return replace(config, address=address, delivery_token=token)


def read_token(path: str) -> str:
    value = Path(path).read_text(encoding="utf-8").strip()
    if not value or any(char.isspace() for char in value):
        raise ValueError("J6 requires a nonempty bearer token")
    return value


class Ledger:
    def __init__(self, path: Path, worker: str) -> None:
        self.path, self.worker = path, worker
        self.lock = threading.Lock()
        # Probe writability before starting the slots.
        with self.path.open("ab"):
            pass

    def record(self, stage: str, notice: dict[str, Any], **fields: Any) -> dict[str, Any]:
        with self.lock, self.path.open("ab") as handle:
            row = dict(
                notice,
                stage=stage,
                worker=self.worker,
                time_ns=time.time_ns(),
                monotonic_ns=time.monotonic_ns(),
                **fields,
            )
            handle.write(json.dumps(row, separators=(",", ":")).encode() + b"\n")
            handle.flush()
            os.fsync(handle.fileno())
        return row


def permit_failure(err: BaseException) -> tuple[int, str]:
    """The HTTP status (0 without a response) and bounded reason of a failed permit call."""
    if isinstance(err, PermitError):
        return err.status, err.reason
    if isinstance(err, urllib.error.HTTPError):
        try:
            body = err.read(PERMIT_REASON_CHARS + 1).decode("utf-8", "replace")
        except (OSError, ValueError, AttributeError, http.client.HTTPException):
            body = ""
        return err.code, (body.strip() or str(err.reason))[:PERMIT_REASON_CHARS]
    return 0, f"{type(err).__name__}: {err}"[:PERMIT_REASON_CHARS]


def bounded_error(err: BaseException) -> str:
    return f"{type(err).__name__}: {err}"[:PERMIT_REASON_CHARS]


class PermitClient:
    """One permit call per try, direct to the witness (no proxy, no redirect).

    The call runs against an absolute monotonic deadline: each socket phase
    (connect and send, headers, body) gets only the time left, so the exchange as
    a whole cannot outlive it. Every failure is a PermitError that keeps the
    HTTP status once a response arrived.
    """

    def __init__(self, url: str, token: str) -> None:
        parts = urlsplit(url)
        self.https, self.host, self.port = parts.scheme == "https", parts.hostname, parts.port
        self.path = (parts.path or "/") + (f"?{parts.query}" if parts.query else "")
        self.token = token

    def __call__(self, binding: dict[str, Any], deadline_ns: int | None = None) -> dict[str, Any]:
        if deadline_ns is None:
            deadline_ns = time.monotonic_ns() + int(PERMIT_TIMEOUT * 1e9)

        def left() -> float:
            remaining = (deadline_ns - time.monotonic_ns()) / 1e9
            if remaining <= 0:
                raise TimeoutError("J6 permit deadline passed")
            return min(remaining, PERMIT_TIMEOUT)

        body = json.dumps(binding, separators=(",", ":")).encode()
        headers = {"Content-Type": "application/json", "Authorization": f"Bearer {self.token}"}
        status, raw = 0, b""
        try:
            kind = http.client.HTTPSConnection if self.https else http.client.HTTPConnection
            connection = kind(cast(str, self.host), self.port, timeout=left())
            try:
                connection.request("POST", self.path, body, headers)
                connection.sock.settimeout(left())
                response = connection.getresponse()
                status = response.status
                if connection.sock is not None:
                    connection.sock.settimeout(left())
                # With a declared length, a short body raises IncompleteRead.
                if response.length is not None and response.length > MAX_CONTROL_BYTES:
                    raise ValueError("J6 witness response is too large")
                raw = (
                    response.read()
                    if response.length is not None
                    else response.read(MAX_CONTROL_BYTES + 1)
                )
            finally:
                connection.close()
        except (OSError, http.client.HTTPException, ValueError) as err:
            raise PermitError(status, bounded_error(err)) from err
        if status != 200:
            text = raw[: PERMIT_REASON_CHARS + 1].decode("utf-8", "replace").strip()
            raise PermitError(status, text or http.client.responses.get(status, "refused"))
        if time.monotonic_ns() >= deadline_ns:
            raise PermitError(status, "late permit: received after the deadline")
        if len(raw) > MAX_CONTROL_BYTES:
            raise PermitError(status, "J6 witness response is too large")
        try:
            permit = json.loads(raw)
        except ValueError as err:
            raise PermitError(status, "malformed permit body: " + bounded_error(err)) from err
        if not isinstance(permit, dict):
            raise PermitError(status, "malformed permit body: not an object")
        return permit


class KillAtAck:
    def __init__(
        self,
        arm_file: Path | None,
        exit_process: Callable[[int], Any] = os._exit,
    ) -> None:
        self.arm_file, self.exit_process = arm_file, exit_process

    def __call__(self, record: Callable[[], object]) -> None:
        if self.arm_file is None:
            return
        try:
            self.arm_file.unlink()
        except FileNotFoundError:
            return
        record()
        self.exit_process(86)
        raise DeliveryError("J6 consumer kill hook returned without exiting")


class Slot:
    def __init__(
        self,
        number: int,
        worker: str,
        control: ControlClient,
        execution: ActivityRunner,
        permit: Callable[[dict[str, Any], int], dict[str, Any]],
        kill: KillAtAck,
        ledger: Ledger,
        lifecycle: WorkerLifecycle,
    ) -> None:
        self.number, self.worker, self.control = number, worker, control
        self.execution, self.permit, self.kill = execution, permit, kill
        self.ledger, self.lifecycle = ledger, lifecycle
        self.admission = threading.Lock()

    def deliver(
        self,
        notice: dict[str, Any],
        acknowledge: Callable[[dict[str, Any]], bool],
    ) -> None:
        admitted = self.ledger.record("admitted", notice)
        request_id = f"{self.worker}:{uuid.uuid4()}"
        response = self.control._post(
            "/v1/j6/claim-delivery",
            dict(notice, worker_id=self.worker, claim_request_id=request_id),
        )
        disposition = response["disposition"]
        attempt = {name: response[name] for name in ATTEMPT_KEYS}
        worker = response["worker_id"]
        binding = dict(notice, **attempt, disposition=disposition, worker_id=worker)
        claim, task = None, None
        if disposition == CLAIMED:
            result = response["claim"]
            spec = response["task"]
            if (
                result["attempt_number"] != attempt["attempt_number"]
                or result["effect_class"] != "PURE_ACTIVITY"
                or not result["claim_token"]
                or any(spec[key] != value for key, value in attempt.items())
                or (spec["activity_name"], spec["activity_version"]) != ("pure.echo", "v1")
            ):
                raise DeliveryError("J6 claim does not match the delivered attempt")
            claim = Claim(
                result["attempt_number"],
                result["claim_token"],
                result["effect_class"],
                result["heartbeat_deadline"],
            )
            task = ActivityTask(
                spec["workflow_id"],
                spec["node_id"],
                spec["iteration"],
                worker,
                request_id,
                spec["activity_name"],
                spec["activity_version"],
                spec["input"],
            )
            binding.update(
                claim_request_id=request_id,
                claim_token_sha256=hashlib.sha256(claim.claim_token.encode()).hexdigest(),
            )
            self.ledger.record("claim_committed", binding)
        elif disposition not in DUPLICATES:
            raise DeliveryError("J6 delivery has no durable disposition")
        self.ledger.record("disposition", binding)
        permit, timing = self.request_permit(
            binding, admitted["monotonic_ns"], claimed=claim is not None
        )
        permit_id = permit["permit_id"]
        self.ledger.record("permit", binding, permit_id=permit_id, **timing)
        if claim is not None:
            self.kill(lambda: self.ledger.record("kill_at_ack", binding, permit_id=permit_id))
        self.ledger.record("ack_issue", binding, permit_id=permit_id)
        try:
            acknowledged = acknowledge(permit)
        except Exception:
            self.ledger.record("ack_unresolved", binding, permit_id=permit_id)
            raise
        if not acknowledged:
            self.ledger.record("ack_unresolved", binding, permit_id=permit_id)
            return
        self.ledger.record("ack_complete", binding, permit_id=permit_id)
        if task is not None and claim is not None:
            self.ledger.record("execute_start", binding, permit_id=permit_id)
            try:
                self.execution.run_task(task, claimed=claim)
            finally:
                self.ledger.record("execute_end", binding, permit_id=permit_id)

    def request_permit(
        self, binding: dict[str, Any], admitted_ns: int, *, claimed: bool
    ) -> tuple[dict[str, Any], dict[str, int]]:
        """Request the permit; for a committed claim, retry a transient refusal in the bound.

        Every try runs against the one absolute deadline, admission plus the
        delivery bound. A permit is accepted only before that deadline, with no
        abort, and only if it is bound to this delivery. Every failed try, a late
        or mismatched permit and a malformed body included, is journaled as one
        `permit_failed` row with its try, start time, status and reason. A retry
        starts only for a CLAIMED delivery after status 0, 409 or 503, after the
        25 ms pause, and before the deadline. A terminal failure is a PermitError.
        Returns the permit and the timing fields of its `permit` row.
        """
        deadline = admitted_ns + DELIVERY_BOUND_NS
        attempt = 0
        while True:
            attempt += 1
            started = time.monotonic_ns()
            try:
                permit = self.permit(binding, deadline)
                accepted = time.monotonic_ns()
                if accepted >= deadline:
                    raise PermitError(200, "late permit: received after the delivery bound")
                if self.lifecycle.abort.is_set():
                    raise PermitError(200, "permit received after abort")
                permit_id = permit.get("permit_id")
                if (
                    not isinstance(permit_id, str)
                    or not permit_id
                    or permit.get("binding") != binding
                ):
                    raise PermitError(200, "J6 witness permit does not match the delivery")
                return permit, {
                    "permit_try": attempt,
                    "try_start_ns": started,
                    "accepted_ns": accepted,
                }
            except (OSError, http.client.HTTPException, ValueError, DeliveryError) as err:
                status, reason = permit_failure(err)
                row = self.ledger.record(
                    "permit_failed",
                    binding,
                    permit_try=attempt,
                    try_start_ns=started,
                    status=status,
                    reason=reason,
                )
                if (
                    not claimed
                    or status not in PERMIT_RETRY_STATUSES
                    or row["monotonic_ns"] + PERMIT_RETRY_NS >= deadline
                    or self.lifecycle.abort.wait(PERMIT_RETRY_NS / 1e9)
                    or time.monotonic_ns() >= deadline
                ):
                    if isinstance(err, PermitError):
                        raise
                    raise PermitError(status, reason) from err

    def wait_for_publication(self, notice: dict[str, Any]) -> bool:
        while not self.lifecycle.aborted():
            status = self.control._post("/v1/j6/publication-status", notice)["status"]
            if status == "published":
                return True
            if status != "pending":
                return False
            time.sleep(0.025)
        return False


def serve_direct(
    config: Config,
    slots: dict[int, Slot],
    lifecycle: WorkerLifecycle,
) -> threading.Thread:
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802
            url = urlsplit(self.path)
            if url.path != "/j6/probe":
                self.send_error(404)
                return
            authorization = self.headers.get("Authorization", "").encode()
            if not hmac.compare_digest(authorization, f"Bearer {config.permit_token}".encode()):
                self.send_error(401)
                return
            try:
                query = parse_qs(url.query, strict_parsing=True)
                (lane,) = query["lane"]
                lane_number = int(lane)
                slot = slots[lane_number // 2]
            except (ValueError, KeyError):
                self.send_error(400)
                return
            if not lifecycle.can_start():
                self.send_error(503)
                return
            body = json.dumps(
                {"lane": lane_number, "slot": slot.number, "worker_id": slot.worker}
            ).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_POST(self) -> None:  # noqa: N802
            if self.path != "/j6/deliver":
                self.send_error(404)
                return
            authorization = self.headers.get("Authorization", "").encode()
            if not hmac.compare_digest(authorization, f"Bearer {config.delivery_token}".encode()):
                self.send_error(401)
                return
            try:
                self.connection.settimeout(1.0)
                size = int(self.headers.get("Content-Length", ""))
                if not 0 < size <= MAX_CONTROL_BYTES:
                    raise ValueError("J6 direct delivery size is outside the limit")
                notice = json.loads(self.rfile.read(size))
                slot = slots[notice["slot"]]
                if notice["transport"] != "pg" or notice["lane"] not in (
                    2 * slot.number,
                    2 * slot.number + 1,
                ):
                    raise ValueError("J6 direct delivery has the wrong lane owner")
            except (ValueError, KeyError, TypeError, OSError):
                self.send_error(400)
                return
            if not lifecycle.can_start() or not slot.admission.acquire(blocking=False):
                self.send_error(409)
                slot.ledger.record("busy", notice)
                return
            with lifecycle.lock:
                lifecycle.in_flight += 1
            replied = False

            def acknowledge(permit: dict[str, Any]) -> bool:
                nonlocal replied
                body = json.dumps(permit, separators=(",", ":")).encode()
                replied = True
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                self.wfile.flush()
                return slot.wait_for_publication(notice)

            try:
                slot.deliver(notice, acknowledge)
            except (DeliveryError, ControlError, OSError, ValueError, KeyError, TypeError):
                LOG.warning("J6 direct delivery unresolved event_id=%s", notice.get("event_id"))
                if not replied:
                    self.send_error(503)
            finally:
                try:
                    slot.ledger.record("released", notice)
                finally:
                    with lifecycle.lock:
                        lifecycle.in_flight -= 1
                        slot.admission.release()

        def log_message(self, _format: str, *args: object) -> None:
            return

    host, port = config.address.rsplit(":", 1)
    server = ThreadingHTTPServer((host, int(port)), Handler)
    server.timeout = 0.1

    def serve() -> None:
        with server:
            while lifecycle.can_start():
                server.handle_request()

    thread = threading.Thread(target=serve, name="j6-direct-delivery", daemon=True)
    thread.start()
    return thread


def first_record(raw: bytes, offset: int) -> Any:
    if len(raw) > MAX_FETCH_BYTES:
        raise DeliveryError("J6 fetch exceeds the registered buffer")
    for batch in MemoryRecords(raw):
        if not batch.validate_crc() or batch.compression_type or batch.is_control_batch:
            raise DeliveryError("J6 fetch contains an unsupported or corrupt task batch")
        for record in batch:
            if record.offset == offset:
                return record
            if record.offset > offset:
                raise DeliveryError("J6 fetch skipped the durable next offset")
    if raw:
        raise DeliveryError("J6 fetch did not yield the requested record")
    return None


class StaticKafka:
    def __init__(self, brokers: str, config: Config, slot: int) -> None:
        self.consumer = KafkaConsumer(
            bootstrap_servers=brokers.split(","),
            group_id=config.offset_group,
            enable_auto_commit=False,
            auto_offset_reset="none",
            request_timeout_ms=2000,
            session_timeout_ms=1000,
            heartbeat_interval_ms=300,
        )
        self.client = self.consumer._client
        self.lanes = (TopicPartition(TOPIC, 2 * slot), TopicPartition(TOPIC, 2 * slot + 1))
        self.consumer.assign(self.lanes)
        self.fresh_topic = config.fresh_topic
        self.positions: dict[Any, int] = {}

    def position(self, lane: Any) -> int:
        if lane not in self.positions:
            offset = self.consumer.committed(lane, timeout_ms=2000)
            if offset is None and not self.fresh_topic:
                raise DeliveryError("J6 lane has no durable resume position")
            self.positions[lane] = 0 if offset is None else offset
            self.consumer.seek(lane, self.positions[lane])
        return self.positions[lane]

    def fetch(self, lane: Any, offset: int) -> Any:
        self.empty_at_end = False
        leader = self.client.cluster.leader_for_partition(lane)
        if leader is None or leader < 0:
            update = self.client.cluster.request_update()
            self.client.poll(timeout_ms=1000, future=update)
            return None
        if not self.client.ready(leader):
            self.client.poll(timeout_ms=100)
            return None
        # Fetch v4 has no incremental sessions or background prefetch. Each
        # request carries one partition and both bounds cover the same buffer.
        request = FetchRequest[4](
            -1,
            FETCH_WAIT_MS,
            FETCH_MIN_BYTES,
            MAX_FETCH_BYTES,
            0,
            [(lane.topic, [(lane.partition, offset, MAX_FETCH_BYTES)])],
        )
        future = self.client.send(leader, request)
        self.client.poll(timeout_ms=2000, future=future)
        if future.failed():
            self.client.cluster.request_update()
            raise DeliveryError("J6 single-lane fetch failed") from future.exception
        if not future.succeeded():
            # Discard the outstanding response before any later fetch.
            self.client.close(leader)
            raise DeliveryError("J6 single-lane fetch timed out")
        [(topic, partitions)] = future.value.topics
        [(partition, error, highwater, _stable, _aborted, raw)] = partitions
        if error:
            self.client.cluster.request_update()
            raise for_code(error)()
        if topic != lane.topic or partition != lane.partition:
            raise DeliveryError("J6 fetch returned a different lane")
        record = first_record(raw, offset)
        self.empty_at_end = record is None and highwater == offset
        return record

    def acknowledge(self, lane: Any, offset: int, _permit: dict[str, Any]) -> bool:
        next_offset = offset + 1
        try:
            self.consumer.commit({lane: OffsetAndMetadata(next_offset, "", -1)}, timeout_ms=2000)
        except KafkaError:
            # A failed response can hide a durable commit. Re-read on retry.
            self.positions.pop(lane, None)
            raise
        self.positions[lane] = next_offset
        self.consumer.seek(lane, next_offset)
        return True

    def close(self) -> None:
        self.consumer.close(autocommit=False)


def run_kafka_slot(brokers: str, config: Config, slot: Slot) -> None:
    source = None
    empty_positions: dict[int, int] = {}
    first = 0
    while slot.lifecycle.can_start():
        try:
            if source is None:
                source = StaticKafka(brokers, config, slot.number)
            for lane in (source.lanes[first], source.lanes[1 - first]):
                if not slot.lifecycle.can_start():
                    break
                offset = source.position(lane)
                slot.ledger.record(
                    "fetch",
                    {
                        "slot": slot.number,
                        "lane": lane.partition,
                        "offset": offset,
                        "transport": "kafka",
                    },
                )
                record = source.fetch(lane, offset)
                if record is None:
                    if source.empty_at_end and empty_positions.get(lane.partition) != offset:
                        empty_positions[lane.partition] = offset
                        slot.ledger.record(
                            "fetch_empty",
                            {
                                "slot": slot.number,
                                "lane": lane.partition,
                                "offset": offset,
                                "transport": "kafka",
                            },
                        )
                    continue
                headers = dict(record.headers)
                event_id = (headers.get("event-id") or b"").decode()
                kind = (headers.get("event-type") or b"").decode()
                if (
                    kind not in TASK_EVENTS
                    or not event_id
                    or record.key != event_id.encode()
                    or headers.get("schema-version") != b"1"
                ):
                    raise DeliveryError("J6 received an invalid Kafka task notice")
                notice = {
                    "transport": "kafka",
                    "delivery_id": str(uuid.uuid4()),
                    "event_id": event_id,
                    "event_type": kind,
                    "slot": slot.number,
                    "lane": lane.partition,
                    "offset": record.offset,
                }
                slot.control.traceparent = (headers.get("traceparent") or b"").decode()
                if isinstance(slot.execution.control, ControlClient):
                    slot.execution.control.traceparent = slot.control.traceparent
                del record
                with slot.lifecycle.lock:
                    slot.lifecycle.in_flight += 1
                try:
                    slot.deliver(notice, partial(source.acknowledge, lane, offset))
                finally:
                    try:
                        slot.ledger.record("released", notice)
                    finally:
                        with slot.lifecycle.lock:
                            slot.lifecycle.in_flight -= 1
                break
        except (DeliveryError, ControlError, KafkaError, OSError, ValueError, KeyError, TypeError):
            LOG.warning("J6 Kafka delivery unresolved slot=%d", slot.number)
            slot.lifecycle.drain.wait(0.1)
        finally:
            first = 1 - first
    if source is not None:
        source.close()


def start_workers(
    config: Config,
    brokers: str,
    control_url: str,
    worker: str,
    lifecycle: WorkerLifecycle,
) -> list[threading.Thread]:
    from workers.kafka_worker import RetryingControl

    if lifecycle.legacy or (config.arm == "kafka" and not brokers):
        raise ValueError("J6 worker requires the drain lifecycle and its configured transport")
    ledger = Ledger(config.trace_file, worker)
    permit = PermitClient(config.permit_url, config.permit_token)
    kill = KillAtAck(config.arm_file)
    slots = {}
    for number in config.slots:
        control = ControlClient(control_url, timeout=1.0)
        execution_control = RetryingControl(control_url, lifecycle.abort, lifecycle)
        execution_control.worker_id = f"{worker}:{number}"
        slots[number] = Slot(
            number,
            f"{worker}:{number}",
            control,
            ActivityRunner(execution_control, default_registry()),
            permit,
            kill,
            ledger,
            lifecycle,
        )
    settings: dict[str, Any] = {
        "slots": list(config.slots),
        "heartbeat_ms": int(slots[config.slots[0]].execution.heartbeat_interval * 1000),
        "activity": "pure.echo/v1",
        "queue": 0,
        "in_flight_per_slot": 1,
        "claim_before_ack": True,
    }
    if config.arm == "kafka":
        settings.update(
            adapter="kafka-static",
            fetch_max_wait_ms=FETCH_WAIT_MS,
            fetch_min_bytes=FETCH_MIN_BYTES,
            fetch_max_bytes=MAX_FETCH_BYTES,
            auto_commit=False,
        )
    else:
        settings["adapter"] = "pg-direct"
    print(
        json.dumps({"msg": "j6 effective settings", "component": "consumer", "settings": settings}),
        flush=True,
    )
    if config.arm == "pg":
        return [serve_direct(config, slots, lifecycle)]
    threads = [
        threading.Thread(
            target=run_kafka_slot,
            args=(brokers, config, slot),
            name=f"j6-kafka-{slot.number}",
            daemon=True,
        )
        for slot in slots.values()
    ]
    for thread in threads:
        thread.start()
    return threads
