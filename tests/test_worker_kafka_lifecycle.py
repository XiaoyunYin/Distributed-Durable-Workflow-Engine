"""Real eager-group membership witness; activity/control are barrier stubs."""

from __future__ import annotations

import json
import os
import sys
import threading
import time
import uuid
from collections.abc import Callable
from pathlib import Path
from types import ModuleType
from typing import Any
from unittest.mock import Mock

import pytest
from kafka import KafkaConsumer, KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.admin.client import GroupInformation, MemberInformation
from kafka.client_async import KafkaClient
from kafka.coordinator.protocol import ConsumerProtocol
from kafka.errors import CoordinatorNotAvailableError, KafkaError
from workers.control import ControlClient
from workers.lifecycle import WorkerLifecycle
from workers.runner import ActivityRunner

# kafka-python 2.3.x removed the unversioned name; v0 is the only consumer protocol it ships.
ConsumerProtocolMemberAssignment = ConsumerProtocol[0].ASSIGNMENT
PARTITIONS = (0, 1)
READY_SECONDS = 30.0


class FixtureKafkaClient(KafkaClient):
    def await_ready(self, node_id: int, timeout_ms: int = 30000) -> bool:
        # The pinned admin client otherwise uses a 30 s connection wait per RPC.
        return super().await_ready(node_id, min(timeout_ms, self.config["request_timeout_ms"]))


def _wait_for_readiness(
    stage: str,
    probe: Callable[[], tuple[bool, Any]],
    readiness: dict[str, dict[str, Any]],
    *,
    timeout: float = READY_SECONDS,
) -> None:
    started = time.monotonic()
    deadline = started + timeout
    journal: dict[str, Any] = {"limit_seconds": timeout, "attempts": 0, "recent": []}
    readiness[stage] = journal
    while time.monotonic() < deadline:
        error = None
        try:
            ready, sample = probe()
        except KafkaError as exc:
            error = exc
            ready, sample = False, {"error": str(exc)}
        now = time.monotonic()
        elapsed = round(now - started, 3)
        journal["attempts"] += 1
        journal["recent"].append({"elapsed_seconds": elapsed, "ready": ready, "view": sample})
        del journal["recent"][:-8]
        if error is not None and not error.retriable:
            raise error
        if ready and now <= deadline:
            return
        if now < deadline:
            time.sleep(min(0.25, deadline - now))
    raise AssertionError(f"Kafka {stage} was not ready within {timeout:g} s: {journal}")


def _prepare_topics(
    admin: KafkaAdminClient, topics: list[str], readiness: dict[str, dict[str, Any]]
) -> None:
    admin.create_topics([NewTopic(topic, len(PARTITIONS), 1) for topic in topics])

    def probe() -> tuple[bool, list[dict[str, Any]]]:
        rows = admin.describe_topics(topics)
        return (
            sorted(row["topic"] for row in rows) == sorted(topics)
            and all(
                row["error_code"] == 0
                and sorted(part["partition"] for part in row["partitions"]) == list(PARTITIONS)
                and all(
                    part["error_code"] == 0
                    and isinstance(part["leader"], int)
                    and part["leader"] >= 0
                    for part in row["partitions"]
                )
                for row in rows
            ),
            rows,
        )

    _wait_for_readiness("topic metadata", probe, readiness)


def _group_view(admin: KafkaAdminClient, group_id: str) -> list[dict[str, Any]]:
    return [
        {
            "group": group.group,
            "state": group.state,
            "protocol_type": group.protocol_type,
            "protocol": group.protocol,
            "members": [
                {
                    "member_id": member.member_id,
                    "client_id": member.client_id,
                    "assignment": sorted(
                        (part.topic, part.partition)
                        for part in member.member_assignment.partitions()
                    )
                    if isinstance(member.member_assignment, ConsumerProtocolMemberAssignment)
                    else [],
                }
                for member in group.members
            ],
        }
        for group in admin.describe_consumer_groups([group_id])
    ]


def _wait_for_stable_group(
    admin: KafkaAdminClient, topic: str, client_id: str, readiness: dict[str, dict[str, Any]]
) -> None:
    def probe() -> tuple[bool, list[dict[str, Any]]]:
        view = _group_view(admin, topic)
        if len(view) != 1:
            return False, view
        group = view[0]
        members = group["members"]
        return (
            group["group"] == topic
            and group["state"] == "Stable"
            and group["protocol_type"] == "consumer"
            and len(members) == 1
            and members[0]["client_id"] == client_id
            and members[0]["assignment"] == [(topic, partition) for partition in PARTITIONS],
            view,
        )

    _wait_for_readiness(f"group {topic}", probe, readiness)


def _report_failure(
    admin: KafkaAdminClient,
    topics: list[str],
    groups: list[str],
    readiness: dict[str, dict[str, Any]],
) -> None:
    def snapshot(call: Callable[[], Any]) -> Any:
        try:
            return call()
        except Exception as error:
            return {"error": repr(error)}

    # Pytest retains captured stdout in the service job's failure output.
    print(
        "K1 Kafka fixture diagnostics:",
        json.dumps(
            {
                "readiness": readiness,
                "broker": snapshot(admin.describe_cluster),
                "topics": snapshot(lambda: admin.describe_topics(topics)),
                "groups": {
                    group: snapshot(lambda group=group: _group_view(admin, group))
                    for group in groups
                },
            },
            default=str,
        ),
        flush=True,
    )


def _measure_unblocked_assignment(
    brokers: list[str],
    control_topic: str,
    admin: KafkaAdminClient,
    readiness: dict[str, dict[str, Any]],
) -> float:
    """Measure a fresh consumer group's assignment latency on the local broker."""
    stop = threading.Event()
    assigned = threading.Event()

    def observe() -> None:
        consumer = KafkaConsumer(
            control_topic,
            bootstrap_servers=brokers,
            group_id=control_topic,
            client_id=control_topic,
            enable_auto_commit=False,
            auto_offset_reset="latest",
        )
        try:
            while not stop.is_set():
                consumer.poll(timeout_ms=100, max_records=1)
                if {(part.topic, part.partition) for part in consumer.assignment()} == {
                    (control_topic, partition) for partition in PARTITIONS
                }:
                    assigned.set()
        finally:
            consumer.close(autocommit=False, timeout_ms=1000)

    started = time.monotonic()
    thread = threading.Thread(target=observe, daemon=True)
    thread.start()
    try:
        assert assigned.wait(60), "unblocked control peer was not assigned within 60 s"
        elapsed = time.monotonic() - started
        _wait_for_stable_group(admin, control_topic, control_topic, readiness)
        return elapsed
    except Exception:
        _report_failure(admin, [control_topic], [control_topic], readiness)
        raise
    finally:
        failure = sys.exception()
        stop.set()
        thread.join(8)
        if thread.is_alive():
            if failure is None:
                _report_failure(admin, [control_topic], [control_topic], readiness)
                raise AssertionError("control peer observer did not stop")
            print("K1 Kafka fixture cleanup: control peer observer did not stop")


def test_real_kafka_assignment_during_long_activity(monkeypatch: pytest.MonkeyPatch) -> None:
    brokers = os.getenv("DURABLE_KAFKA_BROKERS")
    if not brokers:
        pytest.skip("real Kafka witness requires DURABLE_KAFKA_BROKERS")
    import workers.kafka_worker as current

    reference = ModuleType("pre_k1_membership")
    source = Path(__file__).with_name("fixtures") / "k1-pre-kafka-worker.txt"
    exec(compile(source.read_bytes(), str(source), "exec"), reference.__dict__)
    broker_list = brokers.split(",")
    admin = KafkaAdminClient(
        bootstrap_servers=broker_list, kafka_client=FixtureKafkaClient, request_timeout_ms=3000
    )
    arms = [
        (legacy, module, "dur053-k1-" + uuid.uuid4().hex)
        for legacy, module in (
            (True, reference),
            (False, current),
        )
    ]
    topics = [name for _, _, topic in arms for name in (topic, topic + "-control")]
    readiness: dict[str, dict[str, Any]] = {}
    witnesses: list[dict[str, Any]] = []
    try:
        try:
            _prepare_topics(admin, topics, readiness)
        except Exception:
            _report_failure(admin, topics, topics, readiness)
            raise
        for legacy, module, topic in arms:
            control_topic = topic + "-control"
            control_join_seconds = _measure_unblocked_assignment(
                broker_list, control_topic, admin, readiness
            )
            lifecycle = WorkerLifecycle(legacy=legacy)
            entered, release, activity_timed_out = (
                threading.Event(),
                threading.Event(),
                threading.Event(),
            )
            observation_window = 60.0 if not legacy else 0.0
            barrier_seconds = [0.0]
            activity_deadline = [0.0]
            monkeypatch.setattr(module, "TASK_TOPIC", topic)
            monkeypatch.setattr(module, "GROUP", topic)

            def run_task(
                _runner: ActivityRunner,
                _task: Any,
                activity_entered: threading.Event = entered,
                activity_release: threading.Event = release,
                timed_out: threading.Event = activity_timed_out,
                activity_barrier_seconds: list[float] = barrier_seconds,
                deadline: list[float] = activity_deadline,
            ) -> dict[str, Any]:
                deadline[0] = time.monotonic() + activity_barrier_seconds[0]
                activity_entered.set()
                if not activity_release.wait(activity_barrier_seconds[0]):
                    timed_out.set()
                    raise AssertionError("activity barrier timed out")
                return {}

            def post(
                _client: ControlClient, _path: str, _body: Any, workflow_id: str = topic
            ) -> dict[str, Any]:
                return {
                    "commit_offset": True,
                    "next_offset": 1,
                    "task": {
                        "workflow_id": workflow_id,
                        "node_id": "pure.echo",
                        "iteration": 0,
                        "attempt_number": 1,
                        "activity_name": "pure.echo",
                        "activity_version": "v1",
                        "input": {},
                    },
                }

            monkeypatch.setattr(ActivityRunner, "run_task", run_task)
            monkeypatch.setattr(ControlClient, "_post", post)
            threads: list[threading.Thread] = []
            producer = None
            peer_stop, peer_assigned = threading.Event(), threading.Event()
            peer_thread = None
            try:
                if legacy:
                    threads = module.start_pool(brokers, "http://unused", topic, lifecycle.drain, 1)
                else:
                    threads = module.start_pool(
                        brokers, "http://unused", topic, lifecycle.drain, 1, lifecycle
                    )
                _wait_for_stable_group(admin, topic, topic + "-0", readiness)
                producer = KafkaProducer(bootstrap_servers=broker_list)
                if legacy:
                    observation_window = max(5.0, 3.0 * control_join_seconds)
                barrier_seconds[0] = observation_window + 30.0
                producer.send(topic, b"barrier", partition=0).get(timeout=10)
                assert entered.wait(60), "first worker did not enter activity within 60 s"

                def observe_peer(
                    peer_topic: str = topic,
                    stop: threading.Event = peer_stop,
                    assigned: threading.Event = peer_assigned,
                ) -> None:
                    peer = KafkaConsumer(
                        peer_topic,
                        bootstrap_servers=broker_list,
                        group_id=peer_topic,
                        enable_auto_commit=False,
                        auto_offset_reset="latest",
                    )
                    try:
                        while not stop.is_set():
                            peer.poll(timeout_ms=100, max_records=1)
                            if peer.assignment():
                                assigned.set()
                    finally:
                        peer.close(autocommit=False, timeout_ms=1000)

                peer_thread = threading.Thread(target=observe_peer, daemon=True)
                started = time.monotonic()
                peer_thread.start()
                assigned_before_release = peer_assigned.wait(observation_window)
                elapsed = time.monotonic() - started
                activity_held = (
                    entered.is_set()
                    and not release.is_set()
                    and not activity_timed_out.is_set()
                    and time.monotonic() < activity_deadline[0]
                )
                witnesses.append(
                    {
                        "legacy": legacy,
                        "control_join_seconds": round(control_join_seconds, 3),
                        "observation_window_seconds": round(observation_window, 3),
                        "activity_barrier_seconds": round(barrier_seconds[0], 3),
                        "peer_assigned_before_activity_release": assigned_before_release,
                        "activity_held_when_observation_ended": activity_held,
                        "activity_timed_out": activity_timed_out.is_set(),
                        "observation_seconds": round(elapsed, 3),
                    }
                )
                assert activity_held, f"activity was not held through observation: {witnesses}"
                assert assigned_before_release != legacy, (
                    f"unexpected eager assignment witness: {witnesses}"
                )
                # The new consumer leaves its group before the activity ends.
                lifecycle.begin_drain()
                if not legacy:
                    threads[0].join(2)
                    assert not threads[0].is_alive(), "draining consumer waited for activity"
            except Exception:
                _report_failure(admin, [topic, control_topic], [topic, control_topic], readiness)
                raise
            finally:
                failure = sys.exception()
                lifecycle.begin_drain()
                release.set()
                for thread in threads:
                    thread.join(3)
                peer_stop.set()
                if peer_thread is not None:
                    peer_thread.join(8)
                if producer is not None:
                    producer.close(timeout=1)
                if peer_thread is not None and peer_thread.is_alive():
                    if failure is None:
                        _report_failure(
                            admin, [topic, control_topic], [topic, control_topic], readiness
                        )
                        raise AssertionError("peer membership observer did not stop")
                    print("K1 Kafka fixture cleanup: peer membership observer did not stop")
        print("K1 Kafka fixture readiness:", readiness)
        print("K1 real Kafka membership witness:", witnesses)
    finally:
        failure = sys.exception()
        try:
            admin.delete_topics(topics)
        except KafkaError as error:
            if failure is None:
                _report_failure(admin, topics, topics, readiness)
                raise
            print(f"K1 Kafka fixture cleanup: {error!r}")
        finally:
            admin.close()


class ReadinessClock:
    def __init__(self) -> None:
        self.now = 0.0

    def monotonic(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.now += seconds


@pytest.fixture
def readiness_clock(monkeypatch: pytest.MonkeyPatch) -> ReadinessClock:
    clock = ReadinessClock()
    monkeypatch.setitem(globals(), "time", clock)
    return clock


def topic_metadata(topic: str, second_leader: int = 0) -> dict[str, Any]:
    return {
        "topic": topic,
        "error_code": 0,
        "partitions": [
            {"partition": 0, "leader": 0, "error_code": 0},
            {"partition": 1, "leader": second_leader, "error_code": 0},
        ],
    }


def test_topic_readiness_waits_for_control_and_every_partition_leader(
    readiness_clock: ReadinessClock,
):
    admin = Mock(spec=KafkaAdminClient)
    worker = topic_metadata("worker")
    topics = ["worker", "worker-control"]
    admin.describe_topics.side_effect = [
        [worker],
        [worker, topic_metadata("worker-control", second_leader=-1)],
        [worker, topic_metadata("worker-control")],
    ]
    readiness: dict[str, dict[str, Any]] = {}

    _prepare_topics(admin, topics, readiness)

    assert [call[0] for call in admin.method_calls] == ["create_topics", *["describe_topics"] * 3]
    [requested] = admin.create_topics.call_args.args
    assert [
        (topic.name, topic.num_partitions, topic.replication_factor) for topic in requested
    ] == [(name, 2, 1) for name in topics]
    assert readiness["topic metadata"]["attempts"] == 3
    assert [entry["ready"] for entry in readiness["topic metadata"]["recent"]] == [
        False,
        False,
        True,
    ]


def group_info(state: str, partitions: list[int], client_id: str = "worker-0") -> GroupInformation:
    member = MemberInformation(
        "member-id",
        client_id,
        "/127.0.0.1",
        b"",
        ConsumerProtocolMemberAssignment(0, [("worker", partitions)], b""),
    )
    return GroupInformation(0, "worker", state, "consumer", "range", [member], None)


def test_group_readiness_requires_stable_exact_worker_assignment(readiness_clock: ReadinessClock):
    admin = Mock(spec=KafkaAdminClient)
    admin.describe_consumer_groups.side_effect = [
        CoordinatorNotAvailableError("coordinator starting"),
        [group_info("PreparingRebalance", [0, 1])],
        [group_info("Stable", [0])],
        [group_info("Stable", [0, 1], client_id="other")],
        [group_info("Stable", [1, 0])],
    ]
    readiness: dict[str, dict[str, Any]] = {}

    _wait_for_stable_group(admin, "worker", "worker-0", readiness)

    assert admin.describe_consumer_groups.call_count == 5
    journal = readiness["group worker"]
    assert journal["attempts"] == 5
    assert [entry["ready"] for entry in journal["recent"]] == [False, False, False, False, True]
    assert journal["recent"][-1]["view"][0]["members"][0]["assignment"] == [
        ("worker", 0),
        ("worker", 1),
    ]


@pytest.mark.parametrize("late_success", [False, True])
def test_readiness_deadline_retains_bounded_samples(
    readiness_clock: ReadinessClock,
    late_success: bool,
) -> None:
    readiness: dict[str, dict[str, Any]] = {}

    def probe() -> tuple[bool, str]:
        if late_success:
            readiness_clock.sleep(4.0)
        return late_success, "topic view"

    with pytest.raises(AssertionError, match="Kafka fixture was not ready within 3 s"):
        _wait_for_readiness("fixture", probe, readiness, timeout=3.0)

    journal = readiness["fixture"]
    assert journal["attempts"] == (1 if late_success else 12)
    assert len(journal["recent"]) == (1 if late_success else 8)
    assert journal["recent"][-1]["view"] == "topic view"


def test_failure_diagnostics_retain_available_broker_and_group_views(
    capsys: pytest.CaptureFixture[str],
) -> None:
    admin = Mock(spec=KafkaAdminClient)
    admin.describe_cluster.return_value = {"cluster_id": "fixture-broker"}
    admin.describe_topics.return_value = [topic_metadata("worker")]
    admin.describe_consumer_groups.side_effect = [
        [group_info("PreparingRebalance", [])],
        CoordinatorNotAvailableError("control"),
    ]
    readiness: dict[str, dict[str, Any]] = {"group worker": {"attempts": 3}}

    _report_failure(admin, ["worker"], ["worker", "worker-control"], readiness)

    report = json.loads(capsys.readouterr().out.split(": ", 1)[1])
    assert report["readiness"] == readiness
    assert report["broker"] == {"cluster_id": "fixture-broker"}
    assert report["topics"] == [topic_metadata("worker")]
    assert report["groups"]["worker"][0]["state"] == "PreparingRebalance"
    assert "CoordinatorNotAvailableError" in report["groups"]["worker-control"]["error"]
