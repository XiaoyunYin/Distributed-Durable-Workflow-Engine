"""Worker consumer fetch/frame limits and group protocol versions on a real broker.

kafka-python 2.3.2 rejects network frames above ``receive_message_max_bytes`` and
negotiates newer JoinGroup, SyncGroup and OffsetCommit versions than 2.2.16. These
tests consume with the worker's own limits (``workers.kafka_worker.FETCH_LIMITS``)
and record what the pinned broker negotiates. The broker-backed tests need
``DURABLE_KAFKA_BROKERS`` like ``test_worker_kafka_lifecycle.py`` and skip without it.
"""

from __future__ import annotations

import json
import os
import time
import uuid
from collections.abc import Iterator
from typing import Any

import pytest
from kafka import KafkaConsumer, KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import InvalidReceiveError
from kafka.protocol.commit import OffsetCommitRequest
from kafka.protocol.group import JoinGroupRequest, SyncGroupRequest
from kafka.protocol.parser import KafkaProtocol
from kafka.protocol.types import Int32
from kafka.structs import OffsetAndMetadata, TopicPartition
from workers.kafka_worker import FETCH_LIMITS

# Stock broker/topic max.message.bytes (apache/kafka:4.3.1 with no override in Compose or
# kind). It bounds one record batch, and so the largest fetch response data block.
BROKER_MAX_BATCH_BYTES = 1_048_588
PARTITIONS = 2
BACKLOG_PER_PARTITION = 2000
# 1,040,000 B sits just under the batch bound and above the 1,000,000 B default frame cap.
BOUNDARY_VALUE_BYTES = 1_040_000
DEADLINE_SECONDS = 90.0
# Client maxima in kafka-python 2.3.2 and what a 4.3.1 broker must negotiate with them.
EXPECTED_GROUP_VERSIONS = {"JoinGroup": 5, "SyncGroup": 3, "OffsetCommit": 7}


def test_fetch_limits_fit_one_maximum_batch_with_headroom() -> None:
    receive = FETCH_LIMITS["receive_message_max_bytes"]
    assert FETCH_LIMITS["max_partition_fetch_bytes"] <= FETCH_LIMITS["fetch_max_bytes"]
    assert FETCH_LIMITS["fetch_max_bytes"] < BROKER_MAX_BATCH_BYTES < receive
    # Kafka returns one over-budget first batch, so the frame cap must cover a maximum batch
    # plus protocol overhead with a wide margin.
    assert receive - BROKER_MAX_BATCH_BYTES >= 1_000_000


def test_frame_above_receive_cap_is_rejected() -> None:
    receive = FETCH_LIMITS["receive_message_max_bytes"]
    accepted = KafkaProtocol(max_frame_size=receive)
    assert accepted.receive_bytes(Int32.encode(receive)) == []
    with pytest.raises(InvalidReceiveError):
        KafkaProtocol(max_frame_size=receive).receive_bytes(Int32.encode(receive + 1))


@pytest.fixture
def brokers() -> list[str]:
    value = os.getenv("DURABLE_KAFKA_BROKERS")
    if not value:
        pytest.skip("real Kafka limits check requires DURABLE_KAFKA_BROKERS")
    return value.split(",")


@pytest.fixture
def topic(brokers: list[str]) -> Iterator[str]:
    name = "dur-kafka-limits-" + uuid.uuid4().hex
    admin = KafkaAdminClient(bootstrap_servers=brokers, request_timeout_ms=5000)
    try:
        admin.create_topics([NewTopic(name, PARTITIONS, 1)])
        yield name
    finally:
        try:
            admin.delete_topics([name])
        finally:
            admin.close()


def worker_consumer(brokers: list[str], group: str) -> KafkaConsumer:
    """The consume_slot constructor arguments, with the real worker fetch limits."""
    return KafkaConsumer(
        bootstrap_servers=brokers,
        group_id=group,
        client_id=group,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        max_poll_records=1,
        request_timeout_ms=11000,
        session_timeout_ms=10000,
        heartbeat_interval_ms=3000,
        api_version_auto_timeout_ms=3000,
        **FETCH_LIMITS,
    )


def next_record(consumer: KafkaConsumer, deadline: float) -> Any:
    while time.monotonic() < deadline:
        for records in consumer.poll(timeout_ms=200, max_records=1).values():
            for record in records:
                return record
    raise AssertionError("no record before the deadline")


def dispatch_value(index: int) -> bytes:
    return json.dumps(
        {
            "workflow_id": f"wf-{index:06d}-0123456789abcdef0123456789abcdef",
            "node_id": "pure.echo",
            "iteration": 0,
            "attempt_number": 1,
        },
        separators=(",", ":"),
    ).encode()


def test_backlog_of_small_tasks_makes_progress_with_correct_offsets(
    brokers: list[str], topic: str
) -> None:
    producer = KafkaProducer(bootstrap_servers=brokers, acks="all", linger_ms=20)
    try:
        sent = [
            producer.send(
                topic,
                key=uuid.uuid4().bytes,
                value=dispatch_value(index),
                headers=[("event-type", b"attempt.dispatch"), ("schema-version", b"1")],
                partition=index % PARTITIONS,
            )
            for index in range(PARTITIONS * BACKLOG_PER_PARTITION)
        ]
        producer.flush(timeout=60)
        for future in sent:
            future.get(timeout=1)
    finally:
        producer.close(timeout=5)

    consumer = worker_consumer(brokers, topic)
    deadline = time.monotonic() + DEADLINE_SECONDS
    seen: dict[int, list[int]] = {partition: [] for partition in range(PARTITIONS)}
    try:
        consumer.subscribe([topic])
        total = PARTITIONS * BACKLOG_PER_PARTITION
        for count in range(1, total + 1):
            record = next_record(consumer, deadline)
            seen[record.partition].append(record.offset)
            assert json.loads(record.value)["node_id"] == "pure.echo"
            if count % 500 == 0:
                partition = TopicPartition(topic, record.partition)
                consumer.commit({partition: OffsetAndMetadata(record.offset + 1, "", -1)})
                assert consumer.committed(partition) == record.offset + 1
        for partition, offsets in seen.items():
            assert offsets == list(range(BACKLOG_PER_PARTITION)), f"partition {partition}"
            tp = TopicPartition(topic, partition)
            consumer.commit({tp: OffsetAndMetadata(BACKLOG_PER_PARTITION, "", -1)})
            assert consumer.committed(tp) == BACKLOG_PER_PARTITION
    finally:
        consumer.close(autocommit=False, timeout_ms=1000)
    print(f"backlog consumed: {sum(map(len, seen.values()))} records, {PARTITIONS} partitions")


def test_record_near_the_batch_bound_is_consumed(brokers: list[str], topic: str) -> None:
    value = bytes(range(256)) * (BOUNDARY_VALUE_BYTES // 256) + b"x" * (BOUNDARY_VALUE_BYTES % 256)
    assert len(value) == BOUNDARY_VALUE_BYTES
    assert FETCH_LIMITS["max_partition_fetch_bytes"] < BOUNDARY_VALUE_BYTES
    assert BOUNDARY_VALUE_BYTES > 1_000_000
    producer = KafkaProducer(bootstrap_servers=brokers, acks="all")
    try:
        producer.send(topic, value=value, partition=0).get(timeout=30)
        producer.send(topic, value=dispatch_value(1), partition=0).get(timeout=30)
    finally:
        producer.close(timeout=5)

    consumer = worker_consumer(brokers, topic)
    deadline = time.monotonic() + DEADLINE_SECONDS
    try:
        consumer.subscribe([topic])
        first = next_record(consumer, deadline)
        assert (first.partition, first.offset) == (0, 0)
        assert first.value == value
        second = next_record(consumer, deadline)
        assert (second.partition, second.offset) == (0, 1)
        assert json.loads(second.value)["workflow_id"].startswith("wf-000001-")
        partition = TopicPartition(topic, 0)
        consumer.commit({partition: OffsetAndMetadata(2, "", -1)})
        assert consumer.committed(partition) == 2
    finally:
        consumer.close(autocommit=False, timeout_ms=1000)


def test_group_protocol_versions_negotiated_with_pinned_broker(
    brokers: list[str], topic: str
) -> None:
    consumer = worker_consumer(brokers, topic)
    deadline = time.monotonic() + DEADLINE_SECONDS
    try:
        consumer.subscribe([topic])
        while len(consumer.assignment()) < PARTITIONS:
            assert time.monotonic() < deadline, "group did not assign every partition"
            consumer.poll(timeout_ms=200, max_records=1)
        partition = TopicPartition(topic, 0)
        consumer.commit({partition: OffsetAndMetadata(0, "", -1)})
        assert consumer.committed(partition) == 0
        client = consumer._client
        negotiated = {
            "JoinGroup": client.api_version(JoinGroupRequest, max_version=5),
            "SyncGroup": client.api_version(SyncGroupRequest, max_version=3),
            "OffsetCommit": client.api_version(OffsetCommitRequest, max_version=7),
        }
        broker_ranges = {
            name: client.get_api_versions()[request[0].API_KEY]
            for name, request in (
                ("JoinGroup", JoinGroupRequest),
                ("SyncGroup", SyncGroupRequest),
                ("OffsetCommit", OffsetCommitRequest),
            )
        }
    finally:
        consumer.close(autocommit=False, timeout_ms=1000)
    print(f"negotiated group versions: {negotiated}; broker (min, max): {broker_ranges}")
    assert negotiated == EXPECTED_GROUP_VERSIONS, broker_ranges
    for name, version in negotiated.items():
        low, high = broker_ranges[name]
        assert low <= version <= high
