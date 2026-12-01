"""Fixed J4 Kafka admin commands executed by the existing probe pod."""

KAFKA_ADMIN = """\
import sys
from contextlib import closing

from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import KafkaTimeoutError, RequestTimedOutError

operation, address, budget, *topics = sys.argv[1:]
request_ms = max(1, min(6000, int(budget) - 500))
try:
    with closing(KafkaAdminClient(
        bootstrap_servers=[address],
        request_timeout_ms=request_ms,
    )) as admin:
        if operation == "list":
            admin.list_topics()
        elif operation == "create":
            response = admin.create_topics(
                [NewTopic(topic, num_partitions=1, replication_factor=1) for topic in topics],
                timeout_ms=max(1, request_ms - 250),
            )
            if sorted((entry[0], entry[1]) for entry in response.topic_errors) != [
                (topic, 0) for topic in sorted(topics)
            ]:
                raise RuntimeError("J4 Kafka did not acknowledge both fresh topics")
        else:
            raise ValueError("invalid J4 Kafka admin operation")
except (KafkaTimeoutError, RequestTimedOutError) as error:
    print(type(error).__name__, file=sys.stderr)
    sys.exit(124)
"""
