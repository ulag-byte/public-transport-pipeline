"""Create the Kafka topics the pipeline uses. Safe to run again.

Topics: vehicle_positions, trip_updates (one per realtime feed type; the
city is part of each message's key, not of the topic name).

Settings, the same for both topics:
  3 partitions        Messages are keyed by city + vehicle or trip ID, so all
                      messages about one vehicle or trip land in the same
                      partition and stay in order. Spark can read the three
                      partitions in parallel.
  replication 1       There is only one broker, so only one copy.
  retention 24 h      Kafka is only the transport. The S3 archive is the
                      permanent copy, so anything older can be replayed again.
  retention.bytes     A safety cap of about 5 GB per topic (set per partition),
                      so a long, fast replay can't fill the laptop's disk.
  segment 1 h/256 MB  Kafka deletes old data one segment file at a time and
                      never the segment it is still writing to. Small segments
                      make the 24 h and size limits take effect promptly.

Running it again creates missing topics and sets existing topics back to these
settings. It never deletes a topic or data.

Usage (from the project root, with Kafka running):
    python -m infra.create_topics
"""

import os
import sys
import time

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import (
    AdminClient,
    AlterConfigOpType,
    ConfigEntry,
    ConfigResource,
    NewTopic,
)

# 127.0.0.1, not "localhost" (see KAFKA_ADVERTISED_LISTENERS in docker-compose.yml).
BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")
TOPICS = ["vehicle_positions", "trip_updates"]
PARTITIONS = 3
REPLICATION_FACTOR = 1

TOPIC_CONFIG = {
    "retention.ms": str(24 * 60 * 60 * 1000),
    "retention.bytes": str(5 * 1024**3 // PARTITIONS),
    "segment.ms": str(60 * 60 * 1000),
    "segment.bytes": str(256 * 1024**2),
}


def ensure_topics(admin, topics=TOPICS, partitions=PARTITIONS, config=TOPIC_CONFIG, timeout=10):
    """Create missing topics and apply `config` to existing ones.

    Returns (created topic names, updated topic names).
    """
    existing = admin.list_topics(timeout=timeout).topics

    missing = [t for t in topics if t not in existing]
    created = []
    if missing:
        futures = admin.create_topics(
            [NewTopic(t, num_partitions=partitions, replication_factor=REPLICATION_FACTOR, config=config)
             for t in missing],
            operation_timeout=timeout,
        )
        for topic, future in futures.items():
            try:
                future.result()  # raises if creation failed
                created.append(topic)
            except KafkaException as error:
                # The broker's topic list can lag a moment behind a fresh create.
                if error.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                    raise
        wait_until_served(admin, created, timeout)

    updated = [t for t in topics if t not in created]
    for topic in updated:
        if topic in existing and len(existing[topic].partitions) != partitions:
            # Kafka can add partitions but never remove them, and adding them
            # changes which partition a key goes to, so this is left to a person.
            print(f"warning: {topic} has {len(existing[topic].partitions)} partitions, expected {partitions}",
                  file=sys.stderr)
        resource = ConfigResource(
            "topic",
            topic,
            incremental_configs=[
                ConfigEntry(name, value, incremental_operation=AlterConfigOpType.SET)
                for name, value in config.items()
            ],
        )
        for future in admin.incremental_alter_configs([resource]).values():
            future.result()

    return created, updated


def wait_until_served(admin, topics, timeout):
    """Wait until the broker serves `topics`: a create is confirmed slightly before that."""
    deadline = time.monotonic() + timeout
    while True:
        listed = admin.list_topics(timeout=timeout).topics
        if all(t in listed and listed[t].error is None and listed[t].partitions for t in topics):
            return
        if time.monotonic() > deadline:
            raise RuntimeError(f"topics not served after {timeout} s: {topics}")
        time.sleep(0.2)


def main():
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})
    created, updated = ensure_topics(admin)
    for topic in created:
        print(f"created {topic}: {PARTITIONS} partitions, {TOPIC_CONFIG}")
    for topic in updated:
        print(f"already existed, settings applied: {topic}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
