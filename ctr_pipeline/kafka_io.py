"""Kafka topic management and ordered publish/consume."""

from __future__ import annotations

import os
import time
from collections.abc import Iterable

from ctr_pipeline.messages import KafkaRecord

DEFAULT_BOOTSTRAP = "localhost:9092"
BOOTSTRAP_ENV = "KAFKA_BOOTSTRAP"


def bootstrap_servers() -> str:
    return os.environ.get(BOOTSTRAP_ENV, DEFAULT_BOOTSTRAP)


def _admin_client():
    from confluent_kafka.admin import AdminClient

    return AdminClient({"bootstrap.servers": bootstrap_servers()})


def topic_exists(topic: str) -> bool:
    admin = _admin_client()
    metadata = admin.list_topics(timeout=5)
    return topic in metadata.topics


def create_replay_topic(topic: str) -> None:
    from confluent_kafka.admin import NewTopic

    if topic_exists(topic):
        raise FileExistsError(f"topic already exists: {topic}")
    admin = _admin_client()
    futures = admin.create_topics(
        [
            NewTopic(
                topic,
                num_partitions=1,
                replication_factor=1,
                config={"retention.ms": "-1", "cleanup.policy": "delete"},
            )
        ]
    )
    for future in futures.values():
        future.result(timeout=10)


def delete_topic(topic: str) -> None:
    from confluent_kafka import KafkaException
    from confluent_kafka.admin import AdminClient

    if not topic_exists(topic):
        return
    admin = AdminClient({"bootstrap.servers": bootstrap_servers()})
    futures = admin.delete_topics([topic])
    for future in futures.values():
        try:
            future.result(timeout=10)
        except KafkaException:
            pass


def wait_for_broker(timeout_seconds: float = 30) -> bool:
    from confluent_kafka import KafkaException

    deadline = time.time() + timeout_seconds
    while time.time() < deadline:
        try:
            _admin_client().list_topics(timeout=2)
            return True
        except KafkaException:
            time.sleep(0.5)
    return False


def publish_records(topic: str, records: Iterable[KafkaRecord]) -> int:
    from confluent_kafka import KafkaException, Producer

    producer = Producer(
        {
            "bootstrap.servers": bootstrap_servers(),
            "enable.idempotence": True,
            "acks": "all",
            "linger.ms": 5,
            "batch.size": 65536,
        }
    )
    count = 0
    delivery_errors: list[Exception] = []

    def on_delivery(error, _msg) -> None:
        if error is not None:
            delivery_errors.append(KafkaException(error))

    for record in records:
        payload = record.value
        key = record.key.encode()
        while True:
            try:
                producer.produce(
                    topic,
                    key=key,
                    value=payload,
                    callback=on_delivery,
                )
                break
            except BufferError:
                producer.poll(1.0)
        count += 1
        if count % 1_000 == 0:
            producer.poll(0)
    producer.flush()
    if delivery_errors:
        raise delivery_errors[0]
    return count


def read_records(topic: str, *, poll_timeout: float = 1.0) -> list[KafkaRecord]:
    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap_servers(),
            "group.id": f"ctr-verify-{topic}-{time.time_ns()}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    partition = TopicPartition(topic, 0)
    low, high = consumer.get_watermark_offsets(partition, timeout=10)
    if high <= low:
        consumer.close()
        return []
    consumer.assign([TopicPartition(topic, 0, low)])
    records: list[KafkaRecord] = []
    while len(records) < high - low:
        message = consumer.poll(poll_timeout)
        if message is None:
            continue
        if message.error():
            raise RuntimeError(message.error())
        key = message.key().decode() if message.key() else ""
        records.append(KafkaRecord(key, message.value()))
    consumer.close()
    return records


def run_topic_name(run_id: str) -> str:
    return f"ctr.events.{run_id}"
