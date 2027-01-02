from __future__ import annotations

import os
import uuid

import pytest

from ctr_pipeline.kafka_io import bootstrap_servers, delete_topic, wait_for_broker


@pytest.fixture(scope="session")
def kafka_broker():
    if not wait_for_broker(timeout_seconds=10):
        if os.environ.get("REQUIRE_KAFKA") == "1":
            pytest.fail(f"Kafka required at {bootstrap_servers()}")
        pytest.skip(f"no Kafka broker at {bootstrap_servers()}")
    return bootstrap_servers()


@pytest.fixture
def kafka_topic(kafka_broker):
    topic = f"ctr.test.{uuid.uuid4().hex}"
    yield topic
    delete_topic(topic)
