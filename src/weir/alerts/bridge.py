import os
import time
from typing import Any

from confluent_kafka import Consumer, KafkaError

from weir.alerts.ids import DECISIONS, RECON, alert_for
from weir.alerts.setup import client, ensure

GROUP = "weir-bridge"
CRASH_EXIT_CODE = 17
BATCH = 100
SNS_BATCH = 10  # the PublishBatch limit
_POLL_S = 1.0


def _publish(sns: Any, topic_arn: str, alerts: list[str]) -> None:
    entries = [{"Id": str(i), "Message": alert} for i, alert in enumerate(alerts)]
    failed = sns.publish_batch(TopicArn=topic_arn, PublishBatchRequestEntries=entries)["Failed"]
    if failed:
        raise RuntimeError(f"SNS refused {len(failed)} of {len(entries)} alerts: {failed[0]}")


def run_bridge(bootstrap: str, endpoint: str, idle_exit_s: float, crash_after: int | None) -> int:
    """Publish an alert for every committed decision and recon record that needs one.

    Delivery is at-least-once on purpose: offsets are committed only after a whole batch has
    been published, so a crash in between replays the batch and publishes duplicates. Every
    alert carries a stable id so the consumer can drop them. Returns the number published.
    """
    topic_arn, _queue_url = ensure(endpoint)
    sns = client("sns", endpoint)
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": GROUP,
            "enable.auto.commit": False,
            "isolation.level": "read_committed",
            "auto.offset.reset": "earliest",
            "session.timeout.ms": 10_000,
        }
    )
    assigned = False

    def on_assign(_consumer: Consumer, _partitions: object) -> None:
        nonlocal assigned
        assigned = True

    published = 0
    try:
        consumer.subscribe([DECISIONS, RECON], on_assign=on_assign)
        # The idle clock starts at the first assignment: after a crash the group waits for the
        # dead member's session to expire before it hands partitions out.
        last_message = time.monotonic()
        while True:
            messages = consumer.consume(BATCH, _POLL_S)
            if not assigned:
                last_message = time.monotonic()
            if not messages:
                if time.monotonic() - last_message >= idle_exit_s:
                    return published
                continue
            last_message = time.monotonic()
            alerts: list[str] = []
            for message in messages:
                error = message.error()
                if error is not None:
                    if error.code() == KafkaError._PARTITION_EOF:
                        continue
                    raise RuntimeError(f"consuming {message.topic()}: {error}")
                value = message.value()
                topic = message.topic()
                if value is None or topic is None:
                    continue
                alert = alert_for(topic, value)
                if alert is not None:
                    alerts.append(alert.decode("utf-8"))
            for start in range(0, len(alerts), SNS_BATCH):
                chunk = alerts[start : start + SNS_BATCH]
                if crash_after is not None:
                    chunk = chunk[: crash_after - published]
                _publish(sns, topic_arn, chunk)
                published += len(chunk)
                if crash_after is not None and published >= crash_after:
                    os._exit(CRASH_EXIT_CODE)
            consumer.commit(asynchronous=False)
    finally:
        consumer.close()
