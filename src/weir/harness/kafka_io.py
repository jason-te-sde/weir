import time
from collections.abc import Sequence
from typing import Literal

from confluent_kafka import OFFSET_BEGINNING, Consumer, KafkaError, Producer, TopicPartition

from weir.core.model import ProducedRecord


def produce(records: Sequence[ProducedRecord], bootstrap: str, topic: str = "weir.events") -> None:
    """Write each record to its own partition with its arrival time as the Kafka timestamp."""
    errors: list[str] = []

    def on_delivery(error: KafkaError | None, _message: object) -> None:
        if error is not None:
            errors.append(str(error))

    producer = Producer(
        {
            "bootstrap.servers": bootstrap,
            "enable.idempotence": True,
            "linger.ms": 20,
            "compression.type": "none",
        }
    )
    for record in records:
        while True:
            try:
                producer.produce(
                    topic,
                    value=record.value,
                    partition=record.partition,
                    timestamp=record.arrival_time,
                    on_delivery=on_delivery,
                )
                break
            except BufferError:
                producer.poll(0.5)
        producer.poll(0)
    remaining = producer.flush(120)
    if remaining:
        raise TimeoutError(f"{remaining} records to {topic} were not delivered within 120 s")
    if errors:
        raise RuntimeError(f"{len(errors)} records to {topic} failed; first error: {errors[0]}")


def read_all(
    bootstrap: str,
    topic: str,
    isolation: Literal["read_committed", "read_uncommitted"],
    timeout_s: float = 120,
) -> list[bytes]:
    """Every record value on every partition, from the beginning to each partition's end."""
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": f"weir-read-all-{isolation}",
            "enable.auto.commit": False,
            "enable.partition.eof": True,
            "isolation.level": isolation,
            "auto.offset.reset": "earliest",
        }
    )
    try:
        metadata = consumer.list_topics(topic, timeout=15).topics[topic]
        partitions = sorted(metadata.partitions)
        consumer.assign([TopicPartition(topic, p, OFFSET_BEGINNING) for p in partitions])
        deadline = time.monotonic() + timeout_s
        finished: set[int] = set()
        values: list[bytes] = []
        while len(finished) < len(partitions):
            if time.monotonic() > deadline:
                raise TimeoutError(
                    f"reading {topic} ({isolation}) reached the end of {len(finished)} of "
                    f"{len(partitions)} partitions within {timeout_s:.0f} s"
                )
            message = consumer.poll(5.0)
            if message is None:
                continue
            error = message.error()
            if error is not None:
                if error.code() == KafkaError._PARTITION_EOF:
                    eof_partition = message.partition()
                    if eof_partition is not None:
                        if isolation == "read_uncommitted":
                            _check_reached_end(consumer, topic, eof_partition)
                        finished.add(eof_partition)
                    continue
                raise RuntimeError(f"reading {topic}: {error}")
            value = message.value()
            if value is not None:
                values.append(value)
        return values
    finally:
        consumer.close()


def _check_reached_end(consumer: Consumer, topic: str, partition: int) -> None:
    """With read_uncommitted the stable offset is the high watermark, so EOF must reach it.

    (For read_committed EOF is the last stable offset, which may sit below the high watermark.)
    """
    tp = TopicPartition(topic, partition)
    _low, high = consumer.get_watermark_offsets(tp, timeout=10)
    position = consumer.position([tp])[0].offset
    if 0 <= position < high:
        raise RuntimeError(f"{topic}[{partition}] read_uncommitted stopped at {position} of {high}")
