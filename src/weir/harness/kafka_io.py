import threading
import time
from collections.abc import Callable, Sequence
from typing import Literal

from confluent_kafka import OFFSET_BEGINNING, Consumer, KafkaError, Producer, TopicPartition

from weir.core.model import ProducedRecord


def check_arrival_order(records: Sequence[ProducedRecord]) -> None:
    """Refuse records whose arrival time decreases along a partition, in the order given.

    The design relies on arrival times never decreasing within a partition (docs/semantics.md);
    this is the one place where records enter Kafka, so it is where the promise is checked.
    """
    last: dict[int, ProducedRecord] = {}
    for record in records:
        before = last.get(record.partition)
        if before is not None and record.arrival_time < before.arrival_time:
            raise ValueError(
                f"arrival time decreases on partition {record.partition}: offset {record.offset} "
                f"has {record.arrival_time} ms, after offset {before.offset} with "
                f"{before.arrival_time} ms"
            )
        last[record.partition] = record


def produce(
    records: Sequence[ProducedRecord],
    bootstrap: str,
    topic: str = "weir.events",
    *,
    rate: float | None = None,
    stop: threading.Event | None = None,
    clock: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
) -> None:
    """Write each record to its own partition with its arrival time as the Kafka timestamp.

    Without `rate` everything is sent at once, in the order given. With `rate` (records per
    second) the records are sent in arrival order, one every 1 / rate seconds, so a replay can
    be held to the speed of a slow reader's machine; the Kafka timestamps are the same either way,
    so the results do not change. `stop`, if given, is checked before each record: once it is set
    nothing further is sent, what was sent is flushed, and the call returns. `clock` and `sleep`
    are injectable for tests.

    Raises ValueError, before anything is sent, if arrival time decreases within a partition or
    `rate` is not positive.
    """
    if rate is not None and rate <= 0:
        raise ValueError(f"rate must be positive, got {rate:g}")
    check_arrival_order(records)
    if rate is not None:
        records = sorted(records, key=lambda record: record.arrival_time)  # stable per partition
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
    started = clock()
    for index, record in enumerate(records):
        if stop is not None and stop.is_set():
            break
        if rate is not None:
            owed = started + index / rate - clock()
            if owed > 0:
                sleep(owed)
            if stop is not None and stop.is_set():
                break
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
        rechecked: dict[int, int] = {}  # partition -> the position it was sought back to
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
                        if isolation == "read_uncommitted" and not _reached_end(
                            consumer, topic, eof_partition, rechecked
                        ):
                            continue
                        finished.add(eof_partition)
                    continue
                raise RuntimeError(f"reading {topic}: {error}")
            # Any record from the partition, whatever its value, ends its recheck.
            record_partition = message.partition()
            if record_partition is not None:
                rechecked.pop(record_partition, None)
            value = message.value()
            if value is not None:
                values.append(value)
        return values
    finally:
        consumer.close()


def _reached_end(consumer: Consumer, topic: str, partition: int, rechecked: dict[int, int]) -> bool:
    """Whether an EOF on a read_uncommitted partition is its end; if not, read on from `position`.

    With read_uncommitted the stable offset is the high watermark, so an EOF at or past the high
    watermark fetched just after it ends the partition. An EOF below it means records or
    transaction markers were appended after the EOF (librdkafka steps its position past a trailing
    marker, so a marker that was already there leaves the position at the high watermark). The
    partition is then sought back to its position and read on: a data record that was appended is
    read, not dropped. A seek makes librdkafka fetch again and emit another EOF, and right after a
    seek `position()` is OFFSET_INVALID (-1001) until a record is consumed. So the next EOF finds a
    negative position, or the same position as `rechecked` holds, and ends the partition: that EOF
    follows a re-fetch that delivered no data record from it. In practice the negative position is
    what ends a rechecked partition. A data record from the partition clears its recheck state.

    (For read_committed EOF is the last stable offset, which may sit below the high watermark, and
    this check is not used.)
    """
    tp = TopicPartition(topic, partition)
    _low, high = consumer.get_watermark_offsets(tp, timeout=10)
    position = consumer.position([tp])[0].offset
    if position < 0 or position >= high:
        rechecked.pop(partition, None)
        return True
    if rechecked.get(partition) == position:
        return True
    rechecked[partition] = position
    consumer.seek(TopicPartition(topic, partition, position))
    return False
