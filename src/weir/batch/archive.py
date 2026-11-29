"""Archive Kafka topics to Parquet: one file per topic, a row per committed record."""

import time
from collections.abc import Sequence
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from confluent_kafka import OFFSET_BEGINNING, Consumer, KafkaError, TopicPartition

SCHEMA = pa.schema(
    [
        ("partition", pa.int32()),
        ("offset", pa.int64()),
        ("timestamp", pa.int64()),
        ("value", pa.binary()),
    ]
)


def archive_path(archive_dir: Path, topic: str) -> Path:
    return archive_dir / f"{topic}.parquet"


def _position(value: int | None, topic: str) -> int:
    if value is None:
        raise RuntimeError(f"a record of {topic} came back without a partition or offset")
    return value


def _read_topic(
    bootstrap: str, topic: str, timeout_s: float
) -> list[tuple[int, int, int, bytes | None]]:
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": "weir-archive",
            "enable.auto.commit": False,
            "enable.partition.eof": True,
            "isolation.level": "read_committed",
            "auto.offset.reset": "earliest",
        }
    )
    try:
        partitions = sorted(consumer.list_topics(topic, timeout=15).topics[topic].partitions)
        consumer.assign([TopicPartition(topic, p, OFFSET_BEGINNING) for p in partitions])
        deadline = time.monotonic() + timeout_s
        finished: set[int] = set()
        rows: list[tuple[int, int, int, bytes | None]] = []
        while len(finished) < len(partitions):
            if time.monotonic() > deadline:
                raise TimeoutError(
                    f"archiving {topic} reached the end of {len(finished)} of "
                    f"{len(partitions)} partitions within {timeout_s:.0f} s"
                )
            message = consumer.poll(5.0)
            if message is None:
                continue
            error = message.error()
            if error is not None:
                if error.code() == KafkaError._PARTITION_EOF:
                    finished.add(_position(message.partition(), topic))
                    continue
                raise RuntimeError(f"archiving {topic}: {error}")
            _kind, timestamp = message.timestamp()
            rows.append(
                (
                    _position(message.partition(), topic),
                    _position(message.offset(), topic),
                    timestamp,
                    message.value(),
                )
            )
        return sorted(rows, key=lambda row: (row[0], row[1]))
    finally:
        consumer.close()


def archive(
    bootstrap: str, topics: Sequence[str], out_dir: Path, timeout_s: float = 120
) -> dict[str, int]:
    """Write `<out_dir>/<topic>.parquet` for each topic; return the row count per topic.

    Records are read `read_committed`, so an aborted transaction leaves nothing behind. A null
    value (a tombstone) is kept as a null `value`.
    """
    out_dir.mkdir(parents=True, exist_ok=True)
    counts: dict[str, int] = {}
    for topic in topics:
        rows = _read_topic(bootstrap, topic, timeout_s)
        columns = list(zip(*rows, strict=True)) if rows else [(), (), (), ()]
        table = pa.Table.from_arrays(
            [
                pa.array(column, type=field.type)
                for column, field in zip(columns, SCHEMA, strict=True)
            ],
            schema=SCHEMA,
        )
        pq.write_table(table, archive_path(out_dir, topic))
        counts[topic] = len(rows)
    return counts


def read_values(archive_dir: Path, topic: str) -> list[bytes]:
    """The non-null record values of one archived topic."""
    table = pq.read_table(archive_path(archive_dir, topic), columns=["value"])
    return [value for value in table.column("value").to_pylist() if value is not None]
