import threading
from collections.abc import Callable
from types import SimpleNamespace
from typing import Any

import pytest
from confluent_kafka import KafkaError

from weir.core.model import ProducedRecord
from weir.harness import kafka_io


def test_produce_refuses_an_arrival_time_that_decreases_within_a_partition() -> None:
    records = [
        ProducedRecord(0, 0, 1_000, b"a"),
        ProducedRecord(1, 0, 5_000, b"b"),
        ProducedRecord(0, 1, 2_000, b"c"),
        ProducedRecord(1, 1, 4_999, b"d"),
    ]
    # The bootstrap address is unreachable: the refusal must come before any connection.
    with pytest.raises(ValueError, match=r"partition 1.*offset 1.*4999.*5000"):
        kafka_io.produce(records, "127.0.0.1:9")


def test_equal_arrival_times_within_a_partition_are_allowed() -> None:
    records = [ProducedRecord(0, 0, 1_000, b"a"), ProducedRecord(0, 1, 1_000, b"b")]
    kafka_io.check_arrival_order(records)


def test_arrival_times_may_differ_between_partitions() -> None:
    records = [ProducedRecord(0, 0, 9_000, b"a"), ProducedRecord(1, 0, 1_000, b"b")]
    kafka_io.check_arrival_order(records)


class FakeProducer:
    """Records what produce() sends, with the clock reading at each send."""

    sent: list[tuple[int, int]] = []
    stamps: list[tuple[int, int]] = []  # (partition, timestamp)
    now: Callable[[], float] = lambda: 0.0  # noqa: E731

    def __init__(self, _config: dict[str, Any]) -> None:
        pass

    def produce(
        self, _topic: str, *, value: bytes, partition: int, timestamp: int, **_k: Any
    ) -> None:
        FakeProducer.sent.append((partition, len(value)))
        FakeProducer.stamps.append((partition, timestamp))
        FakeProducer.times.append(FakeProducer.now())

    times: list[float] = []

    def poll(self, _timeout: float) -> int:
        return 0

    def flush(self, _timeout: float) -> int:
        return 0


class FakeTime:
    def __init__(self) -> None:
        self.now = 100.0
        self.sleeps: list[float] = []

    def monotonic(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


@pytest.fixture
def fake_time(monkeypatch: pytest.MonkeyPatch) -> FakeTime:
    fake = FakeTime()
    FakeProducer.sent, FakeProducer.times, FakeProducer.now = [], [], fake.monotonic
    FakeProducer.stamps = []
    monkeypatch.setattr(kafka_io, "Producer", FakeProducer)
    return fake


def _records() -> list[ProducedRecord]:
    # Partition 0 holds sizes 1, 3, 5 and partition 1 holds 2, 4 (the value's length marks it).
    return [
        ProducedRecord(0, 0, 1_000, b"a"),
        ProducedRecord(0, 1, 3_000, b"ccc"),
        ProducedRecord(0, 2, 5_000, b"eeeee"),
        ProducedRecord(1, 0, 2_000, b"bb"),
        ProducedRecord(1, 1, 4_000, b"dddd"),
    ]


def test_without_a_rate_everything_is_sent_at_once_in_the_given_order(fake_time: FakeTime) -> None:
    kafka_io.produce(_records(), "b", clock=fake_time.monotonic, sleep=fake_time.sleep)
    assert [size for _p, size in FakeProducer.sent] == [1, 3, 5, 2, 4]
    assert fake_time.sleeps == []


def test_with_a_rate_records_go_out_in_arrival_order(fake_time: FakeTime) -> None:
    kafka_io.produce(_records(), "b", rate=10, clock=fake_time.monotonic, sleep=fake_time.sleep)
    assert [size for _p, size in FakeProducer.sent] == [1, 2, 3, 4, 5]
    per_partition = [[s for p, s in FakeProducer.sent if p == part] for part in (0, 1)]
    assert per_partition == [[1, 3, 5], [2, 4]]


def test_with_a_rate_the_sends_are_spaced_by_the_rate(fake_time: FakeTime) -> None:
    kafka_io.produce(_records(), "b", rate=10, clock=fake_time.monotonic, sleep=fake_time.sleep)
    start = 100.0
    assert FakeProducer.times == pytest.approx([start + i / 10 for i in range(5)])
    assert sum(fake_time.sleeps) == pytest.approx(0.4)


def test_a_slow_producer_is_not_made_to_wait_for_time_it_already_lost(
    fake_time: FakeTime,
) -> None:
    # If sending itself takes longer than the interval, no sleep is owed and none is taken.
    def slow_clock() -> float:
        fake_time.now += 1.0
        return fake_time.now

    kafka_io.produce(_records(), "b", rate=10, clock=slow_clock, sleep=fake_time.sleep)
    assert fake_time.sleeps == []


@pytest.mark.parametrize("rate", [0, -5])
def test_a_rate_that_is_not_positive_is_refused_before_anything_is_sent(
    rate: float, fake_time: FakeTime
) -> None:
    with pytest.raises(ValueError, match="rate"):
        kafka_io.produce(_records(), "b", rate=rate, clock=fake_time.monotonic)
    assert FakeProducer.sent == []


@pytest.mark.parametrize("rate", [None, 10])
def test_the_kafka_timestamp_is_the_arrival_time_with_or_without_a_rate(
    rate: float | None, fake_time: FakeTime
) -> None:
    records = _records()
    kafka_io.produce(records, "b", rate=rate, clock=fake_time.monotonic, sleep=fake_time.sleep)
    assert sorted(FakeProducer.stamps) == sorted((r.partition, r.arrival_time) for r in records)


def test_equal_arrival_times_across_partitions_keep_the_given_order(fake_time: FakeTime) -> None:
    records = [
        ProducedRecord(1, 0, 1_000, b"x"),
        ProducedRecord(0, 0, 1_000, b"yy"),
        ProducedRecord(2, 0, 1_000, b"zzz"),
    ]
    kafka_io.produce(records, "b", rate=10, clock=fake_time.monotonic, sleep=fake_time.sleep)
    assert [p for p, _s in FakeProducer.sent] == [1, 0, 2]


@pytest.mark.parametrize("rate", [None, 10])
def test_a_set_stop_event_sends_nothing_further(rate: float | None, fake_time: FakeTime) -> None:
    stop = threading.Event()
    original = FakeProducer.produce

    def stopping_produce(self: FakeProducer, *args: Any, **kwargs: Any) -> None:
        original(self, *args, **kwargs)
        if len(FakeProducer.sent) == 2:
            stop.set()

    FakeProducer.produce = stopping_produce  # type: ignore[method-assign]
    try:
        kafka_io.produce(
            _records(), "b", rate=rate, stop=stop, clock=fake_time.monotonic, sleep=fake_time.sleep
        )
    finally:
        FakeProducer.produce = original  # type: ignore[method-assign]
    assert len(FakeProducer.sent) == 2


def test_a_stop_event_that_is_never_set_changes_nothing(fake_time: FakeTime) -> None:
    kafka_io.produce(_records(), "b", stop=threading.Event(), clock=fake_time.monotonic)
    assert len(FakeProducer.sent) == 5


class FakeMessage:
    def __init__(
        self, partition: int, value: bytes | None, error: KafkaError | None = None
    ) -> None:
        self._partition, self._value, self._error = partition, value, error

    def partition(self) -> int:
        return self._partition

    def value(self) -> bytes | None:
        return self._value

    def error(self) -> KafkaError | None:
        return self._error


class FakeConsumer:
    """A one-partition consumer over a log of data records (bytes) and control records (None).

    The offset of a log entry is its index, so the high watermark is the log's length. Control
    records are skipped silently, so the position stays at the offset after the last data record
    when the consumer reaches the end, as it does with a trailing transaction marker.
    """

    log: list[bytes | None] = []
    position_offset = 0
    seeks: list[int] = []
    eofs = 0
    invalid_after_seek = False  # position() is -1001 from a seek until a record is consumed
    after_seek = False
    on_first_eof: Callable[[list[bytes | None]], None] | None = None

    def __init__(self, _config: dict[str, Any]) -> None:
        pass

    def list_topics(self, topic: str, timeout: float) -> Any:
        partitions = {0: object()}
        return SimpleNamespace(topics={topic: SimpleNamespace(partitions=partitions)})

    def assign(self, _partitions: list[Any]) -> None:
        FakeConsumer.position_offset = 0

    def poll(self, _timeout: float) -> FakeMessage:
        log = FakeConsumer.log
        while FakeConsumer.position_offset < len(log):
            offset = FakeConsumer.position_offset
            value = log[offset]
            if value is None:
                # A control record: consumed silently, but the position only moves past it when a
                # data record follows (a trailing one leaves the position where it was).
                if any(v is not None for v in log[offset:]):
                    FakeConsumer.position_offset += 1
                    continue
                break
            FakeConsumer.position_offset += 1
            FakeConsumer.after_seek = False
            return FakeMessage(0, value)
        FakeConsumer.eofs += 1
        if FakeConsumer.eofs == 1 and FakeConsumer.on_first_eof is not None:
            FakeConsumer.on_first_eof(FakeConsumer.log)
        return FakeMessage(0, None, KafkaError(KafkaError._PARTITION_EOF))

    def get_watermark_offsets(self, _tp: Any, timeout: float) -> tuple[int, int]:
        return 0, len(FakeConsumer.log)

    def position(self, partitions: list[Any]) -> list[Any]:
        if FakeConsumer.invalid_after_seek and FakeConsumer.after_seek:
            return [SimpleNamespace(offset=-1001)]
        return [SimpleNamespace(offset=FakeConsumer.position_offset)]

    def seek(self, tp: Any) -> None:
        FakeConsumer.seeks.append(tp.offset)
        FakeConsumer.after_seek = True
        FakeConsumer.position_offset = tp.offset

    def close(self) -> None:
        pass


@pytest.fixture
def fake_consumer(monkeypatch: pytest.MonkeyPatch) -> type[FakeConsumer]:
    FakeConsumer.log, FakeConsumer.position_offset = [], 0
    FakeConsumer.seeks, FakeConsumer.eofs, FakeConsumer.on_first_eof = [], 0, None
    FakeConsumer.invalid_after_seek = FakeConsumer.after_seek = False
    monkeypatch.setattr(kafka_io, "Consumer", FakeConsumer)
    return FakeConsumer


def test_a_trailing_control_record_gap_is_accepted_after_one_recheck(
    fake_consumer: type[FakeConsumer],
) -> None:
    fake_consumer.log = [b"a", b"b", None]  # a transaction marker after the last data record
    assert kafka_io.read_all("b", "t", "read_uncommitted") == [b"a", b"b"]
    assert fake_consumer.seeks == [2]  # the position was below the high watermark: one recheck
    assert fake_consumer.eofs == 2


def test_a_record_appended_after_the_first_eof_is_read_not_dropped(
    fake_consumer: type[FakeConsumer],
) -> None:
    fake_consumer.log = [b"a", b"b"]
    fake_consumer.on_first_eof = lambda log: log.append(b"c")
    assert kafka_io.read_all("b", "t", "read_uncommitted") == [b"a", b"b", b"c"]


def test_an_eof_at_the_high_watermark_finishes_without_a_seek(
    fake_consumer: type[FakeConsumer],
) -> None:
    fake_consumer.log = [b"a", b"b"]
    assert kafka_io.read_all("b", "t", "read_uncommitted") == [b"a", b"b"]
    assert fake_consumer.seeks == []
    assert fake_consumer.eofs == 1


def test_a_data_record_clears_the_recheck_of_its_partition(
    fake_consumer: type[FakeConsumer],
) -> None:
    # A marker, then (appended after the first EOF) a record and another marker: the second gap
    # is a new one and gets its own recheck.
    fake_consumer.log = [b"a", None]
    fake_consumer.on_first_eof = lambda log: log.extend([b"b", None])
    assert kafka_io.read_all("b", "t", "read_uncommitted") == [b"a", b"b"]
    assert fake_consumer.seeks == [1, 3]


def test_a_committed_read_never_seeks(fake_consumer: type[FakeConsumer]) -> None:
    fake_consumer.log = [b"a", None]
    assert kafka_io.read_all("b", "t", "read_committed") == [b"a"]
    assert fake_consumer.seeks == []


def test_an_eof_after_a_seek_with_no_valid_position_finishes_the_partition(
    fake_consumer: type[FakeConsumer],
) -> None:
    # librdkafka reports OFFSET_INVALID (-1001) as the position right after a seek, until a record
    # is consumed. The EOF that follows the re-fetch delivered no data record, so it ends the read.
    fake_consumer.invalid_after_seek = True
    fake_consumer.log = [b"a", None]
    assert kafka_io.read_all("b", "t", "read_uncommitted") == [b"a"]
    assert fake_consumer.seeks == [1]
    assert fake_consumer.eofs == 2


def test_a_record_appended_after_a_seek_is_still_read_when_the_position_is_invalid(
    fake_consumer: type[FakeConsumer],
) -> None:
    fake_consumer.invalid_after_seek = True
    fake_consumer.log = [b"a", None]
    fake_consumer.on_first_eof = lambda log: log.append(b"b")
    assert kafka_io.read_all("b", "t", "read_uncommitted") == [b"a", b"b"]


def _stub_consumer(positions: dict[int, int], high: int, seeks: list[tuple[int, int]]) -> Any:
    return SimpleNamespace(
        get_watermark_offsets=lambda _tp, timeout: (0, high),
        position=lambda tps: [SimpleNamespace(offset=positions[tps[0].partition])],
        seek=lambda tp: seeks.append((tp.partition, tp.offset)),
    )


def test_the_recheck_is_kept_per_partition() -> None:
    seeks: list[tuple[int, int]] = []
    consumer = _stub_consumer({0: 5, 1: 5}, 8, seeks)
    rechecked: dict[int, int] = {}
    assert not kafka_io._reached_end(consumer, "t", 0, rechecked)  # seeks partition 0
    # Partition 1 stops at the same position: it is its first EOF there, so it is sought too.
    assert not kafka_io._reached_end(consumer, "t", 1, rechecked)
    assert seeks == [(0, 5), (1, 5)]
    assert kafka_io._reached_end(consumer, "t", 0, rechecked)  # the second EOF at 5 finishes 0
    assert rechecked == {0: 5, 1: 5}
