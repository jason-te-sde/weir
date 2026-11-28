import threading
from collections.abc import Callable
from typing import Any

import pytest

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
