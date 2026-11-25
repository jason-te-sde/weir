def check_source_parallelism(parallelism: int, partitions: int, topic: str = "weir.events") -> None:
    """Refuse a source parallelism above the partition count.

    A source subtask with no partition holds its watermark at Long.MIN_VALUE, so every
    event-time timer downstream would wait forever and the job would emit nothing.
    """
    if parallelism > partitions:
        raise SystemExit(
            f"source parallelism {parallelism} exceeds {partitions} partitions of {topic}"
        )


def check_transaction_timeout(timeout_ms: int, broker_max_ms: int) -> None:
    """Refuse a sink transaction timeout the broker would not honour."""
    if timeout_ms > broker_max_ms:
        raise SystemExit(
            f"WEIR_TXN_TIMEOUT_MS={timeout_ms} exceeds broker transaction.max.timeout.ms "
            f"{broker_max_ms}"
        )
