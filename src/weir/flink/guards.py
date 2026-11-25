def check_source_parallelism(parallelism: int, partitions: int, topic: str = "weir.events") -> None:
    """Refuse a source parallelism above the partition count.

    A source subtask with no partition holds its watermark at Long.MIN_VALUE, so every
    event-time timer downstream would wait forever and the job would emit nothing.
    """
    if parallelism > partitions:
        raise SystemExit(
            f"source parallelism {parallelism} exceeds {partitions} partitions of {topic}"
        )


def check_checkpoint_within_transaction(
    interval_ms: int, checkpoint_timeout_ms: int, txn_timeout_ms: int
) -> None:
    """Refuse settings under which a checkpoint can complete after its transactions expired.

    A sink transaction lives from one barrier until the next checkpoint commits it, so about an
    interval plus a checkpoint's duration; the half left over covers a restart and the commit.
    """
    if interval_ms + checkpoint_timeout_ms > txn_timeout_ms // 2:
        raise SystemExit(
            f"checkpoint interval {interval_ms} ms (WEIR_CHECKPOINT_MS) plus checkpoint timeout "
            f"{checkpoint_timeout_ms} ms exceeds half of the transaction timeout "
            f"{txn_timeout_ms} ms (WEIR_TXN_TIMEOUT_MS): a checkpoint could complete after the "
            f"broker aborted its transactions, and the committer would drop their records"
        )


def check_transaction_timeout(timeout_ms: int, broker_max_ms: int) -> None:
    """Refuse a sink transaction timeout the broker would not honour."""
    if timeout_ms > broker_max_ms:
        raise SystemExit(
            f"WEIR_TXN_TIMEOUT_MS={timeout_ms} exceeds broker transaction.max.timeout.ms "
            f"{broker_max_ms}"
        )
