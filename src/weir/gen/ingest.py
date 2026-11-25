import hashlib


def partition_for(account_id: str, partitions: int) -> int:
    """The partition an account's records are produced to (and so the Flink key group's source)."""
    if partitions < 1:
        raise ValueError(f"partitions must be at least 1, got {partitions}")
    digest = hashlib.sha256(account_id.encode("utf-8")).hexdigest()
    return int(digest[:8], 16) % partitions
