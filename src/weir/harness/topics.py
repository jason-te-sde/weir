import time
from collections.abc import Callable

from confluent_kafka.admin import AdminClient
from confluent_kafka.cimpl import NewTopic

TOPICS: tuple[str, ...] = (
    "weir.events",
    "weir.decisions",
    "weir.recon",
    "weir.late",
    "weir.dlq",
)

_WAIT_SECONDS = 60.0


def _wait(what: str, done: Callable[[], bool]) -> None:
    deadline = time.monotonic() + _WAIT_SECONDS
    while not done():
        if time.monotonic() > deadline:
            raise TimeoutError(f"{what} did not happen within {_WAIT_SECONDS:.0f} s")
        time.sleep(0.25)


def reset_topics(bootstrap: str, partitions: int = 4) -> None:
    """Delete the weir topics if present, then create them empty with infinite retention."""
    admin = AdminClient({"bootstrap.servers": bootstrap})

    existing = set(admin.list_topics(timeout=10).topics) & set(TOPICS)
    if existing:
        for future in admin.delete_topics(sorted(existing)).values():
            future.result()
        _wait(
            f"deleting topics {sorted(existing)}",
            lambda: not set(admin.list_topics(timeout=10).topics) & existing,
        )

    created = admin.create_topics(
        [
            NewTopic(
                topic,
                num_partitions=partitions,
                replication_factor=1,
                config={"retention.ms": "-1"},
            )
            for topic in TOPICS
        ]
    )
    for future in created.values():
        future.result()

    def all_have_leaders() -> bool:
        metadata = admin.list_topics(timeout=10).topics
        for topic in TOPICS:
            entry = metadata.get(topic)
            if entry is None or len(entry.partitions) != partitions:
                return False
            if any(p.leader < 0 for p in entry.partitions.values()):
                return False
        return True

    _wait(f"{partitions} partitions with leaders on every weir topic", all_have_leaders)
