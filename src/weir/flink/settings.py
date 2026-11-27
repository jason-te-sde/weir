"""The Flink configuration of the job, free of PyFlink imports so that tests can read it."""

from collections.abc import Mapping

PYTHON = "/opt/venv/bin/python"
CHECKPOINT_TIMEOUT_MS = 120_000
DEFAULT_TXN_TIMEOUT_MS = 300_000

FLINK_SETTINGS: dict[str, str] = {
    "python.client.executable": PYTHON,
    "python.executable": PYTHON,
    # PyFlink applies the timers a Python function registers asynchronously, and does not apply
    # those of the bundle it flushes for a checkpoint barrier before taking the snapshot. With one
    # element per bundle there is nothing left to flush at the barrier (docs/design/0010).
    "python.fn-execution.bundle.size": "1",
    "state.backend.type": "rocksdb",
    "execution.checkpointing.incremental": "true",
    "execution.checkpointing.dir": "file:///checkpoints",
    "execution.checkpointing.interval": "2000 ms",
    # A checkpoint must finish well inside the sinks' transaction timeout (docs/design/0011).
    "execution.checkpointing.timeout": f"{CHECKPOINT_TIMEOUT_MS} ms",
    "execution.checkpointing.tolerable-failed-checkpoints": "0",
    "restart-strategy.type": "fixed-delay",
    "restart-strategy.fixed-delay.attempts": "1000",
    "restart-strategy.fixed-delay.delay": "2 s",
}


def settings_from_env(env: Mapping[str, str]) -> dict[str, str]:
    """FLINK_SETTINGS with the checkpoint interval taken from WEIR_CHECKPOINT_MS if it is set."""
    settings = dict(FLINK_SETTINGS)
    raw = env.get("WEIR_CHECKPOINT_MS")
    if raw is None:
        return settings
    try:
        interval_ms = int(raw)
    except ValueError:
        raise ValueError(f"WEIR_CHECKPOINT_MS={raw!r} is not an integer") from None
    if interval_ms < 1:
        raise ValueError(f"WEIR_CHECKPOINT_MS={raw!r} is below the limit: at least 1 ms")
    settings["execution.checkpointing.interval"] = f"{interval_ms} ms"
    return settings


def txn_timeout_from_env(env: Mapping[str, str]) -> int:
    """The sinks' transaction timeout: WEIR_TXN_TIMEOUT_MS if it is set, else the default."""
    raw = env.get("WEIR_TXN_TIMEOUT_MS")
    if raw is None:
        return DEFAULT_TXN_TIMEOUT_MS
    try:
        return int(raw)
    except ValueError:
        raise ValueError(f"WEIR_TXN_TIMEOUT_MS={raw!r} is not an integer") from None
