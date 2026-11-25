"""The Flink configuration of the job, free of PyFlink imports so that tests can read it."""

PYTHON = "/opt/venv/bin/python"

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
    "restart-strategy.type": "fixed-delay",
    "restart-strategy.fixed-delay.attempts": "1000",
    "restart-strategy.fixed-delay.delay": "2 s",
}
