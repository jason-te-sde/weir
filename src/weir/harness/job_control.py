import re
import subprocess
import time
from collections.abc import Mapping
from pathlib import Path

from weir.harness.flink_rest import FlinkRest

_ROOT = Path(__file__).resolve().parents[3]
_JOB_PATH = "/opt/weir/src/weir/flink/job.py"
_PYTHON = "/opt/venv/bin/python"
_TERMINAL = {"CANCELED", "FAILED", "FINISHED"}


class JobRefused(RuntimeError):
    """`flink run` exited non-zero; the message carries the job's own refusal text."""


def compose(*args: str, check: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["docker", "compose", *args],
        cwd=_ROOT,
        capture_output=True,
        text=True,
        check=check,
    )


def submit(env: Mapping[str, str] | None = None, parallelism: int = 2) -> str:
    """Submit the Flink job through the jobmanager container and return its job id."""
    command = ["exec", "-T"]
    for name, value in (env or {}).items():
        command += ["-e", f"{name}={value}"]
    command += [
        "jobmanager",
        "flink",
        "run",
        "-d",
        "-p",
        str(parallelism),
        "-pyclientexec",
        _PYTHON,
        "-pyexec",
        _PYTHON,
        "-py",
        _JOB_PATH,
    ]
    result = compose(*command, check=False)
    output = f"{result.stdout}\n{result.stderr}"
    if result.returncode != 0:
        raise JobRefused(output.strip())
    match = re.search(r"JobID ([0-9a-f]{32})", output)
    if match is None:
        raise JobRefused(f"flink run printed no job id:\n{output.strip()}")
    return match.group(1)


def wait_running(job_id: str, timeout_s: int = 120, rest: FlinkRest | None = None) -> None:
    rest = rest or FlinkRest()
    deadline = time.monotonic() + timeout_s
    state = "UNKNOWN"
    while time.monotonic() < deadline:
        state = str(rest.job(job_id)["state"])
        if state == "RUNNING":
            return
        if state in {"FAILED", "CANCELED", "FINISHED"}:
            raise RuntimeError(f"job {job_id} is {state}, expected RUNNING")
        time.sleep(1)
    raise TimeoutError(f"job {job_id} is {state} after {timeout_s} s, expected RUNNING")


def cancel_all(rest: FlinkRest | None = None, timeout_s: int = 60) -> None:
    """Cancel every non-terminal job and wait until all jobs are CANCELED, FAILED or FINISHED."""
    rest = rest or FlinkRest()
    for job in rest.jobs():
        if job["state"] not in _TERMINAL:
            rest.cancel(job["jid"])
    deadline = time.monotonic() + timeout_s
    while True:
        waiting = {j["jid"]: j["state"] for j in rest.jobs() if j["state"] not in _TERMINAL}
        if not waiting:
            return
        if time.monotonic() > deadline:
            raise TimeoutError(f"jobs not terminal {timeout_s} s after cancel: {waiting}")
        time.sleep(1)
