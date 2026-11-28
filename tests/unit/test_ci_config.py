"""Pins of the repository's CI, compose and Dependabot configuration."""

from pathlib import Path
from typing import Any

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
WORKFLOWS = sorted((ROOT / ".github" / "workflows").glob("*.yml"))


def _load(path: Path) -> dict[str, Any]:
    document = yaml.safe_load(path.read_text(encoding="utf-8"))
    assert isinstance(document, dict)
    return document


def _run_commands(job: dict[str, Any]) -> list[str]:
    return [str(step["run"]) for step in job["steps"] if "run" in step]


@pytest.mark.parametrize("path", WORKFLOWS, ids=lambda p: p.name)
def test_every_workflow_is_read_only_by_default(path: Path) -> None:
    assert _load(path)["permissions"] == {"contents": "read"}


def test_the_weekly_soak_runs_ten_kills_with_a_budget_of_its_own() -> None:
    weekly = _load(ROOT / ".github" / "workflows" / "weekly.yml")
    job = weekly["jobs"]["soak"]
    commands = [c for c in _run_commands(job) if "weir run" in c and "--kills" in c]
    assert commands, "the soak does not call weir run with --kills"
    soak = " ".join(commands)
    assert '--seed "${SEED}"' in soak
    assert "--kills 10" in soak
    assert "--timeout 3000" in soak
    # The budget applies to each of two waits, so the job limit must exceed twice of it.
    assert job["timeout-minutes"] >= 2 * 3000 // 60 + 30


@pytest.mark.parametrize("name", ["integration", "flaws"])
def test_the_jobs_with_a_prebuilt_image_have_room_and_do_not_rebuild_it(name: str) -> None:
    job = _load(ROOT / ".github" / "workflows" / "ci.yml")["jobs"][name]
    assert job["timeout-minutes"] == 150
    up = [c for c in _run_commands(job) if c.startswith("docker compose up")]
    assert up == ["docker compose up -d --wait"]
    build = next(s for s in job["steps"] if "build-push-action" in s.get("uses", ""))
    compose = _load(ROOT / "compose.yaml")
    assert build["with"]["tags"] == compose["services"]["jobmanager"]["image"]
    assert build["with"]["tags"] == compose["services"]["taskmanager"]["image"]


def test_the_clean_clone_job_builds_as_the_quickstart_does() -> None:
    job = _load(ROOT / ".github" / "workflows" / "ci.yml")["jobs"]["clean-clone"]
    assert "docker compose up -d --build --wait" in _run_commands(job)


def test_every_published_port_is_bound_to_loopback() -> None:
    services = _load(ROOT / "compose.yaml")["services"]
    published = [port for service in services.values() for port in service.get("ports", [])]
    assert published, "no published ports found"
    for port in published:
        assert str(port).startswith("127.0.0.1:"), port


def test_the_build_context_leaves_out_hidden_directories_without_naming_any_tool() -> None:
    lines = (ROOT / ".dockerignore").read_text(encoding="utf-8").splitlines()
    assert ".*" in lines
    assert not [line for line in lines if line.startswith("!")], "nothing hidden is needed"


def test_dependabot_reads_the_uv_lockfile_and_stays_monthly_and_grouped() -> None:
    updates = {
        u["package-ecosystem"]: u for u in _load(ROOT / ".github" / "dependabot.yml")["updates"]
    }
    assert "pip" not in updates
    assert set(updates) == {"uv", "github-actions", "docker"}
    for update in updates.values():
        assert update["schedule"]["interval"] == "monthly"
        assert update["groups"]


def test_the_taskmanager_is_restarted_when_it_exits_with_an_error() -> None:
    # Beam's reference-count error during a failover cancel ends the process with code 1.
    taskmanager = _load(ROOT / "compose.yaml")["services"]["taskmanager"]
    assert taskmanager["restart"] == "on-failure"
