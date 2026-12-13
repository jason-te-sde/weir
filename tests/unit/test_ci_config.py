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


@pytest.mark.parametrize(("name", "minutes"), [("integration", 90), ("flaws", 150)])
def test_the_jobs_with_a_prebuilt_image_have_room_and_do_not_rebuild_it(
    name: str, minutes: int
) -> None:
    job = _load(ROOT / ".github" / "workflows" / "ci.yml")["jobs"][name]
    assert job["timeout-minutes"] == minutes
    up = [c for c in _run_commands(job) if c.startswith("docker compose up")]
    assert up == ["docker compose up -d --wait"]
    build = next(s for s in job["steps"] if "build-push-action" in s.get("uses", ""))
    compose = _load(ROOT / "compose.yaml")
    assert build["with"]["tags"] == compose["services"]["jobmanager"]["image"]
    assert build["with"]["tags"] == compose["services"]["taskmanager"]["image"]


def _integration_legs() -> dict[str, str]:
    job = _load(ROOT / ".github" / "workflows" / "ci.yml")["jobs"]["integration"]
    assert job["strategy"]["fail-fast"] is False
    legs = {leg["leg"]: str(leg["tests"]) for leg in job["strategy"]["matrix"]["include"]}
    assert len(legs) == len(job["strategy"]["matrix"]["include"])
    return legs


def test_the_integration_job_runs_in_parallel_legs_that_each_have_a_scenario_to_replay() -> None:
    legs = _integration_legs()
    assert set(legs) == {"three-kills", "seed-1", "seed-2", "stream-vs-batch", "rest"}
    assert legs["three-kills"] == "tests/integration/test_crash.py"
    assert (
        legs["seed-1"]
        == "tests/integration/test_flink_vs_reference.py::test_seed_matches_reference[1]"
    )
    assert (
        legs["seed-2"]
        == "tests/integration/test_flink_vs_reference.py::test_seed_matches_reference[2]"
    )
    assert legs["stream-vs-batch"] == "tests/integration/test_stream_vs_batch.py"


def test_the_rest_leg_runs_everything_the_other_legs_do_not() -> None:
    legs = _integration_legs()
    ignored = {
        part.removeprefix("--ignore=")
        for part in legs["rest"].split()
        if part.startswith("--ignore=")
    }
    assert legs["rest"].split()[0] == "tests/integration"
    on_their_own = {
        "tests/integration/test_crash.py",
        "tests/integration/test_flink_vs_reference.py",
        "tests/integration/test_stream_vs_batch.py",
    }
    assert ignored == on_their_own
    for path in on_their_own:
        assert (ROOT / path).is_file(), path
    # Each file left out of `rest` is run by a leg that names it.
    for path in on_their_own:
        assert any(tests.startswith(path) for leg, tests in legs.items() if leg != "rest"), path


def test_only_the_rest_leg_exports_the_image_cache_and_only_one_leg_builds_the_tools_image() -> (
    None
):
    job = _load(ROOT / ".github" / "workflows" / "ci.yml")["jobs"]["integration"]
    build = next(s for s in job["steps"] if "build-push-action" in s.get("uses", ""))
    assert build["with"]["cache-from"] == "type=gha"
    assert build["with"]["cache-to"] == "${{ matrix.leg == 'rest' && 'type=gha,mode=max' || '' }}"
    tools = [
        s
        for s in job["steps"]
        if "tools" in str(s.get("run", "")) and " down " not in str(s.get("run", ""))
    ]
    assert tools, "no step uses the tools image"
    for step in tools:
        assert step["if"] == "matrix.leg == 'stream-vs-batch'", step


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


def test_the_leg_selects_its_tests_through_an_array_not_an_unquoted_expansion() -> None:
    job = _load(ROOT / ".github" / "workflows" / "ci.yml")["jobs"]["integration"]
    step = next(s for s in job["steps"] if s.get("env", {}).get("TESTS"))
    assert 'read -r -a tests <<< "$TESTS"' in step["run"]
    assert 'uv run pytest "${tests[@]}"' in step["run"]
    assert "$TESTS" not in step["run"].replace('<<< "$TESTS"', "")


def _multihost() -> dict[str, Any]:
    return _load(ROOT / "docker" / "multihost.yaml")["services"]


def test_the_multihost_override_moves_addresses_and_leaves_the_job_alone() -> None:
    # The three-machine soak (docs/multihost-soak.md) must test the job CI tests: the override may
    # say where the broker and the JobManager listen and how the job reaches the broker, nothing
    # that shapes the job, the broker or the images.
    services = _multihost()
    assert set(services) == {"kafka", "jobmanager"}
    assert set(services["kafka"]) == {"ports", "environment"}
    assert set(services["kafka"]["environment"]) == {"KAFKA_ADVERTISED_LISTENERS"}
    assert set(services["jobmanager"]) == {"ports", "environment"}
    assert set(services["jobmanager"]["environment"]) == {"WEIR_BOOTSTRAP"}


def test_the_job_reaches_the_broker_at_the_address_the_broker_advertises() -> None:
    services = _multihost()
    internal, external = services["kafka"]["environment"]["KAFKA_ADVERTISED_LISTENERS"].split(",")
    # The broker writes transaction markers to itself through the inter-broker listener, so that
    # one keeps the container's own name; only the external listener moves.
    assert internal == "INTERNAL://kafka:9092"
    assert external == "EXTERNAL://" + services["jobmanager"]["environment"]["WEIR_BOOTSTRAP"]
    assert external.endswith(":19092")


def test_the_multihost_ports_are_bound_to_a_named_private_address() -> None:
    expected = {
        "kafka": (
            "${WEIR_KAFKA_IP:?set WEIR_KAFKA_IP to the private address of the broker}:19092:19092"
        ),
        "jobmanager": (
            "${WEIR_FLINK_IP:?set WEIR_FLINK_IP to the private address of the JobManager}:8081:8081"
        ),
    }
    for name, service in _multihost().items():
        assert service["ports"] == [expected[name]], name
