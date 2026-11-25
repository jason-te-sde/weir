import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def quickstart_commands() -> list[str]:
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    section = readme.split("## Quickstart", 1)[1].split("\n## ", 1)[0]
    block = re.search(r"```bash\n(.*?)```", section, re.DOTALL)
    assert block, "the README quickstart has no bash block"
    return [line.strip() for line in block.group(1).splitlines() if line.strip()]


def test_the_quickstart_is_two_docker_commands() -> None:
    assert quickstart_commands() == [
        "docker compose up -d --build --wait",
        "docker compose run --rm tools weir demo",
    ]


def test_the_demo_script_runs_exactly_the_quickstart() -> None:
    script = (ROOT / "scripts" / "demo.sh").read_text(encoding="utf-8")
    commands = [line for line in script.splitlines() if line.startswith("docker ")]
    assert commands == quickstart_commands()


def test_the_clean_clone_job_runs_exactly_the_quickstart() -> None:
    workflow = (ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    job = workflow.split("\n  clean-clone:", 1)[1]
    commands = [
        line.split("run: ", 1)[1].strip()
        for line in job.splitlines()
        if line.strip().startswith("run: docker compose ")
    ]
    assert commands[:2] == quickstart_commands()
