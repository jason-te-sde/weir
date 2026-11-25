import subprocess
import sys
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "check_versions.py"

COMPOSE_OK = "services:\n  kafka:\n    image: ${KAFKA_IMAGE:-apache/kafka:4.2.2}\n"


def _fixture(
    root: Path,
    env: str,
    dockerfile: str,
    compose: str = COMPOSE_OK,
) -> None:
    (root / "docker" / "tools").mkdir(parents=True)
    (root / "docker" / "versions.env").write_text(env)
    (root / "docker" / "tools" / "Dockerfile").write_text(dockerfile)
    (root / "compose.yaml").write_text(compose)


def _run(root: Path) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, str(SCRIPT), "--root", str(root)],
        capture_output=True,
        text=True,
        check=False,
    )


def test_detects_mismatch(tmp_path: Path) -> None:
    _fixture(
        tmp_path,
        "PYSPARK_VERSION=4.3.0\nKAFKA_IMAGE=apache/kafka:4.2.2\n",
        "FROM scratch\nARG PYSPARK_VERSION=4.2.0\n",
    )
    result = _run(tmp_path)
    assert result.returncode == 1
    assert "4.2.0" in result.stderr
    assert "4.3.0" in result.stderr
    assert "PYSPARK_VERSION" in result.stderr


def test_detects_compose_image_mismatch(tmp_path: Path) -> None:
    _fixture(
        tmp_path,
        "KAFKA_IMAGE=apache/kafka:4.2.3\n",
        "FROM scratch\n",
    )
    result = _run(tmp_path)
    assert result.returncode == 1
    assert "apache/kafka:4.2.2" in result.stderr
    assert "apache/kafka:4.2.3" in result.stderr


def test_agreeing_pins_pass(tmp_path: Path) -> None:
    _fixture(
        tmp_path,
        "PYSPARK_VERSION=4.3.0\nKAFKA_IMAGE=apache/kafka:4.2.2\n",
        "FROM scratch\nARG PYSPARK_VERSION=4.3.0\n",
    )
    result = _run(tmp_path)
    assert result.returncode == 0, result.stderr


def test_repository_pins_agree() -> None:
    result = _run(SCRIPT.parents[1])
    assert result.returncode == 0, result.stderr


def test_detects_lockfile_mismatch(tmp_path: Path) -> None:
    _fixture(
        tmp_path,
        "CONFLUENT_KAFKA_VERSION=2.16.2\nKAFKA_IMAGE=apache/kafka:4.2.2\n",
        "FROM scratch\n",
    )
    (tmp_path / "uv.lock").write_text('[[package]]\nname = "confluent-kafka"\nversion = "2.17.0"\n')
    result = _run(tmp_path)
    assert result.returncode == 1
    assert "2.16.2" in result.stderr
    assert "2.17.0" in result.stderr
