import os
import subprocess

import boto3
from confluent_kafka.admin import AdminClient, ConfigResource

from weir.harness.flink_rest import FlinkRest
from weir.harness.topics import TOPICS


def test_topics_have_four_partitions_and_infinite_retention(bootstrap: str) -> None:
    admin = AdminClient({"bootstrap.servers": bootstrap})
    metadata = admin.list_topics(timeout=10).topics
    for topic in TOPICS:
        assert topic in metadata, f"{topic} is missing; run `uv run weir topics reset`"
        assert len(metadata[topic].partitions) == 4
        resource = ConfigResource(ConfigResource.Type.TOPIC, topic)
        config = admin.describe_configs([resource])[resource].result()
        assert config["retention.ms"].value == "-1"


def test_flink_has_at_least_four_free_slots(rest: FlinkRest) -> None:
    assert rest.overview()["slots-available"] >= 4


def test_taskmanager_python_imports_pyflink_and_weir_core() -> None:
    result = subprocess.run(
        [
            "docker",
            "compose",
            "exec",
            "-T",
            "taskmanager",
            "/opt/venv/bin/python",
            "-c",
            "import pyflink, weir.core.decode",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr


def test_moto_answers() -> None:
    sns = boto3.client(
        "sns",
        endpoint_url=os.environ.get("WEIR_MOTO_ENDPOINT", "http://127.0.0.1:5050"),
        region_name="us-east-1",
        aws_access_key_id="test",
        aws_secret_access_key="test",
    )
    assert "Topics" in sns.list_topics()
