import os
import sqlite3
import subprocess
import sys
import uuid
from pathlib import Path

from confluent_kafka import Producer

from weir.alerts.bridge import CRASH_EXIT_CODE, run_bridge
from weir.alerts.consumer import drain
from weir.alerts.ids import expected_alerts
from weir.alerts.setup import client, ensure
from weir.core.config import Config
from weir.gen.scenario import ScenarioSpec, generate
from weir.harness.topics import reset_topics
from weir.reference import runtime as reference
from weir.reference.runtime import Outputs

MOTO = os.environ.get("WEIR_MOTO_ENDPOINT", "http://localhost:5050")
BOOTSTRAP = os.environ.get("WEIR_BOOTSTRAP", "localhost:19092")
CFG2H = Config(settle_window_ms=7_200_000)
CRASH_AFTER = 50
# moto's SQS send slows linearly with queue depth, so the full 400-account scenario (27,000
# alerts) takes half an hour. Five accounts still carry every anomaly and give ~3,700 alerts.
SCENARIO_ACCOUNTS = 5
REPO_ROOT = Path(__file__).resolve().parents[2]


def write_outputs_transactionally(outputs: Outputs) -> None:
    """Commit the expected decisions and recon records in one Kafka transaction."""
    producer = Producer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "transactional.id": f"weir-test-alerts-{uuid.uuid4()}",
        }
    )
    producer.init_transactions(30)
    producer.begin_transaction()
    for topic, records in (("weir.decisions", outputs.decisions), ("weir.recon", outputs.recon)):
        for record in records:
            producer.produce(topic, value=record)
    producer.commit_transaction(60)


def stored_ids(db_path: Path) -> set[str]:
    db = sqlite3.connect(db_path)
    try:
        return {row[0] for row in db.execute("SELECT alert_id FROM alerts")}
    finally:
        db.close()


def test_crash_between_publish_and_commit_neither_loses_nor_duplicates(tmp_path: Path) -> None:
    expected = reference.run(generate(ScenarioSpec(1, accounts=SCENARIO_ACCOUNTS), CFG2H), CFG2H)
    reset_topics(BOOTSTRAP)
    write_outputs_transactionally(expected)
    _topic_arn, queue_url = ensure(MOTO)
    client("sqs", MOTO).purge_queue(QueueUrl=queue_url)
    wanted = expected_alerts(expected)
    assert len(wanted) > CRASH_AFTER, f"only {len(wanted)} alerts expected; the crash needs more"

    crashed = subprocess.run(
        [sys.executable, "-m", "weir.cli", "bridge", "--endpoint", MOTO, "--bootstrap", BOOTSTRAP],
        env={
            **os.environ,
            "WEIR_BRIDGE_CRASH_AFTER": str(CRASH_AFTER),
            "PYTHONPATH": str(REPO_ROOT / "src"),
        },
        capture_output=True,
        text=True,
        timeout=300,
        check=False,
    )
    assert crashed.returncode == CRASH_EXIT_CODE, crashed.stderr

    published_after_restart = run_bridge(BOOTSTRAP, MOTO, idle_exit_s=5, crash_after=None)
    db_path = tmp_path / "alerts.db"
    received, stored = drain(MOTO, db_path, idle_exit_s=5)
    print(
        f"alerts expected={len(wanted)} published_before_crash={CRASH_AFTER} "
        f"published_after_restart={published_after_restart} received={received} stored={stored}"
    )

    assert stored_ids(db_path) == wanted
    assert stored == len(wanted)
    assert received > stored, "duplicates never happened, so the crash proved nothing"
