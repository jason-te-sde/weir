import json
import math
import sqlite3
import time
from pathlib import Path

from weir.alerts.setup import client, ensure

_MAX_WAIT_S = 20
_BATCH = 10


def drain(endpoint: str, db_path: Path, idle_exit_s: float) -> tuple[int, int]:
    """Move alerts from the SQS queue into SQLite; return (received, newly stored).

    Each message is stored and committed before it is deleted, and the table's primary key
    ignores a repeated alert id, so a redelivered or duplicated alert is stored once.
    """
    _topic_arn, queue_url = ensure(endpoint)
    sqs = client("sqs", endpoint)
    wait = min(_MAX_WAIT_S, max(1, math.ceil(idle_exit_s)))
    received = stored = 0
    db = sqlite3.connect(db_path)
    try:
        db.execute("CREATE TABLE IF NOT EXISTS alerts (alert_id TEXT PRIMARY KEY, body TEXT)")
        last_message = time.monotonic()
        while time.monotonic() - last_message < idle_exit_s:
            response = sqs.receive_message(
                QueueUrl=queue_url, MaxNumberOfMessages=_BATCH, WaitTimeSeconds=wait
            )
            messages = response.get("Messages", [])
            if not messages:
                continue
            last_message = time.monotonic()
            received += len(messages)
            for message in messages:
                body: str = message["Body"]
                cursor = db.execute(
                    "INSERT OR IGNORE INTO alerts (alert_id, body) VALUES (?, ?)",
                    (json.loads(body)["alert_id"], body),
                )
                stored += cursor.rowcount
            db.commit()
            sqs.delete_message_batch(
                QueueUrl=queue_url,
                Entries=[
                    {"Id": str(i), "ReceiptHandle": m["ReceiptHandle"]}
                    for i, m in enumerate(messages)
                ],
            )
    finally:
        db.close()
    return received, stored
