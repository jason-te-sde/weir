import argparse
import json
import os
import sys
from pathlib import Path

from weir.harness import job_control
from weir.harness.flink_rest import FlinkRest
from weir.harness.topics import TOPICS, reset_topics

DEFAULT_BOOTSTRAP = "localhost:19092"
DEFAULT_FLINK_REST = "http://localhost:8081"
DEFAULT_MOTO_ENDPOINT = "http://localhost:5050"


def _topics_reset(args: argparse.Namespace) -> int:
    reset_topics(args.bootstrap, partitions=args.partitions)
    print(f"reset {len(TOPICS)} topics with {args.partitions} partitions each: {', '.join(TOPICS)}")
    return 0


def _status(args: argparse.Namespace) -> int:
    rest = FlinkRest(args.flink_rest)
    try:
        overview = rest.overview()
        jobs = rest.jobs()
    except OSError as error:
        print(f"cannot reach Flink REST at {args.flink_rest}: {error}", file=sys.stderr)
        return 1
    print(
        f"taskmanagers={overview['taskmanagers']} "
        f"slots_total={overview['slots-total']} slots_available={overview['slots-available']}"
    )
    for job in jobs:
        print(f"job {job['jid']} {job['name']} {job['state']}")
    if not jobs:
        print("no jobs")
    return 0


def _job_submit(args: argparse.Namespace) -> int:
    env = dict(item.split("=", 1) for item in args.env)
    try:
        job_id = job_control.submit(env, parallelism=args.parallelism)
    except job_control.JobRefused as error:
        print(f"job refused: {error}", file=sys.stderr)
        return 1
    print(job_id)
    return 0


def _job_cancel(args: argparse.Namespace) -> int:
    job_control.cancel_all(FlinkRest(args.flink_rest))
    print("no active jobs")
    return 0


def _run(args: argparse.Namespace) -> int:
    from weir.harness.scenario_run import run_scenario

    result = run_scenario(args.seed, env=dict(item.split("=", 1) for item in args.env))
    for topic, (want, got) in result.report.per_topic.items():
        print(f"{topic}: expected {want}, committed {got}")
    print(
        f"equal={result.report.equal} behind_watermark={result.behind_watermark} "
        f"restored_checkpoints={result.restored_checkpoints} "
        f"uncommitted_duplicates={result.uncommitted_duplicates} seconds={result.seconds:.0f}"
    )
    if result.stalled:
        print(f"stalled: {result.stalled}", file=sys.stderr)
    for topic, records in result.report.missing.items():
        for record in records:
            print(f"missing from {topic}: {record!r}", file=sys.stderr)
    for topic, records in result.report.unexpected.items():
        for record in records:
            print(f"unexpected in {topic}: {record!r}", file=sys.stderr)
    return 0 if result.report.equal else 1


def _archive(args: argparse.Namespace) -> int:
    from weir.batch.archive import archive

    counts = archive(args.bootstrap, TOPICS, Path(args.out))
    for topic, count in counts.items():
        print(f"{topic}: {count} records")
    print(f"archived to {args.out}")
    return 0


def _backfill(args: argparse.Namespace) -> int:
    from weir.batch.archive import read_values
    from weir.batch.backfill import run_backfill
    from weir.batch.reconcile import mismatches, report
    from weir.core.config import Config
    from weir.reference.runtime import Outputs

    archive_dir = Path(args.archive)
    cfg = Config.from_env(os.environ)

    def values(name: str) -> tuple[bytes, ...]:
        return tuple(sorted(read_values(archive_dir, f"weir.{name}")))

    stream = Outputs(
        decisions=values("decisions"), recon=values("recon"), late=values("late"), dlq=values("dlq")
    )
    batch_excl = run_backfill(archive_dir, cfg, exclude_late=True)
    batch_all = run_backfill(archive_dir, cfg, exclude_late=False)
    result = report(stream, batch_excl, batch_all, stream.late, cfg)
    # Both sides format late records with weir.core.records, so they must be byte-equal.
    result["late_mismatches"] = mismatches(stream.late, batch_all.late)
    text = json.dumps(result, indent=2, sort_keys=True)
    Path(args.out).write_text(text + "\n", encoding="utf-8")
    print(text)
    return 0


def _alerts_setup(args: argparse.Namespace) -> int:
    from weir.alerts.setup import ensure

    topic_arn, queue_url = ensure(args.endpoint)
    print(f"topic {topic_arn}")
    print(f"queue {queue_url}")
    return 0


def _bridge(args: argparse.Namespace) -> int:
    from weir.alerts.bridge import run_bridge

    raw = os.environ.get("WEIR_BRIDGE_CRASH_AFTER")
    crash_after = int(raw) if raw else None
    published = run_bridge(args.bootstrap, args.endpoint, args.idle_exit, crash_after)
    print(f"published {published} alerts")
    return 0


def _alerts_drain(args: argparse.Namespace) -> int:
    from weir.alerts.consumer import drain

    received, stored = drain(args.endpoint, Path(args.db), args.idle_exit)
    print(f"received {received} messages, stored {stored} new alerts in {args.db}")
    return 0


def _alerts_list(args: argparse.Namespace) -> int:
    import sqlite3

    db_path = Path(args.db)
    if not db_path.exists():
        print(f"no alert database at {db_path}", file=sys.stderr)
        return 1
    db = sqlite3.connect(db_path)
    try:
        rows = db.execute("SELECT alert_id, body FROM alerts ORDER BY alert_id").fetchall()
    except sqlite3.OperationalError as error:
        print(f"cannot read alerts from {db_path}: {error}", file=sys.stderr)
        return 1
    finally:
        db.close()
    for alert_id, body in rows:
        print(f"{alert_id} {body}")
    print(f"{len(rows)} alerts")
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="weir")
    commands = parser.add_subparsers(dest="command", required=True)

    topics = commands.add_parser("topics", help="manage the weir Kafka topics")
    topics_commands = topics.add_subparsers(dest="topics_command", required=True)
    reset = topics_commands.add_parser("reset", help="recreate every weir topic empty")
    reset.add_argument("--bootstrap", default=os.environ.get("WEIR_BOOTSTRAP", DEFAULT_BOOTSTRAP))
    reset.add_argument("--partitions", type=int, default=4)
    reset.set_defaults(handler=_topics_reset)

    status = commands.add_parser("status", help="show the Flink cluster and its jobs")
    status.add_argument(
        "--flink-rest", default=os.environ.get("WEIR_FLINK_REST", DEFAULT_FLINK_REST)
    )
    status.set_defaults(handler=_status)

    job = commands.add_parser("job", help="submit or cancel the Flink job")
    job_commands = job.add_subparsers(dest="job_command", required=True)
    submit = job_commands.add_parser("submit", help="submit the job and print its id")
    submit.add_argument("--parallelism", type=int, default=2)
    submit.add_argument("--env", action="append", default=[], metavar="NAME=VALUE")
    submit.set_defaults(handler=_job_submit)
    cancel = job_commands.add_parser("cancel", help="cancel every active job")
    cancel.add_argument(
        "--flink-rest", default=os.environ.get("WEIR_FLINK_REST", DEFAULT_FLINK_REST)
    )
    cancel.set_defaults(handler=_job_cancel)

    run = commands.add_parser("run", help="replay a seeded scenario and compare with the reference")
    run.add_argument("--seed", type=int, required=True)
    run.add_argument("--env", action="append", default=[], metavar="NAME=VALUE")
    run.set_defaults(handler=_run)

    archive = commands.add_parser("archive", help="archive every weir topic to Parquet")
    archive.add_argument("--bootstrap", default=os.environ.get("WEIR_BOOTSTRAP", DEFAULT_BOOTSTRAP))
    archive.add_argument("--out", required=True, metavar="DIR")
    archive.set_defaults(handler=_archive)

    backfill = commands.add_parser(
        "backfill", help="recompute the outputs in PySpark and compare them with the stream"
    )
    backfill.add_argument("--archive", required=True, metavar="DIR")
    backfill.add_argument("--out", required=True, metavar="FILE")
    backfill.set_defaults(handler=_backfill)

    def add_endpoint(command: argparse.ArgumentParser) -> None:
        command.add_argument(
            "--endpoint", default=os.environ.get("WEIR_MOTO_ENDPOINT", DEFAULT_MOTO_ENDPOINT)
        )

    bridge = commands.add_parser("bridge", help="publish alerts from the output topics to SNS")
    bridge.add_argument("--bootstrap", default=os.environ.get("WEIR_BOOTSTRAP", DEFAULT_BOOTSTRAP))
    bridge.add_argument("--idle-exit", type=float, default=10.0, metavar="SECONDS")
    add_endpoint(bridge)
    bridge.set_defaults(handler=_bridge)

    alerts = commands.add_parser("alerts", help="set up, drain and list the alert path")
    alerts_commands = alerts.add_subparsers(dest="alerts_command", required=True)
    alerts_setup = alerts_commands.add_parser("setup", help="create the SNS topic and SQS queue")
    add_endpoint(alerts_setup)
    alerts_setup.set_defaults(handler=_alerts_setup)
    drain = alerts_commands.add_parser("drain", help="store queued alerts in SQLite")
    drain.add_argument("--db", required=True, metavar="FILE")
    drain.add_argument("--idle-exit", type=float, default=10.0, metavar="SECONDS")
    add_endpoint(drain)
    drain.set_defaults(handler=_alerts_drain)
    listing = alerts_commands.add_parser("list", help="print the stored alerts")
    listing.add_argument("--db", required=True, metavar="FILE")
    listing.set_defaults(handler=_alerts_list)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    return int(args.handler(args))


if __name__ == "__main__":
    sys.exit(main())
