import argparse
import json
import os
import sys
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING

from weir.harness import job_control
from weir.harness.flink_rest import FlinkRest
from weir.harness.scenario_run import REPLAY_RATE
from weir.harness.topics import TOPICS, reset_topics

if TYPE_CHECKING:
    from weir.harness.scenario_run import RunResult

DEFAULT_BOOTSTRAP = "127.0.0.1:19092"
DEFAULT_FLINK_REST = "http://127.0.0.1:8081"
DEFAULT_MOTO_ENDPOINT = "http://127.0.0.1:5050"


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


def _print_failure(result: "RunResult") -> None:
    """Why a run differs from the reference: the stall, the diff and the late-event count."""
    if result.stalled:
        print(f"stalled: {result.stalled}", file=sys.stderr)
    for topic, records in result.report.missing.items():
        for record in records:
            print(f"missing from {topic}: {record!r}", file=sys.stderr)
    for topic, records in result.report.unexpected.items():
        for record in records:
            print(f"unexpected in {topic}: {record!r}", file=sys.stderr)
    if result.behind_watermark:
        print(
            f"{result.behind_watermark} on-time events fell behind the watermark", file=sys.stderr
        )


def _run(args: argparse.Namespace) -> int:
    from weir.harness.scenario_run import run_scenario

    timeout_s = args.timeout if args.timeout is not None else 1200 + 120 * args.kills
    result = run_scenario(
        args.seed,
        env=dict(item.split("=", 1) for item in args.env),
        kills=args.kills,
        timeout_s=timeout_s,
        produce_rate=args.rate,
    )
    for topic, (want, got) in result.report.per_topic.items():
        print(f"{topic}: expected {want}, committed {got}")
    print(
        f"equal={result.report.equal} behind_watermark={result.behind_watermark} "
        f"restored_checkpoints={result.restored_checkpoints} "
        f"uncommitted_duplicates={result.uncommitted_duplicates} seconds={result.seconds:.0f}"
    )
    _print_failure(result)
    short_of_restores = result.restored_checkpoints < args.kills
    if short_of_restores:
        print(
            f"{args.kills} kills but only {result.restored_checkpoints} restores from a checkpoint",
            file=sys.stderr,
        )
    ok = result.report.equal and not result.behind_watermark and not short_of_restores
    return 0 if ok else 1


def _demo(_args: argparse.Namespace) -> int:
    from weir.demo import (
        DEMO_PRODUCE_RATE,
        DEMO_SPEC,
        SAMPLE_COUNT,
        describe_decision,
        format_counts,
        sample_decisions,
    )
    from weir.harness.scenario_run import run_scenario

    print("replaying a 100-account, 30-minute scenario through the running Flink job ...")
    result = run_scenario(DEMO_SPEC.seed, spec=DEMO_SPEC, produce_rate=DEMO_PRODUCE_RATE)
    print("committed records per output topic:")
    for line in format_counts(result.report):
        print(f"  {line}")
    print(f"{SAMPLE_COUNT} sample decisions:")
    for raw in sample_decisions(result.actual.decisions):
        print(f"  {describe_decision(raw)}")
    if not result.report.equal or result.behind_watermark:
        print(
            f"the stream's output differs from the reference (equal={result.report.equal}, "
            f"behind_watermark={result.behind_watermark})",
            file=sys.stderr,
        )
        _print_failure(result)
        return 1
    print(
        f"the stream's output matches the reference byte for byte; "
        f"{result.behind_watermark} on-time events fell behind the watermark "
        f"({result.seconds:.0f} s)"
    )
    return 0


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


def _bench_common(args: argparse.Namespace) -> tuple[str, FlinkRest, str, Path]:
    started = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    return args.bootstrap, FlinkRest(args.flink_rest), started, Path(args.out)


def _bench_rate(args: argparse.Namespace) -> float:
    from weir.bench.throughput import rate_from_throughput

    if args.rate is not None:
        return float(args.rate)
    if args.from_throughput is None:
        raise SystemExit("give --rate or --from-throughput")
    return rate_from_throughput(Path(args.from_throughput), 2, args.fraction)


def _bench_done(path: Path) -> int:
    print(f"wrote {path}")
    return 0


def _bench_throughput(args: argparse.Namespace) -> int:
    from weir.bench.stats import write_result
    from weir.bench.throughput import run_throughput

    bootstrap, rest, started, out = _bench_common(args)
    config, results = run_throughput(
        bootstrap,
        rest,
        args.events,
        args.parallelism,
        args.runs,
        seed=args.seed,
        accounts=args.accounts,
        progress=print,
    )
    return _bench_done(write_result(out, "throughput", args.machine, config, results, started))


def _bench_latency(args: argparse.Namespace) -> int:
    from weir.bench.latency import run_latency
    from weir.bench.stats import write_result

    bootstrap, rest, started, out = _bench_common(args)
    config, results = run_latency(
        bootstrap,
        rest,
        _bench_rate(args),
        args.checkpoint_ms,
        accounts=args.accounts,
        warmup_s=args.warmup,
        measure_s=args.seconds,
        seed=args.seed,
        progress=print,
    )
    return _bench_done(write_result(out, "latency", args.machine, config, results, started))


def _bench_checkpoints(args: argparse.Namespace) -> int:
    from weir.bench.checkpoints import run_checkpoints
    from weir.bench.stats import write_result

    bootstrap, rest, started, out = _bench_common(args)
    config, results = run_checkpoints(
        bootstrap,
        rest,
        _bench_rate(args),
        args.accounts,
        steady_s=args.seconds,
        seed=args.seed,
        progress=print,
    )
    return _bench_done(write_result(out, "checkpoints", args.machine, config, results, started))


def _bench_recovery(args: argparse.Namespace) -> int:
    from weir.bench.recovery import run_recovery
    from weir.bench.stats import write_result

    bootstrap, rest, started, out = _bench_common(args)
    config, results = run_recovery(
        bootstrap,
        rest,
        _bench_rate(args),
        args.kills,
        accounts=args.accounts,
        warmup_s=args.warmup,
        settle_s=args.settle,
        seed=args.seed,
        progress=print,
    )
    return _bench_done(write_result(out, "recovery", args.machine, config, results, started))


def _add_bench_parser(commands: "argparse._SubParsersAction[argparse.ArgumentParser]") -> None:
    bench = commands.add_parser("bench", help="measure throughput, latency, checkpoints, recovery")
    kinds = bench.add_subparsers(dest="bench_command", required=True)

    def kind(
        name: str, help_text: str, handler: Callable[[argparse.Namespace], int], *, rate: bool
    ) -> argparse.ArgumentParser:
        command = kinds.add_parser(name, help=help_text)
        command.add_argument(
            "--bootstrap", default=os.environ.get("WEIR_BOOTSTRAP", DEFAULT_BOOTSTRAP)
        )
        command.add_argument(
            "--flink-rest", default=os.environ.get("WEIR_FLINK_REST", DEFAULT_FLINK_REST)
        )
        command.add_argument("--machine", default=os.environ.get("WEIR_MACHINE", "local"))
        command.add_argument("--out", default="bench/results", metavar="DIR")
        command.add_argument("--seed", type=int, default=1)
        if rate:
            command.add_argument("--rate", type=float, help="events per second")
            command.add_argument(
                "--from-throughput", metavar="FILE", help="take --fraction of its p2 median"
            )
            command.add_argument("--fraction", type=float, default=0.5)
        command.set_defaults(handler=handler)
        return command

    throughput = kind("throughput", "B1: drain a preloaded topic", _bench_throughput, rate=False)
    throughput.add_argument("--events", type=int, default=1_000_000)
    throughput.add_argument("--parallelism", type=int, nargs="+", default=[1, 2, 4])
    throughput.add_argument("--runs", type=int, default=3)
    throughput.add_argument("--accounts", type=int, default=20_000)

    latency = kind("latency", "B2: end-to-end latency", _bench_latency, rate=True)
    latency.add_argument("--checkpoint-ms", type=int, nargs="+", default=[1000, 5000])
    latency.add_argument("--seconds", type=float, default=300)
    latency.add_argument("--warmup", type=float, default=60)
    latency.add_argument("--accounts", type=int, default=20_000)

    checkpoints = kind("checkpoints", "B3: checkpoint cost", _bench_checkpoints, rate=True)
    checkpoints.add_argument("--accounts", type=int, nargs="+", default=[10_000, 100_000])
    checkpoints.add_argument("--seconds", type=float, default=180)

    recovery = kind("recovery", "B4: time to recover from a kill", _bench_recovery, rate=True)
    recovery.add_argument("--kills", type=int, default=10)
    recovery.add_argument("--warmup", type=float, default=60)
    recovery.add_argument("--settle", type=float, default=30)
    recovery.add_argument("--accounts", type=int, default=20_000)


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
    run.add_argument(
        "--kills", type=int, default=0, help="kill the TaskManager this many times during the run"
    )
    run.add_argument(
        "--timeout",
        type=int,
        default=None,
        metavar="SECONDS",
        help="budget for each wait of the run (default: 1200 plus 120 per kill)",
    )
    run.add_argument(
        "--rate",
        type=float,
        default=REPLAY_RATE,
        metavar="RECORDS_PER_SECOND",
        help=(
            "replay the scenario at this rate (default: the live-like "
            f"{REPLAY_RATE:g} records per second); the results do not depend on it"
        ),
    )
    run.set_defaults(handler=_run)

    demo = commands.add_parser("demo", help="run a small scenario through the stack and summarise")
    demo.set_defaults(handler=_demo)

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
    _add_bench_parser(commands)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    return int(args.handler(args))


if __name__ == "__main__":
    sys.exit(main())
