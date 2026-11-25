import argparse
import os
import sys

from weir.harness import job_control
from weir.harness.flink_rest import FlinkRest
from weir.harness.topics import TOPICS, reset_topics

DEFAULT_BOOTSTRAP = "localhost:19092"
DEFAULT_FLINK_REST = "http://localhost:8081"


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
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    return int(args.handler(args))


if __name__ == "__main__":
    sys.exit(main())
