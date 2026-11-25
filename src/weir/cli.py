import argparse
import os
import sys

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
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    return int(args.handler(args))


if __name__ == "__main__":
    sys.exit(main())
