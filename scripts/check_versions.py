#!/usr/bin/env python3
"""Check that every version pin in the repository agrees with docker/versions.env."""

from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

ARG_LINE = re.compile(r"^\s*ARG\s+([A-Z][A-Z0-9_]*)=(\S*)\s*$")
IMAGE_LINE = re.compile(r"^\s*image:\s*(\S+)\s*$")
INTERPOLATED = re.compile(r"^\$\{([A-Z][A-Z0-9_]*):-([^}]*)\}$")


def read_env(path: Path) -> dict[str, str]:
    pins: dict[str, str] = {}
    for line in path.read_text().splitlines():
        text = line.strip()
        if not text or text.startswith("#"):
            continue
        name, sep, value = text.partition("=")
        if not sep:
            raise SystemExit(f"{path}: not a NAME=value line: {line!r}")
        pins[name.strip()] = value.strip()
    return pins


def check(root: Path) -> list[str]:
    pins = read_env(root / "docker" / "versions.env")
    problems: list[str] = []

    def compare(where: str, name: str, found: str) -> None:
        if name in pins and pins[name] != found:
            problems.append(
                f"{where}: {name} is {found!r} but docker/versions.env pins {pins[name]!r}"
            )

    for dockerfile in sorted((root / "docker").glob("**/Dockerfile")):
        rel = dockerfile.relative_to(root)
        for number, line in enumerate(dockerfile.read_text().splitlines(), start=1):
            match = ARG_LINE.match(line)
            if match:
                compare(f"{rel}:{number}", match.group(1), match.group(2))

    lock = root / "uv.lock"
    if "CONFLUENT_KAFKA_VERSION" in pins and lock.exists():
        locked = re.search(
            r'^name = "confluent-kafka"\nversion = "([^"]+)"', lock.read_text(), re.MULTILINE
        )
        if locked:
            compare("uv.lock", "CONFLUENT_KAFKA_VERSION", locked.group(1))

    compose = root / "compose.yaml"
    for number, line in enumerate(compose.read_text().splitlines(), start=1):
        match = IMAGE_LINE.match(line)
        if not match:
            continue
        where = f"compose.yaml:{number}"
        value = match.group(1)
        interpolated = INTERPOLATED.match(value)
        if interpolated:
            compare(where, interpolated.group(1), interpolated.group(2))
        elif value.startswith("weir-"):
            continue  # images built from this repository carry no external pin
        elif value not in pins.values():
            problems.append(
                f"{where}: image {value!r} is not a pin in docker/versions.env; "
                "write it as ${NAME:-default} with NAME defined there"
            )
    return problems


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[1])
    problems = check(parser.parse_args().root)
    for problem in problems:
        print(problem, file=sys.stderr)
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
