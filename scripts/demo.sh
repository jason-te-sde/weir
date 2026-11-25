#!/usr/bin/env bash
# The README quickstart, verbatim: start the stack, then replay a small scenario through it.
set -euo pipefail
cd "$(dirname "$0")/.."

docker compose up -d --build --wait
docker compose run --rm tools weir demo
