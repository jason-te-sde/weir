#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
if ! docker version --format '{{.Server.Version}}' >/dev/null 2>&1; then
    echo "Docker is not answering. Try: docker desktop stop --force && docker desktop start" >&2
    exit 1
fi
docker compose config -q
uv run python scripts/check_versions.py
uv run ruff check .
uv run ruff format --check .
uv run mypy
uv run pytest tests/unit -q
