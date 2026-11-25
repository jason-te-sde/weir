#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

integration=0
flaws=0
for arg in "$@"; do
    case "$arg" in
        --integration) integration=1 ;;
        --flaws) flaws=1 ;;
        *) echo "unknown argument: $arg" >&2; exit 2 ;;
    esac
done

uv run ruff check .
uv run ruff format --check .
uv run mypy
uv run python scripts/check_versions.py
uv run pytest tests/unit -q

if [ "$integration" -eq 1 ] || [ "$flaws" -eq 1 ]; then
    if ! docker version --format '{{.Server.Version}}' >/dev/null 2>&1; then
        echo "Docker is not answering. Try: docker desktop stop --force && docker desktop start" >&2
        exit 1
    fi
    docker compose config -q
    trap 'docker compose --profile tools down -v' EXIT
    docker compose up -d --build --wait
    uv run weir topics reset
fi

if [ "$integration" -eq 1 ]; then
    docker compose --profile tools run --rm tools python -m pytest tests/spark -q
    WEIR_INTEGRATION=1 uv run pytest tests/integration -q -rP
fi

if [ "$flaws" -eq 1 ]; then
    scripts/flaws.sh
fi
