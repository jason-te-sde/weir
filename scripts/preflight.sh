#!/usr/bin/env bash
# Run the CI jobs locally. With no argument: lint and unit. --integration, --flaws and
# --clean-clone add one stage each; --all runs all five (integration alone takes well over an
# hour: every seeded replay is paced).
set -euo pipefail
cd "$(dirname "$0")/.."

integration=0
flaws=0
clean_clone=0
for arg in "$@"; do
    case "$arg" in
        --integration) integration=1 ;;
        --flaws) flaws=1 ;;
        --clean-clone) clean_clone=1 ;;
        --all) integration=1; flaws=1; clean_clone=1 ;;
        *) echo "unknown argument: $arg" >&2; exit 2 ;;
    esac
done

uv run ruff check .
uv run ruff format --check .
uv run mypy
uv run python scripts/check_versions.py
uv run pytest tests/unit -q

if [ "$integration" -eq 1 ] || [ "$flaws" -eq 1 ] || [ "$clean_clone" -eq 1 ]; then
    if ! docker version --format '{{.Server.Version}}' >/dev/null 2>&1; then
        echo "Docker is not answering. Try: docker desktop stop --force && docker desktop start" >&2
        exit 1
    fi
    docker compose config -q
fi

clone=""
cleanup() {
    docker compose --profile tools down -v
    if [ -n "$clone" ]; then
        (cd "$clone" && docker compose --profile tools down -v) || true
        rm -rf "$clone"
    fi
}

if [ "$integration" -eq 1 ] || [ "$flaws" -eq 1 ]; then
    trap cleanup EXIT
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

if [ "$clean_clone" -eq 1 ]; then
    trap cleanup EXIT
    # The clone holds only what is committed, so a file that was never added is missing from it,
    # as it would be for a reader. The compose project name is fixed, so stop this checkout's
    # stack first.
    docker compose --profile tools down -v
    clone="$(mktemp -d)"
    git clone --quiet . "$clone"
    (cd "$clone" && scripts/demo.sh)
fi
