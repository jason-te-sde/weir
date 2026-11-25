#!/usr/bin/env bash
# Run the injected-flaw tests against a running compose stack. Each test passes only if the
# comparison with the reference catches its flaw, so this exits 0 only if every selected flaw
# is caught. With arguments, run only the named flaws (for example: scripts/flaws.sh no_tiebreak).
set -euo pipefail
cd "$(dirname "$0")/.."

selection=()
if [ "$#" -gt 0 ]; then
    expression=""
    for name in "$@"; do
        expression="${expression:+$expression or }$name"
    done
    selection=(-k "$expression")
fi

WEIR_INTEGRATION=1 uv run pytest tests/integration/test_flaws.py -m flaw -rP -q "${selection[@]+"${selection[@]}"}"
