#!/usr/bin/env bash
# The kill-and-compare soak with the broker, the Flink cluster and this driver on three machines
# (docs/multihost-soak.md). Run it on the driver, from a checkout of the commit under test. The
# same commit must be checked out at WEIR_REMOTE_DIR (default /root/weir) on the other two
# machines, the Flink image built on the Flink machine, and root on both reachable over SSH
# without a prompt:
#
#   WEIR_KAFKA_IP=10.0.0.3 WEIR_FLINK_IP=10.0.0.4 scripts/multihost_soak.sh OUT SEED...
#
# Each seed gets a fresh stack and the weekly soak's command. Every seed runs even if one fails;
# the exit status is 1 if any run failed, 2 on a usage error, 3 if a stack did not start.
set -uo pipefail
cd "$(dirname "$0")/.." || exit 2

: "${WEIR_KAFKA_IP:?set WEIR_KAFKA_IP to the private address of the broker machine}"
: "${WEIR_FLINK_IP:?set WEIR_FLINK_IP to the private address of the Flink machine}"
remote_dir="${WEIR_REMOTE_DIR:-/root/weir}"
if [ "$#" -lt 2 ]; then
    echo "usage: $0 OUT SEED..." >&2
    exit 2
fi
out="$1"
shift

export WEIR_BOOTSTRAP="${WEIR_KAFKA_IP}:19092"
export WEIR_FLINK_REST="http://${WEIR_FLINK_IP}:8081"
compose="docker compose -f compose.yaml -f docker/multihost.yaml"

# on HOST COMMAND...: run COMMAND in the checkout on HOST, with the override's addresses set.
on() {
    local host="$1"
    shift
    ssh -o BatchMode=yes "root@${host}" \
        "cd '${remote_dir}' && export WEIR_KAFKA_IP='${WEIR_KAFKA_IP}' WEIR_FLINK_IP='${WEIR_FLINK_IP}' && $*"
}

# Three checkouts of one commit with no local changes, or the run tests something else.
head="$(git rev-parse HEAD)"
if [ -n "$(git status --porcelain --untracked-files=no)" ]; then
    echo "this checkout has local changes" >&2
    exit 2
fi
for host in "$WEIR_KAFKA_IP" "$WEIR_FLINK_IP"; do
    there="$(on "$host" 'git rev-parse HEAD; git status --porcelain --untracked-files=no')"
    if [ "$there" != "$head" ]; then
        echo "$host is not a clean checkout of $head: $there" >&2
        exit 2
    fi
done

mkdir -p "$out"
facts='hostname; nproc; free -m | sed -n 2p; uname -r; grep -m1 "model name" /proc/cpuinfo;
    docker version --format "docker {{.Server.Version}}"; docker compose version'
{
    echo "commit $head"
    echo "== driver"
    bash -c "$facts"
    for host in "$WEIR_KAFKA_IP" "$WEIR_FLINK_IP"; do
        echo "== $host"
        on "$host" "$facts"
    done
    echo "== round trips: driver to broker, driver to Flink, Flink to broker"
    ping -c 20 -q "$WEIR_KAFKA_IP" | tail -1
    ping -c 20 -q "$WEIR_FLINK_IP" | tail -1
    on "$WEIR_FLINK_IP" "ping -c 20 -q $WEIR_KAFKA_IP | tail -1"
} > "$out/machines.txt" 2>&1

# job_json PATH: one GET from the JobManager's REST API, of the only job on a fresh stack.
job_json() {
    uv run python - "$WEIR_FLINK_REST" "$1" <<'EOF'
import json, sys, urllib.request

rest, path = sys.argv[1], sys.argv[2]
jobs = json.load(urllib.request.urlopen(f"{rest}/jobs/overview"))["jobs"]
if len(jobs) != 1:
    raise SystemExit(f"expected one job on a fresh stack, found {len(jobs)}")
body = json.load(urllib.request.urlopen(f"{rest}/jobs/{jobs[0]['jid']}{path}"))
json.dump(body, sys.stdout, indent=1, sort_keys=True)
EOF
}

failed=0
for seed in "$@"; do
    dir="$out/seed-$seed"
    mkdir -p "$dir"
    on "$WEIR_KAFKA_IP" "$compose down -v" >/dev/null 2>&1
    on "$WEIR_FLINK_IP" "$compose down -v" >/dev/null 2>&1
    if ! on "$WEIR_KAFKA_IP" "$compose up -d --wait kafka" >"$dir/stack.txt" 2>&1 ||
        ! on "$WEIR_FLINK_IP" "$compose up -d --wait --no-deps jobmanager taskmanager" \
            >>"$dir/stack.txt" 2>&1 ||
        ! uv run weir topics reset >>"$dir/stack.txt" 2>&1; then
        echo "seed $seed: the stack did not start; see $dir/stack.txt" >&2
        exit 3
    fi
    echo "soak seed: ${seed} (rerun with: weir run --seed ${seed} --kills 10 --timeout 3000)" \
        >"$dir/run.txt"
    date -u +"started %Y-%m-%dT%H:%M:%SZ" >>"$dir/run.txt"
    # The harness kills, starts and submits through the Flink machine's Docker daemon.
    DOCKER_HOST="ssh://root@${WEIR_FLINK_IP}" \
        uv run weir run --seed "$seed" --kills 10 --timeout 3000 >>"$dir/run.txt" 2>&1
    status=$?
    date -u +"ended %Y-%m-%dT%H:%M:%SZ" >>"$dir/run.txt"
    echo "exit $status" >>"$dir/run.txt"
    job_json /checkpoints >"$dir/checkpoints.json" 2>&1
    job_json "/exceptions?maxExceptions=100" >"$dir/exceptions.json" 2>&1
    on "$WEIR_KAFKA_IP" "$compose logs --no-color kafka" 2>&1 | gzip >"$dir/kafka.log.gz"
    on "$WEIR_FLINK_IP" "$compose logs --no-color jobmanager taskmanager" 2>&1 |
        gzip >"$dir/flink.log.gz"
    [ "$status" -eq 0 ] || failed=1
done

on "$WEIR_KAFKA_IP" "$compose down -v" >/dev/null 2>&1
on "$WEIR_FLINK_IP" "$compose down -v" >/dev/null 2>&1
exit "$failed"
