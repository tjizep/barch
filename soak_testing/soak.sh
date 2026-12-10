#!/bin/sh
# Soak the local cluster under faults - TODO 1062.
#
# Each round runs the drivers while nemesis.py kills, pauses, isolates, delays
# and drops packets on the nodes. When the drivers finish, the nemesis stops
# and heals every node. Then the checks run on the healed cluster: every
# acknowledged write must be there and the digests must agree, and the list
# histories must be linearizable (lib/listcheck.py, TODO 1065). Pass or fail
# comes from the checks and the SDK assertions, never from timing.
#
#   ROUNDS=3       rounds of drivers, faults and checks
#   SEED=<n>       nemesis seed; round r uses SEED+r. Defaults to the time.
#   FAULTS=...     comma list from kill,pause,isolate,delay,loss
#   BUILD=0        1 rebuilds the node and workload images first
#   SDK=1          0 runs nodes built without the SDK
#   OUT=<dir>      where logs go; kept on failure
#   KEEP=1         leaves the cluster up afterwards
#   LIST_OPS=2000  operations per list driver; they run on after the other
#                  drivers stop, so the list histories see faults
#   ELLE=<jar>     elle-cli's jar. After the last round, Elle (Jepsen's
#                  checker) checks every round's list history too, and the
#                  soak fails unless it says valid (elle.sh, TODO 1070).
#                  Unset skips it.
#
# To replay a failed run's faults, run it again with the SEED it printed.
# The faults replay; the thread schedule inside barchd does not.
set -eu
SDK=${SDK:-1}
. "$(cd "$(dirname "$0")" && pwd)/harness.sh"

ROUNDS=${ROUNDS:-3}
SEED=${SEED:-$(date +%s)}
FAULTS=${FAULTS:-kill,pause,isolate,delay,loss}
OUT=${OUT:-$STAGE/soak}
mkdir -p "$OUT"
echo "soak: seed $SEED, $ROUNDS rounds, faults $FAULTS, logs in $OUT"
# the checker must catch planted anomalies before its pass means anything
python3 "$HERE/lib/listcheck_selftest.py"

[ "${BUILD:-0}" = 1 ] && build_images
docker build -q -f "$HERE/Dockerfile.nemesis" -t barch-at-nemesis:latest "$HERE" >/dev/null

NEM=""
save_logs() {
    for n in $NODES workload; do
        docker logs "$n" >"$OUT/$n.log" 2>&1 || true
    done
    rm -rf "$OUT/history"
    docker cp workload:/history "$OUT/history" >/dev/null 2>&1 || true
}
finish() {
    rc=$?
    if [ -n "$NEM" ]; then kill "$NEM" 2>/dev/null || true; wait "$NEM" 2>/dev/null || true; fi
    if [ "$rc" != 0 ]; then
        save_logs
        echo "soak FAILED: seed $SEED, logs in $OUT"
    fi
    cluster_down
}

cluster_down start
trap finish EXIT
cluster_up

r=1
while [ "$r" -le "$ROUNDS" ]; do
    echo "soak: round $r of $ROUNDS, nemesis seed $((SEED + r))"
    python3 "$HERE/nemesis.py" --seed $((SEED + r)) --faults "$FAULTS" \
        --nodes "$(echo $NODES | tr ' ' ,)" --net "$NET" --log "$OUT/nemesis.log" &
    NEM=$!
    docker exec -e LIST_OPS="${LIST_OPS:-2000}" workload /opt/barch/run-template.sh drivers
    # SIGTERM: the nemesis heals every node before it exits
    kill "$NEM"; wait "$NEM" || true; NEM=""
    docker exec workload /opt/barch/run-template.sh checks
    r=$((r + 1))
done

sdk_check
save_logs
if [ -n "${ELLE:-}" ]; then
    sh "$HERE/elle.sh" "$OUT/history" "$OUT/elle"
else
    echo "soak: ELLE is not set, so Elle does not run"
fi
echo "soak passed: seed $SEED, $ROUNDS rounds"
