#!/bin/sh
# Soak the local cluster under faults - TODO 1062.
#
# Each round runs the drivers while nemesis.py kills, pauses, isolates, delays
# and drops packets on the nodes. The round lasts until the nemesis has done
# FAULTS_PER_ROUND faults and healed every node; then the list drivers stop
# (TODO 1071). So a fast machine gets as many faults per round as a slow one.
# Then the checks run on the healed cluster: every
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
#   FAULTS_PER_ROUND=4
#                  faults the nemesis does each round. The list drivers run
#                  until it is done, so the list histories see them all.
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
FAULTS=${FAULTS:-kill,kill-leader,pause,isolate,delay,loss,reorder,split,asymmetric,overlap}
OUT=${OUT:-$STAGE/soak}
mkdir -p "$OUT"
echo "soak: seed $SEED, $ROUNDS rounds, faults $FAULTS, logs in $OUT"
# the checker must catch planted anomalies before its pass means anything
python3 "$HERE/lib/listcheck_selftest.py"
python3 "$HERE/lib/nemesis_selftest.py"

[ "${BUILD:-0}" = 1 ] && build_images
docker build -q -f "$HERE/Dockerfile.nemesis" -t barch-at-nemesis:latest "$HERE" >/dev/null

NEM=""
DRV=""
# the list drivers run until this file exists in the workload - TODO 1071
STOPFILE=/tmp/lists.stop
stop_drivers() {
    if [ -n "$DRV" ]; then
        docker exec workload touch "$STOPFILE" 2>/dev/null || true
        wait "$DRV" 2>/dev/null || true
        DRV=""
    fi
}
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
    stop_drivers
    if [ "$rc" != 0 ]; then
        save_logs
        echo "soak FAILED: seed $SEED, logs in $OUT"
    fi
    cluster_down
}

reset_removed_spare() {
    # Once n4 has been removed from the cluster, its /data still holds its old
    # group 0 file, so later CLUSTER JOINs fail with "already in a cluster".
    # Reset n4's data (keeping sdk.jsonl) between rounds when it is not a member
    # so membership churn exercises fresh joins and snapshot catchup each round.
    if docker exec workload python3 -c 'import barch_at as at, sys; sys.exit(0 if not at.is_member(at.SPARE) else 1)' 2>/dev/null; then
        if docker exec n4 sh -c 'ls /data/group_0* /data/raft* >/dev/null 2>&1'; then
            echo "soak: resetting removed spare n4 for next round's join"
            docker exec n4 sh -c 'find /data -maxdepth 1 ! -name . ! -name sdk.jsonl -exec rm -rf {} +' || true
            docker restart n4 >/dev/null
            docker exec workload python3 -c 'import barch_at as at, sys; sys.exit(0 if at.wait_until(lambda: at.client(at.SPARE).ping()) else 1)' || true
        fi
    fi
}

cluster_down start
trap finish EXIT
cluster_up

r=1
while [ "$r" -le "$ROUNDS" ]; do
    echo "soak: round $r of $ROUNDS, nemesis seed $((SEED + r))"
    docker exec workload rm -f "$STOPFILE"
    docker exec -e DRIVER_STOP="$STOPFILE" -e LIST_STOP="$STOPFILE" workload /opt/barch/run-template.sh drivers &
    DRV=$!
    # the nemesis heals every node before it exits
    python3 "$HERE/nemesis.py" --seed $((SEED + r)) --faults "$FAULTS" \
        --count "${FAULTS_PER_ROUND:-4}" \
        --nodes "$(echo $NODES | tr ' ' ,)" --net "$NET" --log "$OUT/nemesis.log" &
    NEM=$!
    wait "$NEM"; NEM=""
    docker exec workload touch "$STOPFILE"
    drv=0; wait "$DRV" || drv=$?; DRV=""
    if [ "$drv" != 0 ]; then
        echo "soak: the drivers failed in round $r"
        exit 1
    fi
    docker exec workload /opt/barch/run-template.sh checks
    if [ "$r" -lt "$ROUNDS" ] && [ "${MEMBERSHIP:-1}" != 0 ]; then
        reset_removed_spare
    fi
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
