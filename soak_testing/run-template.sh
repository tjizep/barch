#!/bin/sh
# Runs the test template once, the way Antithesis's composer would but without
# faults, inside the workload container - TODO 1057. Used by run-local.sh.
#
# Drivers run concurrently: three copies of each parallel_driver_, the
# membership driver twice (n4 joins, then leaves), and anytime_ checks between.
# Then eventually_ and finally_ run on their own. Exits 1 if any script did.
#
# The argument picks a part: "drivers" runs only the drivers and the anytime_
# check, "checks" only the eventually_ and finally_ checks, and "all" (the
# default) both. soak.sh runs the drivers while it injects faults, heals the
# cluster, then runs the checks - TODO 1062.
set -u
T=/opt/antithesis/test/v1/barch
PART=${1:-all}
fail=0
if [ "$PART" != checks ]; then
    # new lists each run, so a soak's lists stay short - TODO 1065
    LIST_PREFIX=$(date +%s%N); export LIST_PREFIX
    pids=""
    for d in kv reads locks lists tx structs queue; do
        for i in 1 2 3; do
            "$T/parallel_driver_$d" > "/tmp/$d.$i.out" 2>&1 &
            pids="$pids $!"
        done
    done
    "$T/singleton_driver_split" || fail=1
    for i in 1 2; do
        "$T/singleton_driver_membership" || fail=1
        "$T/anytime_leader_check" || fail=1
    done
    for p in $pids; do
        wait "$p" || fail=1
    done
    cat /tmp/*.out
    rm -f /tmp/*.out
    "$T/anytime_leader_check" || fail=1
fi
if [ "$PART" != drivers ]; then
    "$T/eventually_converge" || fail=1
    "$T/eventually_linearizable" || fail=1
    "$T/finally_digest" || fail=1
fi
[ "$fail" = 0 ] && echo "template: all scripts passed" || echo "template: FAILED"
exit "$fail"
