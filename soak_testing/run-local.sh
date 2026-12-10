#!/bin/sh
# Builds the images, starts the cluster, runs the template once without
# faults, restarts one node, runs the convergence check again, and removes it
# all - TODO 1057. Run from anywhere:
#
#   soak_testing/run-local.sh
#
# harness.sh holds the build and the cluster setup, shared with soak.sh.
#
# COMPILER=clang builds barchd with clang-20 (default gcc). MARCH sets the
# target CPU (default x86-64-v2). SDK=1 builds in the Antithesis assertions,
# and INSTRUMENT=1 the coverage as well; both build with clang. With either,
# each node writes its assertions to /data/sdk.jsonl, and sdk-report.py fails
# the run if one of them failed.
#
# MEMBERSHIP=0 turns the membership driver off, as launch.sh does for every
# Antithesis run but the weekly one.
#
# KEEP=1 leaves the containers up afterwards. STAGE=<dir> sets where the build
# context is staged (default: a new directory under ${TMPDIR:-/tmp}).
set -eu
. "$(cd "$(dirname "$0")" && pwd)/harness.sh"

build_images
cluster_down start
trap cluster_down EXIT
cluster_up
docker exec workload /opt/barch/run-template.sh
echo "restarting n2"
docker restart n2 >/dev/null
docker exec workload /opt/antithesis/test/v1/barch/eventually_converge
sdk_check
echo "local run passed"
