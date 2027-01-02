# Shared by run-local.sh and soak.sh - TODO 1062. Source it; it defines
# functions and runs nothing.
#
# The containers and network match docker-compose.yaml. They use plain
# `docker build` and `docker run`, so neither compose nor buildx is needed.
#
# Reads COMPILER, MARCH, SDK, INSTRUMENT, MEMBERSHIP, KEEP and STAGE from the
# environment. See run-local.sh.

HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(dirname "$HERE")
P=barch-at
NET=$P-net
NODES="n1 n2 n3 n4"
SDK=${SDK:-0}
INSTRUMENT=${INSTRUMENT:-0}
[ "$INSTRUMENT" = 1 ] && SDK=1
STAGE=${STAGE:-$(mktemp -d "${TMPDIR:-/tmp}/barch-at-ctx.XXXXXX")}
mkdir -p "$STAGE"

# The barchd build gets a staged copy of only the sources it reads. The legacy
# builder ignores Dockerfile.barchd.dockerignore, and the repository root holds
# tens of GB of build trees.
build_images() {
    ( cd "$ROOT" && tar cf - \
        --exclude=test/build --exclude=test/Debug --exclude=test/Release \
        --exclude=test/RelWithDebInfo --exclude=test/MinSizeRel --exclude=__pycache__ \
        CMakeLists.txt cmake src external ci test generate_badge.sh coverage.svg \
        soak_testing/Dockerfile.barchd soak_testing/node-entrypoint.sh \
        $( [ -f soak_testing/libvoidstar.so ] && echo soak_testing/libvoidstar.so ) \
      ) | ( cd "$STAGE" && tar xf - )
    # git rev-parse HEAD feeds the version string; the staged copy has no .git
    docker build --force-rm --build-arg COMPILER="${COMPILER:-gcc}" --build-arg MARCH="${MARCH:-x86-64-v2}" \
        --build-arg SDK="$SDK" --build-arg INSTRUMENT="$INSTRUMENT" \
        -f "$STAGE/soak_testing/Dockerfile.barchd" -t barch-antithesis-node:latest "$STAGE"
    docker build --force-rm -f "$HERE/Dockerfile.workload" -t barch-antithesis-workload:latest "$HERE"
}

# Removes only the containers, volumes and network this harness made.
# KEEP=1 leaves them up at the end, but `cluster_down start` always clears
# what an earlier run left.
cluster_down() {
    [ "${KEEP:-0}" = 1 ] && [ "${1:-}" != start ] && return
    docker rm -f $NODES workload >/dev/null 2>&1 || true
    for n in $NODES; do docker volume rm "$P-$n" >/dev/null 2>&1 || true; done
    docker network rm "$NET" >/dev/null 2>&1 || true
}

# Starts the four nodes and the workload, and returns once the workload has
# formed the cluster.
cluster_up() {
    docker network create "$NET" >/dev/null
    SDK_ENV=""
    [ "$SDK" = 1 ] && SDK_ENV="-e ANTITHESIS_SDK_LOCAL_OUTPUT=/data/sdk.jsonl"
    for n in $NODES; do
        docker run -d --name "$n" --hostname "$n" --network "$NET" $SDK_ENV \
            -e NODE_HOST="$n" -v "$P-$n:/data" barch-antithesis-node:latest >/dev/null
    done
    docker run -d --name workload --hostname workload --network "$NET" \
        -e VOTERS=n1,n2,n3 -e SPARE=n4 -e MEMBERSHIP="${MEMBERSHIP:-1}" \
        -e SOAK_SEED="${SEED:-0}" \
        barch-antithesis-workload:latest >/dev/null
    # the workload prints "setup complete" once the cluster has formed
    i=0
    until docker logs workload 2>&1 | grep -q "setup complete"; do
        if [ "$(docker inspect -f '{{.State.Running}}' workload)" != true ]; then
            docker logs workload; echo "the workload exited before setup completed"; return 1
        fi
        i=$((i + 1)); [ "$i" -lt 600 ] || { docker logs workload; echo "setup didn't complete"; return 1; }
        sleep 1
    done
}

# The SDK appends to its file, so it holds every run of a restarted node.
# Copies go in $STAGE/sdk. sdk-report.py fails on a failed always or a
# reached unreachable.
sdk_check() {
    [ "$SDK" = 1 ] || return 0
    mkdir -p "$STAGE/sdk"
    for n in $NODES; do
        docker cp "$n:/data/sdk.jsonl" "$STAGE/sdk/$n.jsonl" >/dev/null 2>&1 || true
    done
    python3 "$HERE/sdk-report.py" "$STAGE"/sdk/*.jsonl
}
