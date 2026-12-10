#!/bin/sh
# Builds the images, pushes them to the Antithesis registry and starts a run -
# TODO 1060. The scheduled workflow .github/workflows/antithesis.yml calls it.
# It also runs by hand:
#
#   KIND=request soak_testing/launch.sh
#
# KIND picks the run:
#
#   nightly   3h   the template without the membership driver
#   weekly    12h  the template with the membership driver
#   release   6h   the template without the membership driver
#   request   1h   the template without the membership driver
#
# Needs ANTITHESIS_TENANT and ANTITHESIS_API_KEY, docker and snouty 0.11 or
# later. Optional:
#
#   DURATION=30m      overrides the length
#   MEMBERSHIP=1      runs the membership driver whatever the kind
#   RECIPIENTS=a@b    where Antithesis mails the report
#   TAG=<tag>         the image tag (default: the short commit hash)
#   BUILD=0           pushes images already built and tagged :latest
#   DRY_RUN=1         prints the push and launch commands and runs neither
#
# ANTITHESIS_GITHUB_TOKEN, if set, lets snouty post the result as a commit
# status. snouty reads it from the environment.
set -eu
HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(dirname "$HERE")
KIND=${KIND:-request}
DRY_RUN=${DRY_RUN:-0}

case "$KIND" in
    nightly) LEN=3h;  SOURCE=main-nightly; MEMBER=0 ;;
    weekly)  LEN=12h; SOURCE=main-weekly;  MEMBER=1 ;;
    release) LEN=6h;  SOURCE=release;      MEMBER=0 ;;
    request) LEN=1h;  SOURCE=;             MEMBER=0 ;;
    *) echo "launch.sh: KIND must be nightly, weekly, release or request, not '$KIND'" >&2; exit 2 ;;
esac
LEN=${DURATION:-$LEN}
MEMBER=${MEMBERSHIP:-$MEMBER}

if [ "$DRY_RUN" = 1 ]; then
    TENANT=${ANTITHESIS_TENANT:-tenant}
else
    TENANT=${ANTITHESIS_TENANT:?ANTITHESIS_TENANT is not set}
    : "${ANTITHESIS_API_KEY:?ANTITHESIS_API_KEY is not set}"
fi
REG=registry.$TENANT.antithesis.com
SHA=$(git -C "$ROOT" rev-parse --short HEAD)
TAG=${TAG:-$SHA}
BRANCH=${GITHUB_REF_NAME:-$(git -C "$ROOT" rev-parse --abbrev-ref HEAD)}
NODE=$REG/barch-antithesis-node:$TAG
WORK=$REG/barch-antithesis-workload:$TAG

run() {
    if [ "$DRY_RUN" = 1 ]; then echo "+ $*"; else "$@"; fi
}

# The node image is the instrumented clang build. BuildKit reads
# Dockerfile.barchd.dockerignore, so the build context stays small.
if [ "${BUILD:-1}" = 1 ]; then
    run docker build --build-arg INSTRUMENT=1 -f "$HERE/Dockerfile.barchd" \
        -t barch-antithesis-node:latest "$ROOT"
    run docker build -f "$HERE/Dockerfile.workload" -t barch-antithesis-workload:latest "$HERE"
fi
run docker tag barch-antithesis-node:latest "$NODE"
run docker tag barch-antithesis-workload:latest "$WORK"

# The config is docker-compose.yaml with the registry names and this run's
# membership setting. snouty builds the config image from the directory.
CONF=$(mktemp -d "${TMPDIR:-/tmp}/barch-at-config.XXXXXX")
trap 'rm -rf "$CONF"' EXIT
sed -e "s|image: barch-antithesis-node:latest|image: $NODE|" \
    -e "s|image: barch-antithesis-workload:latest|image: $WORK|" \
    -e "s|MEMBERSHIP: \"1\"|MEMBERSHIP: \"$MEMBER\"|" \
    "$HERE/docker-compose.yaml" > "$CONF/docker-compose.yaml"
grep -q "image: $NODE" "$CONF/docker-compose.yaml"
grep -q "image: $WORK" "$CONF/docker-compose.yaml"
grep -q "MEMBERSHIP: \"$MEMBER\"" "$CONF/docker-compose.yaml"
[ "$DRY_RUN" = 1 ] && { echo "--- config"; cat "$CONF/docker-compose.yaml"; echo "---"; }

# snouty can log in and push by itself. Doing it here first puts a registry
# failure in its own step of the log.
if [ "$DRY_RUN" = 1 ]; then
    echo "+ docker login -u antithesis --password-stdin $REG"
else
    printf '%s' "$ANTITHESIS_API_KEY" | docker login -u antithesis --password-stdin "$REG"
fi
run docker push "$NODE"
run docker push "$WORK"

# --source records the run in a property history. Only main and releases get
# one. A branch run on request stays out of it, as the snouty docs ask.
set -- --launcher basic_test --config "$CONF" \
    --test-name "barch-$KIND" \
    --description "barch $KIND $LEN membership=$MEMBER $BRANCH $SHA" \
    --duration "$LEN"
[ -n "$SOURCE" ] && set -- "$@" --source "$SOURCE"
[ -n "${RECIPIENTS:-}" ] && set -- "$@" --recipients "$RECIPIENTS"
run snouty launch "$@"
