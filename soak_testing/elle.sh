#!/bin/sh
# Checks a soak's list histories with Elle - TODO 1070.
#
#   ELLE=<jar> soak_testing/elle.sh <history dir> <out dir>
#
# Elle is the checker from the Jepsen project (elle-cli's list-append model).
# It cross-checks lib/listcheck.py. The default model is strict-serializable.
#
# The EDN is written here, on the host, from the round histories. EDN made
# inside images built before TODO 1069 merged each round's keys into one.
#
# Exits 0 only when Elle says the history is valid. The result is
# <out dir>/elle.json; Elle's reports on a failure go in <out dir>.
#
#   ELLE=<jar>       elle-cli's standalone jar. Required.
#   ELLE_HEAP=4g     the JVM's heap
set -eu
HERE=$(cd "$(dirname "$0")" && pwd)
HIST=${1:?usage: elle.sh <history dir> <out dir>}
DIR=${2:?usage: elle.sh <history dir> <out dir>}
JAR=${ELLE:?ELLE must name the elle-cli jar}
mkdir -p "$DIR"

# listcheck already passed in the round checks; here it only writes the EDN
python3 "$HERE/lib/listcheck.py" "$HIST" --edn "$DIR/lists.edn" >"$DIR/listcheck.txt" 2>&1 || true
if [ ! -s "$DIR/lists.edn" ]; then
    echo "elle: no list history in $HIST" >&2
    exit 1
fi

# stdout is the JSON result; Elle's log lines go to stderr
rc=0
java -Xmx"${ELLE_HEAP:-4g}" -jar "$JAR" -m list-append -f edn -v json -d "$DIR" "$DIR/lists.edn" \
    >"$DIR/elle.json" 2>"$DIR/elle.log" || rc=$?

# valid? is true, false or "unknown"; only true passes
python3 - "$DIR/elle.json" "$DIR/lists.edn" "$rc" <<'EOF'
import json, sys
path, edn, rc = sys.argv[1], sys.argv[2], sys.argv[3]
ops = sum(1 for line in open(edn) if ":type :invoke" in line)
try:
    text = open(path).read()
    result = json.loads(text[text.index("{"):])
except (OSError, ValueError) as e:
    print("elle: no result (exit %s): %s" % (rc, e))
    sys.exit(1)
valid = result.get("valid?")
if valid is True:
    print("elle: %d operations, valid (strict-serializable)" % ops)
    sys.exit(0)
print("elle: %d operations, valid? %s: %s" % (ops, valid, ", ".join(result.get("anomaly-types", []))))
sys.exit(1)
EOF
