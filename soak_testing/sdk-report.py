#!/usr/bin/env python3
"""
Reads the files the Antithesis C++ SDK writes when ANTITHESIS_SDK_LOCAL_OUTPUT
is set - TODO 1059. Prints each assertion that was hit, and exits 1 if an
`always` failed or an `unreachable` was reached.

The SDK writes one JSON object a line. An assertion's line has an
"antithesis_assert" object with assert_type, condition, hit and message. At
start it writes each assertion once with hit false: that's the catalog.

Usage: sdk-report.py FILE...
"""
import json
import sys


def main(paths):
    hits = {}      # message -> (assert_type, times hit)
    catalog = set()
    failed = []
    for path in paths:
        with open(path) as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    a = json.loads(line).get("antithesis_assert")
                except ValueError:
                    continue
                if not a:
                    continue
                msg = a.get("message", "")
                kind = a.get("assert_type", "")
                catalog.add(msg)
                if not a.get("hit"):
                    continue
                t, k = hits.get(msg, (kind, 0))
                hits[msg] = (t, k + 1)
                if kind != "sometimes" and not a.get("condition"):
                    failed.append("%s: %s %s" % (path, msg, json.dumps(a.get("details"))))
    print("sdk: %d assertions in the catalog, %d hit" % (len(catalog), len(hits)))
    for msg in sorted(hits):
        print("  %-12s %6d  %s" % (hits[msg][0], hits[msg][1], msg))
    for msg in sorted(catalog - set(hits)):
        print("  %-12s %6s  %s" % ("not hit", "", msg))
    for f in failed:
        print("FAIL:", f)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
