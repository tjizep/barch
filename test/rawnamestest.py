"""
The shard calls that can hand out a tomb say so in their name - TODO 1129.
A tomb, an overdue key or a deleted leaf reaches a caller only through a call
named raw_. Readers use search, read_live, live_keys or the sharded_store walks.
This check refuses the old names outside src/art, where art implements them.
"""
import os
import re
import sys

SRC = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src")
OLD = [
    (r"\blocal_leaf\(", "raw_leaf"),
    (r"->lower_bound\(", "raw_lower_bound"),
    (r"\btree_minimum\(", "raw_minimum"),
    (r"\btree_maximum\(", "raw_maximum"),
    (r"\bget_last_leaf_added\(", "raw_last_added"),
    (r"\bart::iterator\b", "art::raw_iterator"),
]


def main():
    found = 0
    for root, dirs, files in os.walk(SRC):
        if os.path.relpath(root, SRC).split(os.sep)[0] == "art":
            continue
        for f in sorted(files):
            if not f.endswith((".cpp", ".h", ".hpp")):
                continue
            path = os.path.join(root, f)
            with open(path, encoding="utf-8", errors="replace") as fh:
                for n, line in enumerate(fh, 1):
                    for pattern, new in OLD:
                        if re.search(pattern, line):
                            found += 1
                            print("%s:%d: use %s: %s" % (os.path.relpath(path, SRC), n, new, line.strip()))
    print("%d failures" % found)
    return 1 if found else 0


if __name__ == "__main__":
    sys.exit(main())
