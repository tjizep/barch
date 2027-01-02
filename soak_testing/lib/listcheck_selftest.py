"""
listcheck.py against planted histories - TODO 1065.

Each case is a small history with a known answer. The good ones must pass,
and each bad one must give the anomaly it was built for. soak.sh runs this
before any cluster starts, so a broken checker can't pass a soak.

    python3 listcheck_selftest.py
"""
import itertools
import os
import random
import sys
import tempfile

import listcheck

# (process, f, key, value, invoke, complete, type). value is the appended
# value or the list a read returned. complete None leaves it in flight.
CASES = {
    "concurrent appends and reads": (None, [
        ("p1", "append", "k", "a", 0, 100, "ok"),
        ("p2", "read", "k", [], 50, 60, "ok"),
        ("p3", "read", "k", ["a"], 55, 70, "ok"),
        ("p2", "append", "k", "b", 80, 120, "ok"),
        ("p3", "read", "k", ["a", "b"], 130, 140, "ok"),
    ]),
    "an info append seen, an info append unseen, a failed one unseen": (None, [
        ("p1", "append", "k", "a", 0, None, "info"),
        ("p2", "append", "k", "b", 0, None, "info"),
        ("p3", "append", "k", "c", 0, 5, "fail"),
        ("p4", "read", "k", ["a"], 50, 60, "ok"),
    ]),
    "an info read says nothing": (None, [
        ("p1", "append", "k", "a", 0, 10, "ok"),
        ("p2", "read", "k", None, 20, None, "info"),
        ("p3", "read", "k", ["a"], 20, 30, "ok"),
    ]),
    "keys are checked apart": (None, [
        ("p1", "append", "x", "a", 0, 10, "ok"),
        ("p2", "read", "y", [], 20, 30, "ok"),
    ]),
    "a stale read": ("stale read", [
        ("p1", "append", "k", "a", 0, 10, "ok"),
        ("p2", "read", "k", [], 20, 30, "ok"),
    ]),
    "a read goes backwards": ("stale read", [
        ("p1", "append", "k", "a", 0, 5, "ok"),
        ("p1", "append", "k", "b", 6, 9, "ok"),
        ("p2", "read", "k", ["a", "b"], 10, 20, "ok"),
        ("p3", "read", "k", ["a"], 30, 40, "ok"),
    ]),
    "a lost append": ("lost append", [
        ("p1", "append", "k", "a", 0, 10, "ok"),
        ("p2", "append", "k", "b", 0, 10, "ok"),
        ("p3", "read", "k", ["b"], 20, 30, "ok"),
    ]),
    "appends out of real-time order": ("append out of order", [
        ("p1", "append", "k", "a", 0, 10, "ok"),
        ("p2", "append", "k", "b", 20, 30, "ok"),
        ("p3", "read", "k", ["b", "a"], 40, 50, "ok"),
    ]),
    "a read sees an append not yet sent": ("began after the read ended", [
        ("p1", "read", "k", ["a"], 0, 5, "ok"),
        ("p2", "append", "k", "a", 10, 20, "ok"),
    ]),
    "two reads disagree on the order": ("disagree on the order", [
        ("p1", "append", "k", "a", 0, 100, "ok"),
        ("p2", "append", "k", "b", 0, 100, "ok"),
        ("p3", "read", "k", ["a", "b"], 10, 110, "ok"),
        ("p4", "read", "k", ["b", "a"], 10, 110, "ok"),
    ]),
    "a read sees a value nobody appended": ("nobody appended", [
        ("p1", "read", "k", ["z"], 0, 10, "ok"),
    ]),
    "a read sees a failed append": ("append failed", [
        ("p1", "append", "k", "a", 0, 10, "fail"),
        ("p2", "read", "k", ["a"], 20, 30, "ok"),
    ]),
    "a read holds a value twice": ("twice", [
        ("p1", "append", "k", "a", 0, 10, "ok"),
        ("p2", "read", "k", ["a", "a"], 20, 30, "ok"),
    ]),
}


def write(dirname, ops):
    """one file per process, events in time order, as History writes them"""
    events = {}
    for p, f, k, v, ti, tc, kind, *why in ops:
        events.setdefault(p, []).append((ti, '{"t": %d, "p": "%s", "type": "invoke", "f": "%s", "k": "%s", "v": %s}'
                                         % (ti, p, f, k, "null" if f == "read" else '"%s"' % v)))
        if tc is not None:
            body = "null" if v is None else (listcheck.json.dumps(v))
            extra = ', "why": %s' % listcheck.json.dumps(why[0]) if why else ""
            events[p].append((tc, '{"t": %d, "p": "%s", "type": "%s", "f": "%s", "k": "%s", "v": %s%s}'
                              % (tc, p, kind, f, k, body, extra)))
    for p, evs in events.items():
        evs.sort(key=lambda e: e[0])         # stable: an invoke stays before its completion
        with open(os.path.join(dirname, p + ".jsonl"), "w") as out:
            out.write("".join(e + "\n" for _, e in evs))


def brute(ops):
    """
    Linearizable by search: some order of the ops that respects real time,
    in which every ok read returns the list so far. Info appends may be in
    or out; info reads and failed ops are out.
    """
    must = [o for o in ops if o[6] == "ok"]
    maybe = [o for o in ops if o[6] == "info" and o[1] == "append"]
    for n in range(len(maybe) + 1):
        for extra in itertools.combinations(maybe, n):
            chosen = must + list(extra)
            for perm in itertools.permutations(chosen):
                ok, lists = True, {}
                for i, o in enumerate(perm):
                    # nothing later in the order may have ended before o began
                    if any(q[5] is not None and q[5] < o[4] for q in perm[i + 1:]):
                        ok = False
                        break
                    cur = lists.setdefault(o[2], [])
                    if o[1] == "append":
                        cur.append(o[3])
                    elif o[3] != cur:
                        ok = False
                        break
                if ok:
                    return True
    return False


def random_history(rng):
    """
    A few ops on one or two keys. Each is run against a real list at a
    random point inside its window, so most are linearizable; then and
    sometimes a read is bent, or an outcome turned to info or fail.
    """
    ops, lists = [], {}
    n = rng.randint(2, 6)
    for i in range(n):
        ti = rng.randint(0, 40)
        tc = ti + rng.randint(0, 15)
        ops.append(["p%d" % i, "append" if rng.random() < 0.5 else "read",
                    rng.choice("xy"), None, ti, tc, "ok", rng.uniform(ti, tc)])
    for o in sorted(ops, key=lambda o: o[7]):
        cur = lists.setdefault(o[2], [])
        if o[1] == "append":
            o[3] = "v%s" % o[0]
            cur.append(o[3])
        else:
            o[3] = list(cur)
    for o in ops:
        r = rng.random()
        if o[1] == "read" and r < 0.2 and o[3]:
            o[3] = o[3][:-1]                      # stale
        elif o[1] == "read" and r < 0.3 and len(o[3]) > 1:
            o[3] = o[3][::-1]                     # out of order
        elif o[1] == "append" and r < 0.15:
            o[5], o[6] = None, "info"
        elif o[1] == "append" and r < 0.2:
            o[6] = "fail"
    return [tuple(o[:7]) for o in ops]


def fuzz(rounds, seed=1065):
    """listcheck agrees with the search on every random history"""
    rng = random.Random(seed)
    bad = good = 0
    for _ in range(rounds):
        ops = random_history(rng)
        with tempfile.TemporaryDirectory() as d:
            write(d, ops)
            loaded, errs = listcheck.load([d])
            fast = not (errs + listcheck.check(loaded))
        slow = brute(ops)
        if fast != slow:
            print("    listcheck says %s, the search says %s:" % (fast, slow))
            for o in ops:
                print("     ", o)
            return False, good, bad
        good += slow
        bad += not slow
    return True, good, bad


# the errors a call met (TODO 1067): an 8th field, "why". Two ops met a
# TRYAGAIN; one is a read the held-read check refused. None is an anomaly.
REASONS = [
    ("p1", "append", "k", "a", 0, 10, "ok", ["TRYAGAIN no quorum has confirmed this leader within its lease"]),
    ("p2", "read", "k", None, 20, 30, "fail",
     ["TRYAGAIN this node's copy of the space is being rebuilt; " + listcheck.HELD]),
    ("p3", "read", "k", None, 20, 30, "fail", ["TRYAGAIN this node's copy of the space is being rebuilt"]),
    ("p4", "read", "k", ["a"], 40, 50, "ok", ["NOTLEADER 10.0.0.2:6379"]),
]


def main():
    failures = 0
    with tempfile.TemporaryDirectory() as d:
        write(d, REASONS)
        loaded, bad = listcheck.load([d])
        got = listcheck.reasons(loaded)
        ok = not (bad + listcheck.check(loaded)) and got == (3, 1)
    print("  %-66s %s" % ("why is read: 3 met TRYAGAIN, 1 held read refused (%d, %d)" % got,
                          "pass" if ok else "FAIL"))
    failures += not ok
    # two rounds' lists with the same number at the end stay apart in the EDN
    # (TODO 1069): elle would see one list otherwise
    with tempfile.TemporaryDirectory() as d:
        write(d, [("p1", "append", "l:111:0", "a", 0, 10, "ok"),
                  ("p2", "append", "l:222:0", "b", 0, 10, "ok")])
        got_keys = listcheck.keys([d])
        loaded, _ = listcheck.load([d])
        listcheck.edn(loaded, os.path.join(d, "h.edn"))
        keys = {line.split("[:append ")[1].split()[0]
                for line in open(os.path.join(d, "h.edn")) if ":append" in line}
    ok = len(keys) == 2 and got_keys == ["l:111:0", "l:222:0"]
    print("  %-66s %s" % ("keys() and EDN keep l:111:0 and l:222:0 apart (%d keys)" % len(keys),
                          "pass" if ok else "FAIL"))
    failures += not ok
    for name, (want, ops) in CASES.items():
        with tempfile.TemporaryDirectory() as d:
            write(d, ops)
            loaded, bad = listcheck.load([d])
            found = bad + listcheck.check(loaded)
            listcheck.edn(loaded, os.path.join(d, "h.edn"))
        if want is None:
            ok = not found
        else:
            ok = len(found) == 1 and want in found[0]
        print("  %-66s %s" % (name, "pass" if ok else "FAIL"))
        if not ok:
            failures += 1
            print("    want %s, got %s" % (want or "no anomaly", found))
    ok, good, bad = fuzz(3000)
    print("  %-66s %s" % ("agrees with a search on 3000 random histories (%d good, %d bad)"
                          % (good, bad), "pass" if ok else "FAIL"))
    failures += not ok
    if failures:
        print("listcheck selftest: FAILED %d case(s)" % failures)
        return 1
    print("listcheck selftest: all %d cases passed" % len(CASES))
    return 0


if __name__ == "__main__":
    sys.exit(main())
