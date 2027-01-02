"""
A linearizability check for list-append histories - TODO 1065.

Each operation touches one list: an append of a unique value (RPUSH), or a
read of the whole list (LRANGE). The check is exact for that model, and it
runs in O(n log n) per key, so it needs no search.

Why no search: every value is unique and every read returns the whole list.
So the reads fix the order of every append they saw. Linearizable reads of
one list must all be prefixes of the longest one. A read of length j sits
after the append at position j-1 and before the one at j. Appends no read saw
come last. That fixes one sequence, up to reads of equal length and unseen
appends, which commute. What's left is to give each operation a point inside
its own [invoke, complete] window, in that sequence order. A greedy pass does
it: each point is the later of the previous point and the operation's own
invoke. If a point falls after the operation's complete, no order works.

A completion may carry "why": the errors its call met (TODO 1067). The check
ignores it; reasons() counts them, so a run shows which refusals it reached.

An "info" operation may or may not have happened: its window never closes.
An info append that no read saw is dropped, since "it never happened" fits.
An info read says nothing and is dropped. A "fail" append must never be seen.

    python3 listcheck.py <history dir or files...> [--edn out.edn]

prints each anomaly and exits 1 if there is one. --edn writes the history in
the form elle-cli's list-append checker reads, as a cross-check.
"""
import glob
import json
import os
import sys

INF = float("inf")
# the refusal of a read held on the latch across a write whose commit came back
# unknown - DONE 1012
HELD = "the read waited on a write that may not commit"


class Op:
    __slots__ = ("p", "f", "k", "v", "type", "ti", "tc", "read", "why")

    def __init__(self, p, f, k, v, ti):
        self.p, self.f, self.k, self.v, self.ti = p, f, k, v, ti
        self.type, self.tc, self.read, self.why = None, INF, None, []

    def __repr__(self):
        tc = "inf" if self.tc == INF else self.tc
        v = self.read if self.f == "read" else self.v
        if isinstance(v, list) and len(v) > 6:
            v = v[:3] + ["..."] + v[-2:] + ["(%d)" % len(v)]
        return "%s %s %s %s %s [%s, %s]" % (self.p, self.type, self.f, self.k, v, self.ti, tc)


def _jsonl_files(paths):
    files = []
    for p in paths:
        files += sorted(glob.glob(os.path.join(p, "*.jsonl"))) if os.path.isdir(p) else [p]
    return files


def keys(paths):
    """distinct keys seen in invoke lines, without parsing read arrays"""
    found = set()
    for path in _jsonl_files(paths):
        with open(path) as f:
            for line in f:
                if not line.endswith("\n") or '"invoke"' not in line:
                    continue
                e = json.loads(line)
                if e.get("type") == "invoke":
                    found.add(e["k"])
    return sorted(found)


def load(paths):
    """events from .jsonl files (or dirs of them) -> list of Op, invoke order"""
    files = _jsonl_files(paths)
    ops, bad = [], []
    intern = {}
    for path in files:
        open_ = {}
        with open(path) as f:
            for line in f:
                if not line.endswith("\n"):
                    continue                    # cut short by a kill
                e = json.loads(line)
                p = intern.setdefault(e["p"], e["p"])
                if e["type"] == "invoke":
                    if p in open_:
                        bad.append("process %s invoked twice without a completion" % p)
                    k = intern.setdefault(e["k"], e["k"])
                    v = e["v"]
                    if isinstance(v, str):
                        v = intern.setdefault(v, v)
                    op = Op(p, e["f"], k, v, e["t"])
                    open_[p] = op
                    ops.append(op)
                else:
                    op = open_.pop(p, None)
                    if op is None:
                        bad.append("completion with no invoke: %s" % line.strip())
                        continue
                    op.type = e["type"]
                    op.why = e.get("why") or []
                    if e["type"] in ("ok", "fail"):
                        op.tc = e["t"]
                    if op.f == "read" and e["type"] == "ok":
                        op.read = [intern.setdefault(x, x) if isinstance(x, str) else x for x in e["v"]]
        for op in open_.values():
            op.type = "info"                    # the driver died with it in flight
    ops.sort(key=lambda o: o.ti)
    return ops, bad


def check_key(key, ops):
    """anomalies for one key's ops, as strings"""
    out = []
    appends = {}
    for o in ops:
        if o.f == "append":
            if o.v in appends:
                out.append("%s: value %s appended twice: %s / %s" % (key, o.v, appends[o.v], o))
            appends[o.v] = o
    reads = [o for o in ops if o.f == "read" and o.type == "ok"]

    # one order: every read a prefix of the longest
    longest = max(reads, key=lambda r: len(r.read), default=None)
    order = longest.read if longest else []
    disagree = 0
    for r in reads:
        if len(set(r.read)) != len(r.read):
            dup = sorted({x for x in r.read if r.read.count(x) > 1})
            out.append("%s: a read holds a value twice %s: %s" % (key, dup[:5], r))
        if r.read != order[:len(r.read)]:
            disagree += 1
            if disagree > 3:
                continue
            i = next(i for i, (a, b) in enumerate(zip(r.read, order)) if a != b) \
                if any(a != b for a, b in zip(r.read, order)) else len(order)
            out.append("%s: two reads disagree on the order at position %d: %s / %s"
                       % (key, i, r, longest))
    if disagree > 3:
        out.append("%s: %d more reads disagree with the longest on the order" % (key, disagree - 3))
    if out:
        return out

    pos = {}
    for i, v in enumerate(order):
        a = appends.get(v)
        if a is None:
            out.append("%s: a read saw %s, which nobody appended: %s" % (key, v, longest))
        elif a.type == "fail":
            out.append("%s: a read saw %s, whose append failed: %s" % (key, v, a))
        pos[v] = i
    if out:
        return out

    # the sequence: for each j, the reads of length j, then the append at j.
    # Then the reads of the whole list, then the appends no read saw.
    by_len = {}
    for r in reads:
        by_len.setdefault(len(r.read), []).append(r)
    unseen = [a for v, a in appends.items() if v not in pos and a.type == "ok"]
    seq = []
    for j in range(len(order) + 1):
        if j in by_len:
            seq.append(by_len[j])
        if j < len(order):
            seq.append([appends[order[j]]])
    if unseen:
        seq.append(unseen)

    # point: the latest linearization point so far. who: the op whose invoke
    # set it, so the one o must follow
    point, who = -INF, None
    for group in seq:
        end, end_who = point, who
        for o in group:
            p, w = (point, who) if point >= o.ti else (o.ti, o)
            if p > o.tc:
                out.append(explain(key, o, w, pos))
                return out
            if p > end:
                end, end_who = p, w
        point, who = end, end_who
    return out


def explain(key, o, who, pos):
    """o ended before who began, yet the reads put who first"""
    if o.f == "append" and o.v not in pos:
        what = ("a lost append or a stale read: no read saw %s, but it ended before"
                " the %s below began" % (o.v, "read" if who.f == "read" else "append the reads place last"))
    elif o.f == "append" and who.f == "read":
        what = "a stale read: it missed %s, which ended before the read began" % o.v
    elif o.f == "append":
        what = "an append out of order: %s ended before %s began, but sits after it" % (o.v, who.v)
    elif who.f == "append":
        what = "a read saw %s, whose append began after the read ended" % who.v
    else:
        what = "a stale read: a later read returned fewer values than an earlier one"
    return "%s: %s.\n    %s\n    %s" % (key, what, o, who)


def check(ops):
    by_key = {}
    for o in ops:
        by_key.setdefault(o.k, []).append(o)
    out = []
    for k in sorted(by_key):
        out += check_key(k, by_key[k])
    return out


def reasons(ops):
    """(ops that met a TRYAGAIN, reads refused by the held-read check)"""
    tryagain = sum(any(w.startswith("TRYAGAIN") for w in o.why) for o in ops)
    held = sum(o.f == "read" and any(HELD in w for w in o.why) for o in ops)
    return tryagain, held


def edn(ops, path):
    """the history as elle-cli's list-append input, one map per line"""
    ids, key_ids, procs = {}, {}, {}

    def num(v):
        return ids.setdefault(v, len(ids) + 1)

    def kw(k):
        # the whole key: each round has its own prefix, and l:A:0 and l:B:0
        # are two lists - TODO 1069
        return key_ids.setdefault(k, len(key_ids))

    # store compact tuples instead of pre-formatted read strings, formatting
    # each line while streaming to disk so large histories stay small in RAM.
    events = []
    for o in ops:
        p = procs.setdefault(o.p, len(procs))
        kid = kw(o.k)
        if o.f == "append":
            vid = num(o.v)
            events.append((o.ti, p, "invoke", True, kid, vid))
            if o.type in ("ok", "fail"):
                events.append((o.tc, p, o.type, True, kid, vid))
        else:
            events.append((o.ti, p, "invoke", False, kid, None))
            if o.type == "ok":
                events.append((o.tc, p, "ok", False, kid, o.read))
            elif o.type == "fail":
                events.append((o.tc, p, "fail", False, kid, None))
    events.sort(key=lambda e: e[0])
    t0 = events[0][0] if events else 0
    # elle wants every invoke completed; an info one completes at the end
    last = events[-1][0] if events else 0
    for o in ops:
        if o.type == "info":
            last += 1
            kid = kw(o.k)
            if o.f == "append":
                events.append((last, procs[o.p], "info", True, kid, num(o.v)))
            else:
                events.append((last, procs[o.p], "info", False, kid, None))
    with open(path, "w") as f:
        for i, (t, p, kind, is_append, kid, payload) in enumerate(events):
            if is_append:
                mop = "[:append %d %d]" % (kid, payload)
            elif payload is not None:
                mop = "[:r %d [%s]]" % (kid, " ".join(str(num(v)) for v in payload))
            else:
                mop = "[:r %d nil]" % kid
            f.write("{:index %d :time %d :process %d :type :%s :f :txn :value [%s]}\n"
                    % (i, t - t0, p, kind, mop))


def main(argv):
    out_edn = None
    if "--edn" in argv:
        i = argv.index("--edn")
        out_edn = argv[i + 1]
        argv = argv[:i] + argv[i + 2:]
    ops, bad = load(argv)
    found = bad + check(ops)
    if out_edn:
        edn(ops, out_edn)
    for a in found:
        print("ANOMALY:", a)
    tryagain, held = reasons(ops)
    print("listcheck: %d operations, %d anomalies, %d met TRYAGAIN, %d held reads refused"
          % (len(ops), len(found), tryagain, held))
    return 1 if found else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
