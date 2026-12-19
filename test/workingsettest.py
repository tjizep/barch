"""
Phase 4 of MEMORY-STABILITY-PLAN.md reduced the working set - TODO 1094.

The changes must not alter results. This test checks each one against a model
on both sides of its switch point, under RESP2 and RESP3.

Checked:
  - ZUNION, ZINTER, ZDIFF, ZINTERCARD and their STORE forms when the first
    input holds 4095, 4096 and 4097 members. ZOPER moves the first input to
    scratch storage after 4096 members.
  - the same commands when the first input holds just under and just over
    1 MiB of members. ZOPER moves it at 1 MiB.
  - order, ties, scores, WEIGHTS, AGGREGATE, LIMIT and a store into its own input.
  - HSCAN and ZSCAN return every entry once with its value or score. A page
    stops near 256 KiB unless it holds one entry. COUNT still caps a page.
  - LRANGE, MGET and HMGET size their replies from a count. Check edges.
  - EXEC moves nested replies. Its reply is the direct replies in order.

`--dump PATH` writes the raw deterministic replies as JSON. Run it against two
builds and compare the files to check that a change kept the bytes.
"""
import argparse
import json
import os
import socket
import subprocess
import sys
import tempfile

import scale

parser = argparse.ArgumentParser()
parser.add_argument("--dump", help="write raw deterministic replies here")
options = parser.parse_args()

scale.workdir()
PORT = scale.port(default=14094)
BINARY = os.environ.get("BARCHD", os.path.join(os.getcwd(), "barchd"))
if not os.path.exists(BINARY):
    print("SKIP: no barchd at %s" % BINARY)
    sys.exit(scale.SKIPPED)

failures = 0
dumped = {}


def check(ok, what):
    global failures
    print("  %-74s %s" % (what, "pass" if ok else "FAIL"), flush=True)
    if not ok:
        failures += 1


def cmd(*args):
    out = b"*%d\r\n" % len(args)
    for a in args:
        a = a if isinstance(a, bytes) else str(a).encode()
        out += b"$%d\r\n%s\r\n" % (len(a), a)
    return out


class Conn:
    """Returns each reply as (raw bytes, value)."""

    def __init__(self, protocol):
        self.s = socket.create_connection(("127.0.0.1", PORT), timeout=300)
        self.buf = b""
        self.at = 0
        if protocol == 3:
            self.call("HELLO", 3)

    def fill(self, n):
        while len(self.buf) - self.at < n:
            part = self.s.recv(1 << 20)
            if not part:
                raise EOFError("the server closed the connection")
            self.buf += part

    def line(self):
        while True:
            end = self.buf.find(b"\r\n", self.at)
            if end >= 0:
                out, self.at = self.buf[self.at:end], end + 2
                return out
            self.fill(len(self.buf) - self.at + 1)

    def exact(self, n):
        self.fill(n + 2)
        out = self.buf[self.at:self.at + n]
        self.at += n + 2
        return out

    def value(self):
        head = self.line()
        kind, rest = head[:1], head[1:]
        if kind in (b"$", b"=", b"!"):
            n = int(rest)
            return None if n < 0 else self.exact(n)
        if kind in (b"*", b"~", b">"):
            n = int(rest)
            return None if n < 0 else [self.value() for _ in range(n)]
        if kind == b"%":
            return [self.value() for _ in range(2 * int(rest))]
        if kind == b"-":
            return Exception(rest.decode())
        if kind == b":":
            return int(rest)
        if kind == b",":
            return float(rest)
        if kind == b"_":
            return None
        return rest

    def read(self):
        start = self.at
        v = self.value()
        raw = self.buf[start:self.at]
        self.buf, self.at = self.buf[self.at:], 0
        return raw, v

    def call(self, *args):
        self.s.sendall(cmd(*args))
        raw, v = self.read()
        if isinstance(v, Exception):
            raise v
        return raw, v

    def many(self, commands):
        """Send a batch, then read every reply."""
        self.s.sendall(b"".join(cmd(*c) for c in commands))
        return [self.read() for _ in commands]

    def close(self):
        self.s.close()


def text(v):
    return v.decode() if isinstance(v, bytes) else v


def pairs(flat_or_nested):
    """WITHSCORES as [(member, score)] under either protocol."""
    if flat_or_nested and isinstance(flat_or_nested[0], list):
        return [(text(m), float(s)) for m, s in flat_or_nested]
    it = iter(flat_or_nested)
    return [(text(m), float(s)) for m, s in zip(it, it)]


def ordered(scores):
    return sorted(scores.items(), key=lambda p: (p[1], p[0]))


def combine(values, aggregate):
    if aggregate == "MIN":
        return min(values)
    if aggregate == "MAX":
        return max(values)
    return sum(values)


def model(op, sets, weights=None, aggregate="SUM"):
    weights = weights or [1] * len(sets)
    if op == "union":
        out = {}
        for s, w in zip(sets, weights):
            for m, sc in s.items():
                out.setdefault(m, []).append(sc * w)
        return {m: combine(v, aggregate) for m, v in out.items()}
    if op == "inter":
        out = {}
        for m, sc in sets[0].items():
            if all(m in s for s in sets[1:]):
                out[m] = combine([s[m] * w for s, w in zip(sets, weights)], aggregate)
        return out
    return {m: sc * weights[0] for m, sc in sets[0].items()
            if not any(m in s for s in sets[1:])}


def load_zset(c, key, members):
    items = list(members.items())
    batch = []
    for i in range(0, len(items), 200):
        args = ["ZADD", key]
        for m, sc in items[i:i + 200]:
            args += [sc, m]
        batch.append(args)
    for raw, v in c.many(batch):
        if isinstance(v, Exception):
            raise v


def keep(label, raw):
    dumped[label] = raw.hex()


def check_zops(c, protocol, tag, a, b, x):
    """One group of sorted set operations against the model."""
    sa, sb, sx = "a" + tag, "b" + tag, "x" + tag
    label = "resp%d %s" % (protocol, tag)
    cases = [
        ("ZUNION", "union", [a, b], [sa, sb], [], None, "SUM"),
        ("ZUNION", "union", [a, b, x], [sa, sb, sx], [1, 2, 3], None, "MAX"),
        ("ZINTER", "inter", [a, b], [sa, sb], [], None, "SUM"),
        ("ZINTER", "inter", [a, x], [sa, sx], [2, 1], None, "MIN"),
        ("ZDIFF", "diff", [a, b], [sa, sb], [], None, "SUM"),
        ("ZDIFF", "diff", [a, b, x], [sa, sb, sx], [], None, "SUM"),
    ]
    for name, op, sets, keys, weights, _, aggregate in cases:
        args = [name, len(keys), *keys]
        if weights:
            args += ["WEIGHTS", *weights]
        if aggregate != "SUM":
            args += ["AGGREGATE", aggregate]
        expect = ordered(model(op, sets, weights, aggregate))
        raw, got = c.call(*args, "WITHSCORES")
        keep("%s %s" % (label, " ".join(map(str, args))), raw)
        check(pairs(got) == expect, "%s %s WITHSCORES, %d members" % (label, " ".join(map(str, args[:2 + len(keys)])), len(expect)))
        raw, got = c.call(*args)
        keep("%s %s plain" % (label, " ".join(map(str, args))), raw)
        check([text(m) for m in got] == [m for m, _ in expect], "%s %s members only" % (label, name))

    for limit, keys in ((0, [sa, sb]), (100, [sa, sb]), (0, [sa, sb, sx])):
        expect = len(model("inter", [{sa: a, sb: b, sx: x}[k] for k in keys]))
        args = ["ZINTERCARD", len(keys), *keys] + (["LIMIT", limit] if limit else [])
        raw, got = c.call(*args)
        keep("%s %s" % (label, " ".join(map(str, args))), raw)
        check(got == (min(expect, limit) if limit else expect), "%s %s = %d" % (label, " ".join(map(str, args)), got))

    stores = [
        ("ZUNIONSTORE", "union", [a, b], [sa, sb]),
        ("ZINTERSTORE", "inter", [a, b], [sa, sb]),
        ("ZDIFFSTORE", "diff", [a, b], [sa, sb]),
    ]
    for name, op, sets, keys in stores:
        dest = "d" + tag
        expect = ordered(model(op, sets))
        _, n = c.call(name, dest, len(keys), *keys)
        raw, got = c.call("ZRANGE", dest, 0, -1, "WITHSCORES")
        keep("%s %s stored" % (label, name), raw)
        check(n == len(expect) and pairs(got) == expect, "%s %s stores %d members" % (label, name, len(expect)))

    # A store whose destination is also its first input.
    own = "o" + tag
    c.call("DEL", own)
    c.call("ZUNIONSTORE", own, 1, sa)
    _, n = c.call("ZINTERSTORE", own, 2, own, sb)
    raw, got = c.call("ZRANGE", own, 0, -1, "WITHSCORES")
    keep("%s own input" % label, raw)
    expect = ordered(model("inter", [a, b]))
    check(n == len(expect) and pairs(got) == expect, "%s ZINTERSTORE into its own input" % label)


def zop_inputs(n, width):
    """First input of n members, plus two overlapping sets with ties in score."""
    pad = "p" * max(0, width - 8)
    a = {"m%06d%s" % (i, pad): float(i % 97) for i in range(n)}
    b = {"m%06d%s" % (i, pad): float(i % 13) / 2 for i in range(0, n + 50, 3)}
    x = {"m%06d%s" % (i, pad): float(i % 5) for i in range(0, n, 2)}
    return a, b, x


def scan_all(c, command, key, *opts):
    """Every page of one full scan: [(entries, payload bytes)]."""
    cursor, pages = b"0", []
    while True:
        _, (cursor, flat) = c.call(command, key, cursor, *opts)
        pages.append(flat)
        if cursor == b"0":
            return pages


def check_scans(c, protocol):
    label = "resp%d" % protocol
    target = 256 * 1024
    # Values around and above the page target, and many small ones.
    fields = {"f%04d" % i: "v" * (100 * 1024) for i in range(12)}
    # Above the page target and below the 512 KiB storage limit for one entry.
    fields["huge"] = "h" * (400 * 1024)
    fields.update({"s%04d" % i: "s%d" % i for i in range(300)})
    c.call("DEL", "scanh")
    items = list(fields.items())
    for i in range(0, len(items), 50):
        args = ["HSET", "scanh"]
        for f, v in items[i:i + 50]:
            args += [f, v]
        c.call(*args)

    pages = scan_all(c, "HSCAN", "scanh", "COUNT", 1000)
    seen = {}
    over = 0
    for flat in pages:
        got = list(zip(flat[::2], flat[1::2]))
        for f, v in got:
            seen.setdefault(text(f), []).append(text(v))
        size = sum(len(v) for _, v in got)
        if len(got) > 1 and size > target:
            over += 1
    check(all(len(v) == 1 for v in seen.values()) and {k: v[0] for k, v in seen.items()} == fields,
          "%s HSCAN COUNT 1000 returns every field once, %d pages" % (label, len(pages)))
    check(over == 0 and len(pages) > 1, "%s HSCAN pages stay near 256 KiB unless one entry" % label)

    pages = scan_all(c, "HSCAN", "scanh", "COUNT", 1000, "NOVALUES")
    names = [text(f) for flat in pages for f in flat]
    check(sorted(names) == sorted(fields) and len(pages) == 1,
          "%s HSCAN NOVALUES fits %d names on one page" % (label, len(names)))

    pages = scan_all(c, "HSCAN", "scanh", "COUNT", 7, "NOVALUES")
    names = [text(f) for flat in pages for f in flat]
    check(sorted(names) == sorted(fields) and max(len(p) for p in pages) <= 7,
          "%s HSCAN COUNT 7 caps each page" % label)

    members = {"z%03d" % i + "m" * (20 * 1024): float(i % 7) for i in range(30)}
    members.update({"t%04d" % i: float(i) for i in range(200)})
    c.call("DEL", "scanz")
    load_zset(c, "scanz", members)
    pages = scan_all(c, "ZSCAN", "scanz", "COUNT", 1000)
    seen, over = {}, 0
    for flat in pages:
        got = list(zip(flat[::2], flat[1::2]))
        for m, s in got:
            seen.setdefault(text(m), []).append(float(s))
        size = sum(len(m) for m, _ in got)
        if len(got) > 1 and size > target:
            over += 1
    check(all(len(v) == 1 for v in seen.values()) and {k: v[0] for k, v in seen.items()} == members,
          "%s ZSCAN COUNT 1000 returns every member once, %d pages" % (label, len(pages)))
    check(over == 0 and len(pages) > 1, "%s ZSCAN pages stay near 256 KiB unless one entry" % label)
    pages = scan_all(c, "ZSCAN", "scanz", "COUNT", 1000, "NOSCORES")
    names = [text(m) for flat in pages for m in flat]
    check(sorted(names) == sorted(members), "%s ZSCAN NOSCORES returns every member once" % label)


def check_sized(c, protocol):
    label = "resp%d" % protocol
    c.call("DEL", "sizedl")
    values = ["e%d" % i for i in range(1000)]
    for i in range(0, 1000, 200):
        c.call("RPUSH", "sizedl", *values[i:i + 200])
    for lo, hi in ((0, -1), (0, 0), (10, 5), (-5, -1), (990, 2000), (-2000, 3), (1000, 1010)):
        raw, got = c.call("LRANGE", "sizedl", lo, hi)
        keep("%s LRANGE %d %d" % (label, lo, hi), raw)
        a = lo if lo >= 0 else max(0, 1000 + lo)
        b = hi if hi >= 0 else 1000 + hi
        check([text(v) for v in got] == values[a:b + 1], "%s LRANGE %d %d gives %d" % (label, lo, hi, len(got)))

    c.call("MSET", *[x for i in range(40) for x in ("sk%d" % i, "sv%d" % i)])
    keys = ["sk%d" % i for i in range(45)] + ["sk3", "missing"]
    raw, got = c.call("MGET", *keys)
    keep("%s MGET" % label, raw)
    check([text(v) for v in got] == [("sv" + k[2:]) if k.startswith("sk") and int(k[2:]) < 40 else None for k in keys],
          "%s MGET with missing and repeated keys" % label)

    c.call("DEL", "sizedh")
    c.call("HSET", "sizedh", *[x for i in range(20) for x in ("hf%d" % i, "hv%d" % i)])
    names = ["hf%d" % i for i in range(25)] + ["hf1"]
    raw, got = c.call("HMGET", "sizedh", *names)
    keep("%s HMGET" % label, raw)
    check([text(v) for v in got] == [("hv" + n[2:]) if int(n[2:]) < 20 else None for n in names],
          "%s HMGET with missing and repeated fields" % label)


def check_exec(c, protocol):
    """EXEC's reply holds the direct replies, byte for byte."""
    label = "resp%d" % protocol
    c.call("DEL", "txz", "txh")
    load_zset(c, "txz", {"q%d" % i: float(i) for i in range(50)})
    c.call("HSET", "txh", *[x for i in range(30) for x in ("f%d" % i, "v%d" % i)])
    queued = [
        ("ZRANGE", "txz", 0, -1, "WITHSCORES"),
        ("HGETALL", "txh"),
        ("LRANGE", "sizedl", 0, 20),
        ("ZUNION", 2, "txz", "txz", "WITHSCORES"),
        ("MGET", "sk1", "nope", "sk2"),
        # A scan reply is a cursor and a page. EXEC must keep it one reply - TODO 1095.
        ("HSCAN", "txh", 0, "COUNT", 100),
        ("ZSCAN", "txz", 0, "COUNT", 100),
        ("SCAN", 0, "MATCH", "tx*", "COUNT", 100000),
        ("PING",),
    ]
    direct = [c.call(*q)[0] for q in queued]
    c.call("MULTI")
    for q in queued:
        c.call(*q)
    raw, got = c.call("EXEC")
    keep("%s EXEC" % label, raw)
    expect = b"*%d\r\n" % len(queued) + b"".join(direct)
    if raw != expect:
        at = next((i for i, (p, q) in enumerate(zip(raw, expect)) if p != q), min(len(raw), len(expect)))
        print("    EXEC differs at byte %d: got %r, direct %r" % (at, raw[max(0, at - 40):at + 40], expect[max(0, at - 40):at + 40]))
    check(raw == expect, "%s EXEC with %d nested replies matches direct replies" % (label, len(queued)))


def main():
    with tempfile.TemporaryDirectory() as cwd, open(os.path.join(cwd, "server.log"), "wb") as log:
        proc = subprocess.Popen([BINARY, "--bind", "127.0.0.1", "--port", str(PORT), "--dir", cwd,
                                 "--no-save-on-exit"], cwd=cwd, stdout=log, stderr=log,
                                env=scale.barch_child_env())
        try:
            scale.wait_for_port(PORT, proc=proc)
            setup = Conn(2)
            groups = []
            # 4096 members is the count switch. Each member is 7 bytes plus its encoding.
            for n in (4095, 4096, 4097):
                groups.append(("n%d" % n, *zop_inputs(n, 8)))
            # 1 MiB is the byte switch. 2000 byte members cost about 2,050 bytes each,
            # so 500 members stay under and 520 go over.
            for n in (500, 520):
                groups.append(("w%d" % n, *zop_inputs(n, 2000)))
            for tag, a, b, x in groups:
                for name, s in (("a", a), ("b", b), ("x", x)):
                    setup.call("DEL", name + tag)
                    load_zset(setup, name + tag, s)
            setup.close()
            for protocol in (2, 3):
                print("RESP%d" % protocol, flush=True)
                c = Conn(protocol)
                for tag, a, b, x in groups:
                    check_zops(c, protocol, tag, a, b, x)
                check_scans(c, protocol)
                check_sized(c, protocol)
                check_exec(c, protocol)
                c.close()
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=60)
            except subprocess.TimeoutExpired:
                scale.stop_hung(proc, 15, 30, log=log.name)
    if options.dump:
        with open(options.dump, "w") as f:
            json.dump(dumped, f, indent=0, sort_keys=True)
    print("%d failures" % failures)
    return 1 if failures else 0


sys.exit(main())
