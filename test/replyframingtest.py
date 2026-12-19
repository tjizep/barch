"""
Phase 5 of MEMORY-STABILITY-PLAN.md: a reply that fails part way - TODO 1103.

Each case pipelines its commands and a PING on a new connection. The read
stops at EOF or when the bytes end in +PONG. A socket timeout guards against
a hang. It is not a measured time.

BARCH_TEST_FAULT=reply_limit makes a reply buffer refuse to grow past
request_work_bytes, as a refused reservation would. None of the reply has
gone out when that happens, so the client must get one error and no part of
the reply, then +PONG.
  - GET of a value larger than the limit. The bulk is written in one piece.
  - LRANGE, MGET and EXEC of a reply larger than the limit. These write the
    array header first and fail part way through the elements.
  - a reply earlier in the same batch is kept.
  - two replies in one batch that each fit the limit both go out, though
    together they pass it. Earlier replies are the batch's, not the
    command's - TODO 1114.
  - another client still reads and writes after each case.

BARCH_TEST_FAULT=reply_limit,no_room_for_error also makes the error that
replaces a failed reply fail, as a full buffer would - TODO 1115. The server
cannot answer that command, so it must not send anything after the replies
that came before it:
  - the earlier replies arrive whole, then the connection closes, with no
    error and no +PONG.
  - LRANGE, MGET and EXEC under RESP2 and RESP3.
  - another client still reads and writes, and the server stays up.

BARCH_TEST_FAULT=after_reply makes a call fail after it wrote its reply.
  - SET sends +OK and nothing else. The write committed.
  - GET sends its value and nothing else.
  - INFO ERRORS shows the faults fired.
"""
import os
import socket
import subprocess
import sys
import tempfile

import scale

scale.workdir()
PORT = scale.port(default=14103)
BINARY = os.environ.get("BARCHD", os.path.join(os.getcwd(), "barchd"))
if not os.path.exists(BINARY):
    print("SKIP: no barchd at %s" % BINARY)
    sys.exit(scale.SKIPPED)

LIMIT = 64 * 1024
ITEMS = 400
VALUE = b"x" * 1000
PONG = b"+PONG\r\n"

failures = 0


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


class Incomplete(Exception):
    pass


def parse(buf, at):
    """One RESP value from buf at `at`. Returns (value, next). Raises Incomplete."""
    end = buf.find(b"\r\n", at)
    if end < 0:
        raise Incomplete()
    kind, line = buf[at:at + 1], buf[at + 1:end]
    at = end + 2
    if kind in (b"+", b"-", b":", b",", b"_", b"#", b"("):
        return (kind, line), at
    if kind in (b"$", b"=", b"!"):
        n = int(line)
        if n < 0:
            return (kind, None), at
        if len(buf) < at + n + 2:
            raise Incomplete()
        return (kind, buf[at:at + n]), at + n + 2
    if kind in (b"*", b"~", b">", b"%", b"|"):
        n = int(line)
        if kind in (b"%", b"|"):
            n *= 2
        items = []
        for _ in range(max(n, 0)):
            v, at = parse(buf, at)
            items.append(v)
        return (kind, items), at
    raise ValueError("unknown RESP type %r at byte %d" % (kind, at - len(line) - 3))


def exchange(*commands, protocol=2):
    """Send the commands at once. Return (bytes, closed)."""
    s = socket.create_connection(("127.0.0.1", PORT), timeout=120)
    try:
        if protocol == 3:
            s.sendall(cmd("HELLO", 3))
            buf = b""
            while True:
                part = s.recv(1 << 16)
                if not part:
                    return buf, True
                buf += part
                try:
                    _, at = parse(buf, 0)
                    break
                except Incomplete:
                    continue
        s.sendall(b"".join(commands) + cmd("PING"))
        buf = b""
        while not buf.endswith(PONG):
            part = s.recv(1 << 20)
            if not part:
                return buf, True
            buf += part
        return buf, False
    finally:
        s.close()


def framed(label, buf, closed, expect_items=None):
    """Check that the bytes hold no second reply inside the first."""
    if closed:
        # nothing had gone out yet, so the server had no reason to close
        check(False, "%s: connection closed after %d bytes" % (label, len(buf)))
        return
    try:
        first, at = parse(buf, 0)
        second, at = parse(buf, at)
    except Incomplete:
        head = buf[:40]
        tail = buf[-60:]
        check(False, "%s: an error inside the reply (%r ... %r)" % (label, head, tail))
        return
    ok = at == len(buf) and second == (b"+", b"PONG")
    if first[0] == b"-":
        ok = ok and b"bad_alloc" in first[1]
        check(ok, "%s: one error, then PONG (%r)" % (label, first[1][:60]))
    else:
        ok = ok and expect_items is not None and len(first[1]) == expect_items
        check(ok, "%s: full reply, then PONG" % label)


def other_client_works(label):
    buf, closed = exchange(cmd("SET", "after", label), cmd("GET", "after"))
    try:
        a, at = parse(buf, 0)
        b, at = parse(buf, at)
        ok = not closed and a == (b"+", b"OK") and b == (b"$", label.encode())
    except Incomplete:
        ok = False
    check(ok, "%s: another client still reads and writes" % label)


def setup():
    big = b"y" * (4 * LIMIT)
    keys = ["m%d" % i for i in range(ITEMS)]
    pairs = []
    for k in keys:
        pairs += [k, VALUE]
    buf, closed = exchange(cmd("FLUSHALL"),
                           cmd("SET", "big", big),
                           cmd("DEL", "list"),
                           cmd("RPUSH", "list", *([VALUE] * ITEMS)),
                           cmd("MSET", *pairs),
                           cmd("CONFIG", "SET", "request_work_bytes", LIMIT))
    replies = []
    at = 0
    try:
        while at < len(buf):
            v, at = parse(buf, at)
            replies.append(v)
    except Incomplete:
        replies.append((b"-", b"incomplete"))
    errors = [v for v in replies if v[0] == b"-"]
    check(not closed and len(replies) == 7 and not errors, "setup replies %r" % errors)
    return keys


def request_errors():
    buf, closed = exchange(cmd("INFO", "ERRORS"))
    info, _ = parse(buf, 0)
    for line in info[1].splitlines():
        if line.startswith(b"request_errors:"):
            return int(line.split(b":")[1])
    raise AssertionError("no request_errors in INFO ERRORS")


def reply_then_fail():
    """BARCH_TEST_FAULT=after_reply: the call fails after it wrote its reply."""
    for protocol in (2, 3):
        tag = "RESP%d" % protocol
        before = request_errors()
        buf, closed = exchange(cmd("SET", "k", "v1"), protocol=protocol)
        check(not closed and buf == b"+OK\r\n" + PONG,
              "%s SET that fails after +OK sends only +OK (%r)" % (tag, buf[:60]))
        buf, closed = exchange(cmd("GET", "k"), protocol=protocol)
        check(not closed and buf == b"$2\r\nv1\r\n" + PONG,
              "%s GET that fails after its value sends only the value (%r)" % (tag, buf[:60]))
        # the fault must have fired, or the two checks above prove nothing
        check(request_errors() >= before + 2, "%s the after_reply fault fired" % tag)


def run(fault, body):
    with tempfile.TemporaryDirectory() as cwd, open(os.path.join(cwd, "server.log"), "wb") as log:
        env = scale.barch_child_env()
        env["BARCH_TEST_FAULT"] = fault
        proc = subprocess.Popen([BINARY, "--bind", "127.0.0.1", "--port", str(PORT), "--dir", cwd,
                                 "--no-save-on-exit"], cwd=cwd, stdout=log, stderr=log, env=env)
        start = failures
        try:
            scale.wait_for_port(PORT, proc=proc)
            body()
            check(proc.poll() is None, "%s: the server is still running" % fault)
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=60)
            except subprocess.TimeoutExpired:
                scale.stop_hung(proc, 15, 30, log=log.name)
            if failures > start:
                log.flush()
                with open(log.name, "rb") as f:
                    tail = f.read()[-4000:]
                print("server log tail:\n" + tail.decode(errors="replace"))


def reply_limit():
    keys = setup()
    for protocol in (2, 3):
        print("RESP%d" % protocol, flush=True)
        tag = "RESP%d" % protocol

        buf, closed = exchange(cmd("GET", "big"), protocol=protocol)
        framed(tag + " GET larger than the limit", buf, closed)
        check(not closed and buf.startswith(b"-"),
              tag + " GET fails before any byte is written")
        other_client_works(tag + " GET")

        buf, closed = exchange(cmd("LRANGE", "list", 0, -1), protocol=protocol)
        framed(tag + " LRANGE larger than the limit", buf, closed, ITEMS)
        other_client_works(tag + " LRANGE")

        buf, closed = exchange(cmd("MGET", *keys), protocol=protocol)
        framed(tag + " MGET larger than the limit", buf, closed, ITEMS)
        other_client_works(tag + " MGET")

        # MULTI and the QUEUED replies are complete before EXEC fails
        buf, closed = exchange(cmd("MULTI"), cmd("LRANGE", "list", 0, -1), cmd("EXEC"),
                               protocol=protocol)
        if not closed:
            try:
                _, at = parse(buf, 0)
                _, at = parse(buf, at)
                buf = buf[at:]
            except Incomplete:
                pass
        framed(tag + " EXEC larger than the limit", buf, closed, 1)
        other_client_works(tag + " EXEC")

    # a reply before the failed one in the same batch is kept
    buf, closed = exchange(cmd("SET", "before", "1"), cmd("LRANGE", "list", 0, -1))
    try:
        a, at = parse(buf, 0)
        b, at = parse(buf, at)
        c, at = parse(buf, at)
        ok = not closed and at == len(buf) and a == (b"+", b"OK") and b[0] == b"-" \
            and c == (b"+", b"PONG")
    except Incomplete:
        ok = False
    check(ok, "an earlier reply in the batch stays, then one error, then PONG")

    # each LRANGE reply is about 0.6 of the limit, so two pass it together
    part = int(LIMIT * 0.6) // (len(VALUE) + 9)
    buf, closed = exchange(cmd("LRANGE", "list", 0, part - 1), cmd("LRANGE", "list", 0, part - 1))
    try:
        a, at = parse(buf, 0)
        b, at = parse(buf, at)
        c, at = parse(buf, at)
        ok = not closed and at == len(buf) and a[0] == b"*" and len(a[1]) == part \
            and b[0] == b"*" and len(b[1]) == part and c == (b"+", b"PONG")
    except Incomplete:
        ok = False
    check(ok, "two replies that each fit the limit both go out in one batch (%r)" % (buf[:40],))


def no_room():
    """The error that replaces a failed reply cannot be written either."""
    keys = setup()
    for protocol in (2, 3):
        tag = "RESP%d" % protocol
        for label, failing in (("LRANGE", [cmd("LRANGE", "list", 0, -1)]),
                               ("MGET", [cmd("MGET", *keys)]),
                               ("EXEC", [cmd("MULTI"), cmd("LRANGE", "list", 0, -1), cmd("EXEC")])):
            buf, closed = exchange(cmd("SET", "before", "1"), *failing, protocol=protocol)
            replies, at = [], 0
            try:
                while at < len(buf):
                    v, at = parse(buf, at)
                    replies.append(v)
            except Incomplete:
                replies.append((b"?", buf[at:at + 40]))
            # SET's +OK, then MULTI's +OK and LRANGE's +QUEUED for EXEC
            before = [(b"+", b"OK")] + ([(b"+", b"OK"), (b"+", b"QUEUED")] if label == "EXEC" else [])
            check(closed and replies == before,
                  "%s %s with no room for the error: earlier replies, then close (%r)"
                  % (tag, label, replies[len(before):][:2] if replies[:len(before)] == before else replies[:3]))
            other_client_works("%s %s no room" % (tag, label))


def main():
    run("reply_limit", reply_limit)
    run("reply_limit,no_room_for_error", no_room)
    run("after_reply", reply_then_fail)
    print("%d failures" % failures)
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
