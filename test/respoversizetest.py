# An argument over redis_max_item_len - TODO 428.
#
# The parser refuses it, and that used to be logged and nothing else: no reply, no
# next read, no close, and the client waited forever. Now the client gets a protocol
# error and the connection is closed, the way redis handles one. What was asked
# before it in the same pipeline is still answered.
import select
import socket
import time

import scale

import redis
import barch

scale.workdir()
PORT = scale.port(default=14498)

print("start resp oversize test", flush=True)
barch.start("0.0.0.0", PORT)
barch.ping("127.0.0.1", PORT)

failures = []


def check(ok, what):
    if not ok:
        print("  FAIL " + what, flush=True)
        failures.append(what)


def bulk(b):
    return b"$%d\r\n%s\r\n" % (len(b), b)


def send_and_read_until_close(s, data, timeout=20):
    s.setblocking(False)
    view = memoryview(data)
    offset = 0
    send_done = False
    got = bytearray()
    closed = False
    deadline = time.time() + timeout
    while not closed and time.time() < deadline:
        rem = max(0.01, min(0.5, deadline - time.time()))
        wlist = [s] if (not send_done and offset < len(view)) else []
        try:
            r, w, _ = select.select([s], wlist, [], rem)
        except OSError:
            break
        if s in r:
            try:
                chunk = s.recv(65536)
            except BlockingIOError:
                chunk = None
            except (ConnectionResetError, OSError):
                closed = True
                send_done = True
                chunk = None
            if chunk == b"":
                closed = True
                send_done = True
            elif chunk:
                got.extend(chunk)
                if b"Protocol error" in got:
                    send_done = True
        if not closed and not send_done and s in w:
            try:
                n = s.send(view[offset:offset + 65536])
                if n > 0:
                    offset += n
            except BlockingIOError:
                pass
            except (BrokenPipeError, ConnectionResetError, OSError):
                send_done = True
    return bytes(got), closed


# Rejects $7000000\r\n (> 6,400,000) upfront; sending only the header avoids
# unread trailing bytes causing TCP RST on Windows - TODO 1262.
s = socket.create_connection(("127.0.0.1", PORT), timeout=20)
got, closed = send_and_read_until_close(
    s, b"*1\r\n" + bulk(b"PING") + b"*3\r\n" + bulk(b"SET") + bulk(b"oversized") + b"$7000000\r\n",
    timeout=20,
)
s.close()
check(got.startswith(b"+PONG\r\n"), "the PING before it is answered: %r" % got[:60])
check(b"-ERR Protocol error" in got or b"-Protocol error" in got,
      "the oversized argument gets a protocol error: %r" % got[:120])
check(closed, "and the connection is closed rather than left waiting")

# the server is fine, and the oversized key was never written
r = redis.Redis(host="127.0.0.1", port=PORT, db=0, protocol=2)
check(r.ping(), "a new connection is answered")
check(r.get("oversized") is None, "nothing was written")
# an argument under the limit still works (a value itself has to fit a 512K page)
r.set("undersized", b"y" * 400_000)
check(len(r.get("undersized")) == 400_000, "an argument under the limit is stored")

if failures:
    print("resp oversize test FAILED: %d" % len(failures), flush=True)
    raise SystemExit(1)
print("resp oversize test ok", flush=True)
barch.stop()
