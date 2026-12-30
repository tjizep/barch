# A RETRIEVE from a source that goes silent ends with an error - TODO 1063.
#
# A group rebuild copies the space from another node with RETRIEVE. The copy
# read from a blocking socket stream with no timeout. ioutil.h set one only on
# streams with expires_from_now(), which this asio doesn't have, so none was
# ever set. When the source died and its FIN never arrived (the node was
# isolated, or its container was torn down), the read waited forever. The
# rebuild runs on the cluster tick thread, so the node stopped ticking.
#
# Now every read and write on that stream has rpc_timeout_s to finish. A fake
# source here accepts the connection and holds it open without a word, so only
# the timeout can end the RETRIEVE. It plays three kinds of silence:
#
#   1. it never answers, not even the ping
#   2. it answers the ping, then says nothing to the copy request
#   3. it starts the copy, then stops partway through the first shard
#
# Each RETRIEVE must come back with an error, the space must keep its keys,
# and barchd must still answer.
#
# Part 4 turns it round: barchd is the source and a fake receiver stops
# reading. The sender held the shards frozen with no time limit, so a SAVE
# on the space waited forever. Now the write times out and lets them go.
import os
import signal
import socket
import struct
import subprocess
import sys
import threading
import time

import scale
import redis

scale.workdir()
LOCAL = scale.port(default=14563)
FAKE = LOCAL + 1

BINARY = os.environ.get("BARCHD", os.path.join(os.getcwd(), "barchd"))
if not os.path.exists(BINARY):
    print("SKIP: no barchd at %s" % BINARY)
    sys.exit(scale.SKIPPED)

DATA = os.path.join(os.getcwd(), "retrievesilent_data")
SPACE = "rs"
SHARDS = 4
N = 50

CMD_PING = 1
CMD_STREAM_SPACE = 5            # src/rpc/barch_rpc.h
BIG = 64                        # 256 KiB values for part 4: 16 MiB
RPC_SERVER_VERSION = 22         # src/rpc/constants.h
WIRE_ENDIAN = b"L" if sys.byteorder == "little" else b"B"


def start(port, data):
    os.makedirs(data, exist_ok=True)
    p = subprocess.Popen([BINARY, "--port", str(port), "--bind", "127.0.0.1",
                          "--dir", data, "--no-save-on-exit"],
                         stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    end = time.time() + 60
    while time.time() < end:
        if p.poll() is not None:
            raise AssertionError("barchd exited with %s" % p.returncode)
        try:
            socket.create_connection(("127.0.0.1", port), timeout=0.5).close()
            return p
        except OSError:
            time.sleep(0.1)
    p.kill()
    raise AssertionError("barchd did not listen on %d" % port)


def read_exact(conn, n):
    got = b""
    while len(got) < n:
        part = conn.recv(n - len(got))
        if not part:
            return None
        got += part
    return got


class FakeSource:
    """Listens like a node's binary port, and goes silent where it's told to.

    Held connections stay open until close(): a closed one would send a FIN,
    and the reader would see the end instead of the silence.
    """

    def __init__(self, port):
        self.mode = "mute"
        self.held = []
        self.lock = threading.Lock()
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.sock.bind(("127.0.0.1", port))
        self.sock.listen(16)
        threading.Thread(target=self.accept, daemon=True).start()

    def accept(self):
        while True:
            try:
                conn, _ = self.sock.accept()
            except OSError:
                return
            with self.lock:
                self.held.append(conn)
            threading.Thread(target=self.serve, args=(conn,), daemon=True).start()

    def serve(self, conn):
        if self.mode == "mute":
            return
        head = read_exact(conn, 6)          # 0x00, 1-byte endian, then the u32 command
        if head is None:
            return
        cmd = struct.unpack("=I", head[2:])[0]
        if cmd == CMD_PING:
            conn.sendall(WIRE_ENDIAN + struct.pack("=i", RPC_SERVER_VERSION))
            return
        if self.mode == "partial":
            # endian marker, status ok, the shard count, then two bytes of the first shard
            conn.sendall(WIRE_ENDIAN + struct.pack("=II", 0, SHARDS) + b"\x01\x00")
        # "after_ping" and "partial" both hold here

    def close(self):
        self.sock.close()
        with self.lock:
            for c in self.held:
                c.close()
            self.held.clear()


failures = 0


def check(ok, what):
    global failures
    print("  %-66s %s" % (what, "pass" if ok else "FAIL"), flush=True)
    if not ok:
        failures += 1


def cmd(r, *args):
    return r.execute_command(SPACE + ":" + args[0], *args[1:])


def contents(r):
    keys = sorted(k.decode() for k in cmd(r, "KEYS", "*"))
    return {k: cmd(r, "GET", k) for k in keys}


proc = None
fake = None
try:
    proc = start(LOCAL, DATA)
    # no socket timeout: the old code hangs here, and ctest's TIMEOUT says so
    r = redis.Redis(host="127.0.0.1", port=LOCAL, protocol=2, socket_timeout=None)
    r.execute_command("CONFIG", "SET", "rpc_timeout_s", "1")
    check(r.execute_command("CONFIG", "GET", "rpc_timeout_s")[1] == b"1",
          "rpc_timeout_s reads back as set")
    r.execute_command("configuration:SET", SPACE + ".shards", str(SHARDS))
    for i in range(N):
        cmd(r, "SET", "k%d" % i, "v%d" % i)
    before = contents(r)

    fake = FakeSource(FAKE)
    for mode, what in (("mute", "a source that never answers"),
                       ("after_ping", "a source silent after the ping"),
                       ("partial", "a source silent partway through a shard")):
        fake.mode = mode
        try:
            cmd(r, "RETRIEVE", "127.0.0.1", str(FAKE))
            err = None
        except redis.ResponseError as e:
            err = str(e)
        check(err is not None and "RETRIEVE" in err, "%s: RETRIEVE fails (%s)" % (what, err))
        check(contents(r) == before, "%s: the space is unchanged" % what)
        check(r.ping(), "%s: barchd still answers" % what)

    # 4. this node is the source, and the receiver stops reading. The copy
    # holds the shards frozen, and a SAVE waits for that freeze to end. The
    # values are random, so they don't compress, and there's more of them than
    # both socket buffers hold, so the sender's write blocks.
    for i in range(BIG):
        cmd(r, "SET", "big%d" % i, os.urandom(1 << 18))
    rx = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    rx.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
    rx.connect(("127.0.0.1", LOCAL))
    rx.sendall(b"\x00" + WIRE_ENDIAN + struct.pack("=I", CMD_STREAM_SPACE)
               + b"".join(struct.pack("=I", len(s)) + s for s in (SPACE.encode(), b"default", b"empty")))
    # endian marker, status 0 and the shard count: the shards are frozen once these arrive
    head = read_exact(rx, 9)
    check(head is not None and head[:1] == WIRE_ENDIAN and struct.unpack("=II", head[1:]) == (0, SHARDS),
          "a receiver that stops reading: the copy starts")
    try:
        saved = cmd(r, "SAVE")
        err = None
    except redis.ResponseError as e:
        saved, err = None, str(e)
    check(err is None, "a receiver that stops reading: SAVE finishes (%s)" % (err or saved))
    check(r.ping(), "a receiver that stops reading: barchd still answers")
    rx.close()

    bad = None
    try:
        r.execute_command("CONFIG", "SET", "rpc_timeout_s", "0")
    except redis.ResponseError as e:
        bad = str(e)
    check(bad is not None, "rpc_timeout_s 0 is refused")
finally:
    if fake is not None:
        fake.close()
    if proc is not None and proc.poll() is None:
        proc.send_signal(signal.SIGKILL)
        proc.wait(timeout=30)

if failures:
    print("FAILED: %d check(s)" % failures)
    sys.exit(1)
print("retrievesilent: all checks passed")
