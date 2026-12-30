#!/usr/bin/env python3
"""
RPC, RESP parser, session pipeline, server lifecycle, and io_uring audit tests - TODO 1233-1242.
"""
import math
import os
import select
import shutil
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
PORT = scale.port(default=14992)
IPV6_PORT_URING = scale.port(default=14993)
IPV6_PORT_ASIO = scale.port(default=14994)
TLS_BAD_PORT = scale.port(default=14995)
BINARY = os.environ.get("BARCHD", os.path.join(os.getcwd(), "barchd"))
if not os.path.exists(BINARY):
    print("SKIP: no barchd at %s" % BINARY)
    sys.exit(scale.SKIPPED)

DATA = os.path.join(os.getcwd(), "rpcaudit_data")
shutil.rmtree(DATA, ignore_errors=True)
os.makedirs(DATA, exist_ok=True)

LOG = open(os.path.join(os.getcwd(), "rpcaudittest.log"), "w")
proc = subprocess.Popen(
    [BINARY, "--port", str(PORT), "--bind", "127.0.0.1", "--dir", DATA,
     "--no-save-on-exit",
     "-c", "save_interval=86400000",
     "-c", "maintenance_poll_delay=50"],
    stdout=LOG, stderr=LOG,
)

end = time.time() + 60
while time.time() < end:
    if proc.poll() is not None:
        LOG.close()
        raise RuntimeError("barchd exited early with %s:\n%s"
                           % (proc.returncode, open(LOG.name).read()))
    try:
        socket.create_connection(("127.0.0.1", PORT), timeout=0.5).close()
        break
    except OSError:
        time.sleep(0.1)
else:
    proc.kill()
    raise RuntimeError("barchd did not listen on %d" % PORT)

failures = 0


def check(ok, what):
    global failures
    print("  %-72s %s" % (what, "pass" if ok else "FAIL"), flush=True)
    if not ok:
        failures += 1


def recv_exact(sock, n):
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise EOFError("closed after %d of %d bytes" % (len(buf), n))
        buf.extend(chunk)
    return bytes(buf)


def encode_barch_params(params):
    body = bytearray()
    for p in params:
        b = p.encode("utf-8") if isinstance(p, str) else p
        body.extend(struct.pack("!I", len(b)))
        body.extend(b)
        body.append(0)
    return bytes(body)


def decode_barch_variables(buf):
    out = []
    at = 0
    while at < len(buf):
        t = buf[at]
        at += 1
        if t == 0:  # var_bool
            out.append(("bool", buf[at] == 1))
            at += 1
        elif t == 1:  # var_int64
            out.append(("int64", struct.unpack("!q", buf[at:at + 8])[0]))
            at += 8
        elif t == 2:  # var_uint64
            out.append(("uint64", struct.unpack("!Q", buf[at:at + 8])[0]))
            at += 8
        elif t == 3:  # var_double
            out.append(("double", struct.unpack("!d", buf[at:at + 8])[0]))
            at += 8
        elif t == 4:  # var_string
            sz = struct.unpack("!I", buf[at:at + 4])[0]
            at += 4
            out.append(("string", buf[at:at + sz]))
            at += sz + 1
        elif t == 5:  # var_null
            out.append(("null", None))
        elif t == 6:  # var_error
            sz = struct.unpack("!I", buf[at:at + 4])[0]
            at += 4
            out.append(("error", buf[at:at + sz].decode("utf-8", errors="replace")))
            at += sz + 1
        else:
            raise ValueError("unknown var tag %d" % t)
    return out


WIRE_ENDIAN = b"L" if sys.byteorder == "little" else b"B"
_barch_rpc_fresh = set()


def barch_rpc_open():
    s = socket.create_connection(("127.0.0.1", PORT), timeout=10)
    # 0x00 + 1-byte endian marker ('L'/'B') + native-endian uint32 cmd_barch_call (4)
    s.sendall(b"\x00" + WIRE_ENDIAN + struct.pack("=I", 4))
    _barch_rpc_fresh.add(s.fileno())
    return s


def barch_rpc_call(s, params):
    body = encode_barch_params(params)
    s.sendall(struct.pack("=II", 1, len(body)) + body)
    if s.fileno() in _barch_rpc_fresh:
        _barch_rpc_fresh.discard(s.fileno())
        peer_endian = recv_exact(s, 1)
        if peer_endian != WIRE_ENDIAN:
            raise AssertionError("binary RPC endianness mismatch: got %r, want %r" % (peer_endian, WIRE_ENDIAN))
    r, rsz = struct.unpack("=iI", recv_exact(s, 8))
    payload = recv_exact(s, rsz) if rsz else b""
    return r, decode_barch_variables(payload)


def resp_cmd(*args):
    parts = [("*%d\r\n" % len(args)).encode("ascii")]
    for a in args:
        b = a.encode("utf-8") if isinstance(a, str) else a
        parts.append(("$%d\r\n" % len(b)).encode("ascii"))
        parts.append(b)
        parts.append(b"\r\n")
    return b"".join(parts)


def read_until_close(sock, timeout=10):
    sock.settimeout(timeout)
    got = bytearray()
    closed = False
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            chunk = sock.recv(65536)
        except (ConnectionResetError, BrokenPipeError):
            closed = True
            break
        except socket.timeout:
            break
        if not chunk:
            closed = True
            break
        got.extend(chunk)
    return bytes(got), closed


def read_n_resp_lines(sock, count, timeout=10):
    """Read `count` simple RESP replies (single-line or empty array) from sock."""
    sock.settimeout(timeout)
    buf = bytearray()
    deadline = time.time() + timeout
    while time.time() < deadline:
        if buf.count(b"\r\n") >= count:
            break
        chunk = sock.recv(4096)
        if not chunk:
            break
        buf.extend(chunk)
    return bytes(buf)


def ipv6_available():
    try:
        s = socket.socket(socket.AF_INET6, socket.SOCK_STREAM)
        s.bind(("::1", 0))
        s.close()
        return True
    except OSError:
        return False


try:
    print("1. binary RPC 64-bit int and double serialization (TODO 1233)", flush=True)
    with barch_rpc_open() as s:
        r, vals = barch_rpc_call(s, ["TTL", "no_such_key_rpc"])
        check(r == 0 and vals == [("int64", -2)],
              "binary RPC TTL missing returns int64 -2 (got %r)" % (vals,))

        r, vals = barch_rpc_call(s, ["SET", "rpc_k", "v"])
        check(r == 0, "binary RPC SET succeeds")
        r, vals = barch_rpc_call(s, ["TTL", "rpc_k"])
        check(r == 0 and vals == [("int64", -1)],
              "binary RPC TTL persistent returns int64 -1 (got %r)" % (vals,))

        big_pos = 5_000_000_000
        r, vals = barch_rpc_call(s, ["INCRBY", "rpc_big", str(big_pos)])
        check(r == 0 and vals == [("int64", big_pos)],
              "binary RPC INCRBY > 2^32 returns exact int64 (got %r)" % (vals,))

        big_neg = -10_000_000_000
        r, vals = barch_rpc_call(s, ["INCRBY", "rpc_big", str(big_neg)])
        check(r == 0 and vals == [("int64", big_pos + big_neg)],
              "binary RPC negative 64-bit int64 round-trips (got %r)" % (vals,))

        r, _ = barch_rpc_call(s, ["ZADD", "rpc_zs", "3.141592653589793", "pi", "-0.125", "neg"])
        check(r == 0, "binary RPC ZADD succeeds")
        r, vals = barch_rpc_call(s, ["ZSCORE", "rpc_zs", "pi"])
        check(r == 0 and len(vals) == 1 and vals[0][0] == "double"
              and math.isclose(vals[0][1], 3.141592653589793, rel_tol=1e-12),
              "binary RPC ZSCORE pi returns exact double (got %r)" % (vals,))
        r, vals = barch_rpc_call(s, ["ZSCORE", "rpc_zs", "neg"])
        check(r == 0 and len(vals) == 1 and vals[0][0] == "double"
              and vals[0][1] == -0.125,
              "binary RPC ZSCORE negative double returns exact double (got %r)" % (vals,))

    print("2. binary RPC parser hardening (TODO 1234)", flush=True)
    # 2a. split 2-byte header must not spin and must complete once rest arrives
    with barch_rpc_open() as s:
        _barch_rpc_fresh.discard(s.fileno())
        body = encode_barch_params(["PING"])
        hdr = struct.pack("=II", 1, len(body))
        s.sendall(hdr[:2])
        time.sleep(0.1)
        s.sendall(hdr[2:] + body)
        check(recv_exact(s, 1) == WIRE_ENDIAN, "first binary RPC reply starts with matching endian marker")
        r, rsz = struct.unpack("=iI", recv_exact(s, 8))
        vals = decode_barch_variables(recv_exact(s, rsz))
        check(r == 0 and vals == [("string", b"PONG")],
              "split 2-byte barch header does not spin and answers PING (got %r)" % (vals,))

    # 2b. buffers_size = 0xFFFFFFFF rejected before resize
    with barch_rpc_open() as s:
        _barch_rpc_fresh.discard(s.fileno())
        s.sendall(struct.pack("=II", 1, 0xFFFFFFFF))
        check(recv_exact(s, 1) == WIRE_ENDIAN, "error reply starts with matching endian marker")
        r, rsz = struct.unpack("=iI", recv_exact(s, 8))
        vals = decode_barch_variables(recv_exact(s, rsz))
        check(r == -1 and vals and vals[0][0] == "error" and "too large" in vals[0][1],
              "0xFFFFFFFF buffers_size rejected without OOM (got %r)" % (vals,))
        _, closed = read_until_close(s, timeout=5)
        check(closed, "oversized barch_parser connection closes after error reply")

    # 2c. bad calls != 1 closes cleanly without spinning
    with barch_rpc_open() as s:
        _barch_rpc_fresh.discard(s.fileno())
        s.sendall(struct.pack("=I", 2))
        _, closed = read_until_close(s, timeout=5)
        check(closed, "calls != 1 closes barch_session cleanly")

    # 2d. smaller malformed second request cannot over-read stale buffer from first
    with barch_rpc_open() as s:
        r, _ = barch_rpc_call(s, ["SET", "rpc_big_prev", "X" * 4096])
        check(r == 0, "large binary RPC SET primes buffer")
        # send 8-byte frame claiming a 500-byte param inside an 8-byte buffer
        bad_body = struct.pack("!I", 500) + b"ABCD"
        s.sendall(struct.pack("=II", 1, len(bad_body)) + bad_body)
        _, closed = read_until_close(s, timeout=5)
        check(closed, "small malformed frame cannot over-read stale buffer")

    print("3. RESP parser fixes (TODO 1235)", flush=True)
    # 3a. *0\r\n followed by PING in one segment must not stall
    with socket.create_connection(("127.0.0.1", PORT), timeout=5) as s:
        s.sendall(b"*0\r\n" + resp_cmd("PING"))
        got = read_n_resp_lines(s, 1, timeout=5)
        check(got == b"+PONG\r\n", "*0\\r\\n followed by PING answers PONG (got %r)" % (got,))

    # 3b. non-CRLF bulk terminator rejected immediately (no stall)
    with socket.create_connection(("127.0.0.1", PORT), timeout=5) as s:
        s.sendall(b"*1\r\n$4\r\nPINGXX")
        got, closed = read_until_close(s, timeout=5)
        check(b"Protocol error" in got and closed,
              "malformed bulk terminator returns protocol error and closes (got %r)" % (got,))

    # 3c. oversized bulk header ($7000000\r\n) rejected upfront without waiting for 7 MB
    with socket.create_connection(("127.0.0.1", PORT), timeout=5) as s:
        s.sendall(b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$7000000\r\n")
        got, closed = read_until_close(s, timeout=5)
        check(b"Protocol error" in got and closed,
              "oversized $7000000 header rejected immediately (got %r)" % (got,))

    # 3d. unterminated header > redis_max_item_len rejected (no unbounded growth)
    with socket.create_connection(("127.0.0.1", PORT), timeout=15) as s:
        # Drive send and recv concurrently so the client drains the Protocol error
        # reply before any server-side close/RST can discard unread reply bytes.
        s.setblocking(False)
        # Just past the 6,400,000-byte limit in 16 KB chunks (< 32 KB rpc_io_buffer_size)
        # so no excess unread tail sits in the kernel buffer on Windows - TODO 1262.
        payload = b"*" + (b"A" * (6_400_000 + 8192))
        view = memoryview(payload)
        offset = 0
        send_done = False
        buf = bytearray()
        closed = False
        deadline = time.time() + 15
        while not closed and time.time() < deadline:
            rem = max(0.01, min(0.5, deadline - time.time()))
            wlist = [s] if (not send_done and offset < len(view)) else []
            r, w, _ = select.select([s], wlist, [], rem)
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
                    buf.extend(chunk)
                    if b"Protocol error" in buf:
                        send_done = True
            if not closed and not send_done and s in w:
                try:
                    n = s.send(view[offset:offset + 16384])
                    if n > 0:
                        offset += n
                except BlockingIOError:
                    pass
                except (BrokenPipeError, ConnectionResetError, OSError):
                    send_done = True
        got = bytes(buf)
        check(b"Protocol error" in got and closed,
              "unterminated header > 6.4 MB returns protocol error and closes (got %r)" % (got,))

    print("4. pipelined error replies after async command (TODO 1236)", flush=True)
    with socket.create_connection(("127.0.0.1", PORT), timeout=10) as s:
        s.sendall(resp_cmd("KEYS", "no_such_prefix_*") + resp_cmd("NOSUCHCMD"))
        got = read_n_resp_lines(s, 2, timeout=10)
        check(got.startswith(b"*0\r\n-") and b"unknown command" in got,
              "KEYS + NOSUCHCMD delivers both replies (got %r)" % (got,))

    with socket.create_connection(("127.0.0.1", PORT), timeout=10) as s:
        wire = (resp_cmd("KEYS", "no_such_prefix_*")
                + resp_cmd("NOSUCHCMD")
                + resp_cmd("MULTI")
                + resp_cmd("PING")
                + resp_cmd("EXEC"))
        s.sendall(wire)
        got = read_n_resp_lines(s, 6, timeout=10)
        check(b"*0\r\n" in got and b"unknown command" in got
              and b"+OK\r\n+QUEUED\r\n*1\r\n+PONG\r\n" in got,
              "KEYS + NOSUCHCMD + MULTI + PING + EXEC keeps exact order (got %r)" % (got,))

    print("5. pipelined GET batch after KSPACE DROP (TODO 1237)", flush=True)
    with socket.create_connection(("127.0.0.1", PORT), timeout=10) as s1:
        s1.sendall(resp_cmd("USE", "dropget")
                   + resp_cmd("SET", "a", "old1")
                   + resp_cmd("SET", "b", "old2"))
        init_out = read_n_resp_lines(s1, 3, timeout=10)
        check(init_out == b"+OK\r\n+OK\r\n+OK\r\n",
              "initial USE + SET on raw socket succeeded (got %r)" % (init_out,))
        c2 = redis.Redis(host="127.0.0.1", port=PORT, socket_timeout=10,
                         decode_responses=True, single_connection_client=True)
        c2.execute_command("KSPACE", "DROP", "dropget")
        c2.execute_command("USE", "dropget")
        c2.set("a", "new1")
        c2.set("b", "new2")
        c2.close()
        # send two plain GETs together on s1 so run_get_batch() runs on the dropped space handle
        s1.sendall(resp_cmd("GET", "a") + resp_cmd("GET", "b"))
        got_drop = read_n_resp_lines(s1, 4, timeout=10)
        check(got_drop == b"$4\r\nnew1\r\n$4\r\nnew2\r\n",
              "pipelined GET batch follows space name after KSPACE DROP (got %r)" % (got_drop,))

    print("6. bad TLS cert does not SIGABRT / std::terminate (TODO 1239)", flush=True)
    bad_tls_data = os.path.join(os.getcwd(), "rpcaudit_bad_tls")
    shutil.rmtree(bad_tls_data, ignore_errors=True)
    os.makedirs(bad_tls_data, exist_ok=True)
    bad_res = subprocess.run(
        [BINARY, "--port", str(TLS_BAD_PORT), "--bind", "127.0.0.1",
         "--dir", bad_tls_data, "--no-save-on-exit", "--tls",
         "-c", "tls_pem_certificate_chain_file=/nonexistent/missing.crt"],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=15,
    )
    # Must fail cleanly (non-zero exit), NOT crash with SIGABRT (-6 / 134)
    check(bad_res.returncode > 0 and bad_res.returncode != 128 + signal.SIGABRT,
          "bad TLS cert exits cleanly without SIGABRT (rc=%d)" % bad_res.returncode)

    print("7. IPv6 listener on io_uring and ASIO (TODO 1240)", flush=True)
    if ipv6_available():
        for label, port_v6, env_extra in [
            ("io_uring", IPV6_PORT_URING, {}),
            ("asio", IPV6_PORT_ASIO, {"BARCH_IO_URING": "0"}),
        ]:
            d6 = os.path.join(os.getcwd(), "rpcaudit_v6_" + label)
            shutil.rmtree(d6, ignore_errors=True)
            os.makedirs(d6, exist_ok=True)
            env = os.environ.copy()
            env.update(env_extra)
            log6 = open(os.path.join(os.getcwd(), "rpcaudit_v6_%s.log" % label), "w")
            p6 = subprocess.Popen(
                [BINARY, "--port", str(port_v6), "--bind", "::1",
                 "--dir", d6, "--no-save-on-exit",
                 "-c", "save_interval=86400000"],
                stdout=log6, stderr=log6, env=env,
            )
            try:
                ok_listen = False
                dl = time.time() + 30
                while time.time() < dl and p6.poll() is None:
                    try:
                        s6 = socket.create_connection(("::1", port_v6), timeout=0.5)
                        s6.close()
                        ok_listen = True
                        break
                    except OSError:
                        time.sleep(0.1)
                check(ok_listen, "IPv6 ::1 listener started (%s)" % label)
                if ok_listen:
                    r6 = redis.Redis(host="::1", port=port_v6, socket_timeout=10,
                                     decode_responses=True)
                    check(r6.ping() is True, "IPv6 PING works (%s)" % label)
                    r6.set("v6k", "v6v")
                    check(r6.get("v6k") == "v6v", "IPv6 SET/GET works (%s)" % label)
                    cl = r6.execute_command("CLIENT", "LIST")
                    check("::1" in str(cl), "IPv6 CLIENT LIST reports ::1 (%s)" % label)
                    r6.close()
            finally:
                p6.terminate()
                try:
                    p6.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    p6.kill()
                log6.close()
    else:
        print("  (IPv6 loopback unavailable, skipping section 7)", flush=True)

    print("8. huge blocking timeout waits instead of overflowing (TODO 1242)", flush=True)
    got_blpop = []

    def waiter():
        w = redis.Redis(host="127.0.0.1", port=PORT, socket_timeout=10,
                        decode_responses=True, single_connection_client=True)
        try:
            got_blpop.append(w.execute_command("BLPOP", "huge_to_key", "10000000000"))
        except Exception as e:
            got_blpop.append(e)
        finally:
            w.close()

    t = threading.Thread(target=waiter)
    t.start()
    time.sleep(0.25)
    check(t.is_alive(), "BLPOP 10000000000 is still waiting after 250 ms")
    p = redis.Redis(host="127.0.0.1", port=PORT, socket_timeout=10, decode_responses=True)
    p.rpush("huge_to_key", "hello_huge")
    p.close()
    t.join(timeout=10)
    check(not t.is_alive() and len(got_blpop) == 1
          and list(got_blpop[0]) == ["huge_to_key", "hello_huge"],
          "BLPOP 10000000000 wakes with pushed item (got %r)" % (got_blpop,))

finally:
    proc.terminate()
    try:
        proc.wait(timeout=15)
    except subprocess.TimeoutExpired:
        proc.kill()
    LOG.close()

if failures:
    print("rpc audit test FAILED: %d" % failures, flush=True)
    sys.exit(1)
print("rpc audit test ok", flush=True)
