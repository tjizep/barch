# barchd on a Unix socket from its command line - TODO 1023.
#
# `--bind PATH` turned the port to 0 and listened on the socket, but `--port 0` was
# refused as a bad port. That is the form the docs and START use, so it is the one
# people try first.
#
# Checked here:
#   1. --bind PATH --port 0 listens on the socket and answers there
#   2. --bind PATH alone does the same
#   3. --port 0 with an address is refused, and says it wants a path
#   4. --bind PATH with a real port is refused, rather than the port being dropped
#
# Windows has AF_UNIX sockets and barchd.exe listens on them, but Windows Python's
# socket module has no AF_UNIX, so redis-py can't open one. The client below talks
# RESP over a raw socket: Python's on Linux, winsock's through ctypes on Windows.
import os
import socket
import subprocess
import sys
import tempfile

import scale

scale.workdir()

BINARY = os.environ.get("BARCHD", os.path.join(os.getcwd(), "barchd"))
if not os.path.exists(BINARY):
    print("SKIP: no barchd at %s" % BINARY)
    sys.exit(scale.SKIPPED)

DATA = os.path.join(os.getcwd(), "barchd_socket_data")
os.makedirs(DATA, exist_ok=True)
# a socket path is limited to about 100 bytes, and a build tree can be deeper than
# that. barchd takes a binding with a / in it as a path, so Windows gets forward
# slashes too
SOCK = scale.fwd(os.path.join(tempfile.gettempdir(), "barchd-socket-%d.sock" % os.getpid()))

print("start barchd socket test with %s" % BINARY, flush=True)

if os.name == "nt":
    import ctypes

    _ws2 = ctypes.WinDLL("ws2_32", use_last_error=True)
    _ws2.socket.restype = ctypes.c_size_t
    _ws2.socket.argtypes = [ctypes.c_int, ctypes.c_int, ctypes.c_int]
    _ws2.connect.argtypes = [ctypes.c_size_t, ctypes.c_void_p, ctypes.c_int]
    _ws2.send.argtypes = [ctypes.c_size_t, ctypes.c_char_p, ctypes.c_int, ctypes.c_int]
    _ws2.recv.argtypes = [ctypes.c_size_t, ctypes.c_char_p, ctypes.c_int, ctypes.c_int]
    _ws2.closesocket.argtypes = [ctypes.c_size_t]
    _INVALID = ctypes.c_size_t(-1).value
    # importing socket has already called WSAStartup

    class _sockaddr_un(ctypes.Structure):
        _fields_ = [("family", ctypes.c_ushort), ("path", ctypes.c_char * 108)]

    class _Sock:
        def __init__(self, path):
            self.s = _ws2.socket(1, socket.SOCK_STREAM, 0)   # AF_UNIX is 1
            if self.s == _INVALID:
                raise OSError(ctypes.get_last_error(), "socket")
            addr = _sockaddr_un(1, path.encode())
            if _ws2.connect(self.s, ctypes.byref(addr), ctypes.sizeof(addr)) != 0:
                err = ctypes.get_last_error()
                _ws2.closesocket(self.s)
                raise OSError(err, "connect")

        def sendall(self, data):
            while data:
                n = _ws2.send(self.s, data, len(data), 0)
                if n <= 0:
                    raise OSError(ctypes.get_last_error(), "send")
                data = data[n:]

        def recv(self, n):
            buf = ctypes.create_string_buffer(n)
            got = _ws2.recv(self.s, buf, n, 0)
            if got < 0:
                raise OSError(ctypes.get_last_error(), "recv")
            return buf.raw[:got]

        def close(self):
            _ws2.closesocket(self.s)

    def _open(path):
        return _Sock(path)

    def _has_unix():
        # wine 9 has no AF_UNIX: socket() fails with WSAEAFNOSUPPORT. Windows 10
        # 1803 and later has it
        s = _ws2.socket(1, socket.SOCK_STREAM, 0)
        if s == _INVALID:
            return False
        _ws2.closesocket(s)
        return True
else:
    def _has_unix():
        return True

    def _open(path):
        s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            s.connect(path)
        except OSError:
            s.close()
            raise
        return s


class Client:
    """Enough RESP for the checks here: commands out, replies back as python."""

    def __init__(self, path):
        self.s = _open(path)
        self.buf = b""

    def _line(self):
        while b"\r\n" not in self.buf:
            more = self.s.recv(4096)
            if not more:
                raise ConnectionError("barchd closed the socket")
            self.buf += more
        line, self.buf = self.buf.split(b"\r\n", 1)
        return line

    def _bytes(self, n):
        while len(self.buf) < n + 2:
            more = self.s.recv(4096)
            if not more:
                raise ConnectionError("barchd closed the socket")
            self.buf += more
        data, self.buf = self.buf[:n], self.buf[n + 2:]
        return data

    def _reply(self):
        line = self._line()
        kind, rest = line[:1], line[1:]
        if kind == b"+":
            return rest
        if kind == b"-":
            raise RuntimeError(rest.decode())
        if kind == b":":
            return int(rest)
        if kind == b"$":
            n = int(rest)
            return None if n < 0 else self._bytes(n)
        if kind == b"*":
            n = int(rest)
            return None if n < 0 else [self._reply() for _ in range(n)]
        raise RuntimeError("can't read %r" % line)

    def __call__(self, *args):
        out = b"*%d\r\n" % len(args)
        for a in args:
            a = a if isinstance(a, bytes) else str(a).encode()
            out += b"$%d\r\n%s\r\n" % (len(a), a)
        self.s.sendall(out)
        return self._reply()

    def close(self):
        self.s.close()


def run(*args):
    return subprocess.Popen([BINARY, "--dir", DATA, "--no-save-on-exit"] + list(args),
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT)


def serve(*args):
    """Start barchd and wait until it answers on the socket."""
    p = run(*args)
    while True:
        if p.poll() is not None:
            out = p.stdout.read().decode(errors="replace")
            raise AssertionError("barchd %s exited with %s:\n%s" % (args, p.returncode, out[-2000:]))
        if os.path.exists(SOCK):
            try:
                c = Client(SOCK)
                if c("PING") == b"PONG":
                    return p, c
                c.close()
            except (OSError, ConnectionError):
                pass


def stop(p):
    p.terminate()
    p.wait()
    out = p.stdout.read().decode(errors="replace")
    assert p.returncode == 0, "barchd exited with %s:\n%s" % (p.returncode, out[-2000:])


def refused(*args):
    p = run(*args)
    out = p.communicate()[0].decode(errors="replace")
    assert p.returncode != 0, "barchd %s started; it should have refused" % (args,)
    return out


try:
    if _has_unix():
        # --- 1. a path and port 0 ---------------------------------------------------
        p, c = serve("--bind", SOCK, "--port", "0")
        assert c("SET", "over", "socket") == b"OK"
        assert c("GET", "over") == b"socket"
        assert c("CONFIG", "GET", "server_port") == [b"server_port", b"0"]
        c.close()
        stop(p)

        # --- 2. a path alone --------------------------------------------------------
        p, c = serve("--bind", SOCK)
        assert c("CONFIG", "GET", "server_port") == [b"server_port", b"0"]
        c.close()
        stop(p)
    else:
        print("no AF_UNIX on this system: checking the refusals only", flush=True)

    # --- 3. port 0 needs a path -----------------------------------------------------
    out = refused("--bind", "127.0.0.1", "--port", "0")
    assert "path" in out, out

    # --- 4. a path takes no port ----------------------------------------------------
    out = refused("--bind", SOCK, "--port", "14000")
    assert "port" in out and "path" in out, out
finally:
    if os.path.exists(SOCK):
        os.remove(SOCK)
print("complete barchd socket test")
