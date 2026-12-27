# The barchd program - TODO 237.
#
# Python drives the test, but not the server: the whole point of barchd is a RESP
# listener with no python in the process, so this starts the binary, talks to it over
# a socket, and checks /proc/<pid>/maps has nothing python shaped in it.
import ctypes
import os
import signal
import socket
import subprocess
import sys
import time

import scale
import redis

scale.workdir()
PORT = scale.port(default=14350)

BINARY = os.environ.get("BARCHD", os.path.join(os.getcwd(), "barchd"))
if not os.path.exists(BINARY):
    print("SKIP: no barchd at %s" % BINARY)
    sys.exit(scale.SKIPPED)

DATA = os.path.join(os.getcwd(), "barchd_data")
os.makedirs(DATA, exist_ok=True)
for f in os.listdir(DATA):
    if f.endswith(".dat"):
        os.remove(os.path.join(DATA, f))

print("start barchd test with %s" % BINARY, flush=True)

# what's read out of /proc below is Linux's view of the process; Windows has no
# such thing, and under wine /proc is the host's, so it's skipped there
LINUX = sys.platform.startswith("linux")


def start(*args, env=None):
    e = dict(os.environ)
    if env:
        e.update(env)
    p = subprocess.Popen([BINARY, "--port", str(PORT), "--bind", "127.0.0.1",
                          "--dir", DATA] + list(args),
                         stdout=subprocess.PIPE, stderr=subprocess.STDOUT, env=e)
    # wait for the port rather than a fixed sleep: loading shards takes as long as it
    # takes, and on a loaded machine that is not a constant
    end = time.time() + 60
    while time.time() < end:
        if p.poll() is not None:
            out = p.stdout.read().decode(errors="replace")
            raise AssertionError("barchd exited with %s:\n%s" % (p.returncode, out[-2000:]))
        try:
            s = socket.create_connection(("127.0.0.1", PORT), timeout=0.5)
            s.close()
            return p
        except OSError:
            time.sleep(0.1)
    p.kill()
    # what it was doing matters more than the fact that it was not ready: a start
    # that hangs says so in its own log and this used to throw that away
    try:
        out = p.stdout.read().decode(errors="replace")
    except Exception:
        out = "(no output)"
    raise AssertionError("barchd did not listen on %d:\n%s" % (PORT, out[-3000:]))


def stop(p, sig=signal.SIGTERM, timeout=60):
    p.send_signal(sig)
    end = time.time() + timeout
    while time.time() < end:
        if p.poll() is not None:
            out = p.stdout.read().decode(errors="replace")
            # a clean stop is 0. In a sanitizer build a finding inside barchd is its
            # exit status (66), and the python process never sees the report - TODO 581
            assert p.returncode == 0, "barchd exited with %s:\n%s" % (p.returncode, out[-3000:])
            return out
        time.sleep(0.1)
    # what it logged before it got stuck says how far the stop got - TODO 655
    scale.stop_hung(p, sig, timeout)


# --- it answers RESP, with no python in it --------------------------------
print("it serves RESP", flush=True)
proc = start()
try:
    r = redis.Redis(host="127.0.0.1", port=PORT, db=0, protocol=2, socket_timeout=10)
    assert r.ping() is True          # redis-py turns PING into a bool
    assert r.execute_command("FLUSHDB") is not None
    r.set("k", "hello")
    assert r.get("k") == b"hello"
    r.set("durable", "survives a restart")

    if LINUX:
        with open("/proc/%d/maps" % proc.pid) as fh:
            maps = fh.read().lower()
        assert "python" not in maps, "barchd has python mapped into it"

    # --- version and help, which are the other two things a program owes you
    v = subprocess.run([BINARY, "--version"], capture_output=True, text=True)
    assert v.returncode == 0 and v.stdout.strip(), v
    h = subprocess.run([BINARY, "--help"], capture_output=True, text=True)
    assert h.returncode == 0 and "--config" in h.stdout, h.stdout[:400]
finally:
    log = stop(proc)

# --- SIGTERM saves, and the data is there next time -----------------------
print("SIGTERM saves and the keys survive a restart", flush=True)
assert "barchd saving" in log, log[-1500:]
assert "barchd stopped" in log, log[-1500:]

proc = start()
try:
    r = redis.Redis(host="127.0.0.1", port=PORT, db=0, protocol=2, socket_timeout=10)
    assert r.get("durable") == b"survives a restart"
    assert r.get("k") == b"hello"
finally:
    stop(proc)

# --- configuration from the environment and the command line --------------
print("the environment configures it, and --config overrides", flush=True)
proc = start("--config", "hybrid_keys=off", env={"BARCH_MAX_MEMORY_BYTES": "134217728",
                                                 "BARCH_HYBRID_KEYS": "on"})
try:
    r = redis.Redis(host="127.0.0.1", port=PORT, db=0, protocol=2, socket_timeout=10)
    assert r.execute_command("CONFIG", "GET", "max_memory_bytes")[1] == b"134217728"
    # exported on, asked off on the command line: the command line is applied second
    assert r.execute_command("CONFIG", "GET", "hybrid_keys")[1] == b"off"
finally:
    stop(proc)

# --- what it does with nonsense -------------------------------------------
print("bad arguments are refused, with a code that says so", flush=True)
for args, code in ((["--config", "nonsense=1"], 2),
                   (["--port"], 2),
                   (["--not-an-option"], 2),
                   (["--dir", "/no/such/place/at/all"], 1)):
    got = subprocess.run([BINARY] + args, capture_output=True, text=True, timeout=120)
    assert got.returncode == code, (args, got.returncode, got.stderr[:300])


# --- git repositories from the command line - TODO 580 -------------------
print("-g installs a git repository before listening", flush=True)
import shutil
import tempfile

gbase = tempfile.mkdtemp(prefix="bdgit")
gorigin = os.path.join(gbase, "origin.git")


def git(*args):
    subprocess.check_call(["git", "-C", gorigin, *args],
                          stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def gwrite(rel, body):
    with open(os.path.join(gorigin, rel), "w", encoding="utf-8") as f:
        f.write(body)


def gdrop():
    """a fresh data directory, so what -g wrote to the configuration space does not
    follow the rest of this file around"""
    for f in os.listdir(DATA):
        if f.endswith(".dat"):
            os.remove(os.path.join(DATA, f))
    shutil.rmtree(os.path.join(DATA, "functions"), ignore_errors=True)


try:
    os.makedirs(gorigin)
    subprocess.check_call(["git", "init", "-q", "-b", "main", gorigin])
    git("config", "user.email", "t@t")
    git("config", "user.name", "t")
    gwrite("ver.luau", 'function call() return "v1" end\n')
    gwrite("notes.txt", "from main\n")
    git("add", "-A")
    git("commit", "-q", "-m", "v1")
    git("checkout", "-q", "-b", "next")
    gwrite("ver.luau", 'function call() return "v2" end\n')
    git("add", "-A")
    git("commit", "-q", "-m", "v2")
    git("checkout", "-q", "main")

    gdrop()
    # the name is the last part of the URL without .git. asynch defaults to off, so
    # the keys are there for the first request and not eventually
    proc = start("-g", gorigin, "pull=on")
    try:
        r = redis.Redis(host="127.0.0.1", port=PORT, db=0, protocol=2, socket_timeout=10)
        assert r.get("notes.txt") == b"from main\n"
        assert r.execute_command("ver") == b"v1"
        assert os.path.isdir(os.path.join(DATA, "functions", "origin", ".git"))
        st = r.execute_command("FUNCTIONS", "STATUS").decode()
        assert "origin" in st, st
    finally:
        stop(proc)

    print("it stays after the option is dropped, which is what the configuration "
          "space is for", flush=True)
    proc = start()
    try:
        r = redis.Redis(host="127.0.0.1", port=PORT, db=0, protocol=2, socket_timeout=10)
        assert "origin" in r.execute_command("FUNCTIONS", "STATUS").decode()
    finally:
        stop(proc)

    print("several -g, a branch and a space each", flush=True)
    gdrop()
    proc = start("--from-git", gorigin, "branch=main", "space=one",
                 "-g", gorigin, "branch=next", "space=two", "name=nxt",
                 "-g", gorigin, "branch=next", "space=three")
    try:
        r = redis.Redis(host="127.0.0.1", port=PORT, db=0, protocol=2, socket_timeout=10)
        for space, want in (("one", b"v1"), ("two", b"v2"), ("three", b"v2")):
            r.execute_command("USE", space)
            assert r.execute_command("ver") == want, (space, want)
        # the same URL twice and no name for either: the second is numbered
        for name in ("origin", "nxt", "origin-2"):
            assert os.path.isdir(os.path.join(DATA, "functions", name, ".git")), name
    finally:
        stop(proc)
    gdrop()

    print("-g refuses what it cannot use, before listening", flush=True)
    for args, code in ((["-g"], 2),
                       (["-g", "--port", "1"], 2),
                       (["-g", gorigin, "as=nonsense"], 2),
                       (["-g", gorigin, "url=" + gorigin], 2),
                       (["-g", gorigin, "name=x", "-g", gorigin, "name=x"], 2),
                       (["-g", gorigin, "notasetting=1"], 2),
                       # asynch is off, so a clone that fails stops the start
                       (["-g", os.path.join(gbase, "nothing-here.git")], 1)):
        got = subprocess.run([BINARY, "--port", str(PORT), "--bind", "127.0.0.1",
                              "--dir", DATA] + args,
                             capture_output=True, text=True, timeout=120)
        assert got.returncode == code, (args, got.returncode, got.stderr[-300:])
finally:
    gdrop()
    shutil.rmtree(gbase, ignore_errors=True)


# --- importing at boot, into a named key space - TODO 240 -----------------
print("--load-keys and --load-fs, into a space of their own", flush=True)
import shutil
import tempfile

src = tempfile.mkdtemp(prefix="bdload")
try:
    os.makedirs(os.path.join(src, "sub"))
    # not hello.luau: the stem becomes the command name and HELLO is the RESP
    # handshake, which wins - a stored function cannot shadow a builtin
    open(os.path.join(src, "greeting.luau"), "w").write(
        'function call() return "hi from a loaded function" end')
    open(os.path.join(src, "sub", "data.txt"), "wb").write(b"a value")

    proc = start("--load-keys", src + "@site", "--load-fs", src + ":/files@media")
    try:
        r = redis.Redis(host="127.0.0.1", port=PORT, db=0, protocol=2, socket_timeout=10)
        # the default space got neither
        assert r.execute_command("GET", "sub:data.txt") is None
        assert r.execute_command("GET", "fs:n:/files/sub/data.txt") is None

        r.execute_command("USE", "site")
        assert r.execute_command("GET", "sub:data.txt") == b"a value"
        assert r.execute_command("greeting") == b"hi from a loaded function"

        r.execute_command("USE", "media")
        # through the file API rather than the keys behind it - fs.h owns the layout
        r.execute_command("SETF", "fsget", "function call(p) return barch.fs.get(p) end")
        assert r.execute_command("fsget", "/files/sub/data.txt") == b"a value"
    finally:
        stop(proc)

    print("one listener, not three, and the port is recorded - TODO 241", flush=True)
    # setting server_port used to restart the server on a thread of its own, so
    # --port started the listener up to three times, and an exported BARCH_SERVER_PORT
    # started one nobody asked for. Start-up records now and only CONFIG SET acts
    other = PORT + 7
    proc = start(env={"BARCH_SERVER_PORT": str(other)})
    try:
        log_so_far = ""
        r = redis.Redis(host="127.0.0.1", port=PORT, db=0, protocol=2, socket_timeout=10)
        assert r.ping() is True
        # the exported port was recorded and not opened
        try:
            s = socket.create_connection(("127.0.0.1", other), timeout=1)
            s.close()
            raise AssertionError("BARCH_SERVER_PORT started a listener of its own")
        except (ConnectionRefusedError, OSError):
            pass
        # and what is reported is the port this process is really on, which used to
        # be whatever the configuration happened to hold
        assert r.execute_command("CONFIG", "GET", "server_port")[1] == str(PORT).encode()
        assert r.execute_command("CONFIG", "GET", "server_binding")[1] == b"127.0.0.1"

    finally:
        log_so_far = stop(proc)
    starts = log_so_far.count("starting session collector thread")
    assert starts == 1, "the listener was started %d times:\n%s" % (starts, log_so_far[-800:])

    print("CONFIG SET still moves a running listener", flush=True)
    # the other half of it: recording must not act, and asking must
    moved = PORT + 8
    proc = start()
    try:
        r = redis.Redis(host="127.0.0.1", port=PORT, db=0, protocol=2, socket_timeout=10)
        r.execute_command("CONFIG", "SET", "server_port", str(moved))
        end = time.time() + 20
        ok = False
        while time.time() < end:
            try:
                m = redis.Redis(host="127.0.0.1", port=moved, db=0, protocol=2,
                                socket_timeout=5)
                ok = m.ping() is True
                m.close()
                break
            except Exception:
                time.sleep(0.2)
        assert ok, "CONFIG SET server_port did not move the listener"
    finally:
        stop(proc)

    print("arena_dir maps the pages from files - TODO 239", flush=True)
    arenas = os.path.join(src, "arenas")
    proc = start("--config", "arena_dir=" + arenas)
    try:
        r = redis.Redis(host="127.0.0.1", port=PORT, db=0, protocol=2, socket_timeout=60)
        assert r.execute_command("CONFIG", "GET", "arena_dir")[1] == arenas.encode()
        for i in range(2000):
            r.set("arena%05d" % i, "v" * 400)
        assert r.get("arena01999") == b"v" * 400

        files = [f for f in os.listdir(arenas) if f.endswith(".arena")]
        assert files, "arena_dir was set and nothing was mapped from it"
        # one per allocator per shard, named after the arena
        assert any(f.startswith("leaves_") for f in files), files[:4]
        assert any(f.startswith("nodes_") for f in files), files[:4]
    finally:
        stop(proc)

    # --- half of it: the leaves from a file, the tree in memory - TODO 264 ------
    print("arena_map picks which arenas map", flush=True)
    halved = os.path.join(src, "halved")
    proc = start("--config", "arena_dir=" + halved, "--config", "arena_map=leaves")
    try:
        r = redis.Redis(host="127.0.0.1", port=PORT, db=0, protocol=2, socket_timeout=60)
        assert r.execute_command("CONFIG", "GET", "arena_map")[1] == b"leaves"
        for i in range(2000):
            r.set("halved%05d" % i, "v" * 400)
        assert r.get("halved01999") == b"v" * 400
        half = [f for f in os.listdir(halved) if f.endswith(".arena")]
        assert half, "arena_map=leaves mapped nothing"
        assert all(f.startswith("leaves_") for f in half), \
            "arena_map=leaves mapped something else: %s" % [f for f in half
                                                            if not f.startswith("leaves_")][:3]

        # and not one descriptor held for them: an mmap keeps its own reference, and
        # 347 shards times two allocators would exhaust a 1024 limit on its own
        if LINUX:
            fds = os.listdir("/proc/%d/fd" % proc.pid)
            held = 0
            for fd in fds:
                try:
                    if os.readlink("/proc/%d/fd/%s" % (proc.pid, fd)).endswith(".arena"):
                        held += 1
                except OSError:
                    pass
            assert held == 0, "%d arena descriptors are being held open" % held

            # the pages are file backed, so they are evictable rather than anonymous
            anon = 0
            with open("/proc/%d/status" % proc.pid) as fh:
                for line in fh:
                    if line.startswith("RssAnon:"):
                        anon = int(line.split()[1])
            assert anon > 0, "could not read RssAnon"
    finally:
        stop(proc)

    # --- and per space, either way round - TODO 268 -----------------------------
    print("a space maps on its own account", flush=True)
    mine = os.path.join(src, "mine")
    theirs = os.path.join(src, "theirs")
    os.makedirs(mine, exist_ok=True)
    proc = start()                                  # no arena_dir: the server maps nothing
    try:
        r = redis.Redis(host="127.0.0.1", port=PORT, db=0, protocol=2, socket_timeout=60)
        assert r.execute_command("CONFIG", "GET", "arena_dir")[1] == b"off"
        r.execute_command("configuration:SET", "arch.arena_dir", mine)
        r.execute_command("configuration:SET", "arch.arena_map", "leaves")
        for i in range(2000):
            r.execute_command("arch:SET", "a%05d" % i, "v" * 400)
            r.execute_command("plain:SET", "a%05d" % i, "v" * 400)
        assert r.execute_command("arch:GET", "a01999") == b"v" * 400

        got = [f for f in os.listdir(mine) if f.endswith(".arena")]
        assert got, "a space asked to map and nothing did"
        assert all(f.startswith("leaves_arch") for f in got), \
            "only arch's leaves belong here: %s" % got[:4]
    finally:
        stop(proc)

    # the other way: the server maps, one space says no
    print("a space opts out of the server's arena_dir", flush=True)
    proc = start("--config", "arena_dir=" + theirs)
    try:
        r = redis.Redis(host="127.0.0.1", port=PORT, db=0, protocol=2, socket_timeout=60)
        r.execute_command("configuration:SET", "quiet.arena_dir", "off")
        for i in range(2000):
            r.execute_command("quiet:SET", "q%05d" % i, "v" * 400)
            r.execute_command("loud:SET", "l%05d" % i, "v" * 400)
        assert r.execute_command("quiet:GET", "q01999") == b"v" * 400

        got = [f for f in os.listdir(theirs) if f.endswith(".arena")]
        assert any("_loud" in f for f in got), "the space with no opinion should map: %s" % got[:4]
        assert not [f for f in got if "_quiet" in f], \
            "a space that said off still mapped: %s" % [f for f in got if "_quiet" in f]
    finally:
        stop(proc)

    # the data still comes back from the shard file, which is what is authoritative
    proc = start("--config", "arena_dir=" + arenas)
    try:
        r = redis.Redis(host="127.0.0.1", port=PORT, db=0, protocol=2, socket_timeout=60)
        assert r.get("arena01999") == b"v" * 400, "a mapped arena lost its data"
    finally:
        stop(proc)

    print("a clean stop leaves snapshots, and the next start maps - TODO 262", flush=True)
    snaps = os.path.join(src, "mapped")
    proc = start("--config", "arena_dir=" + snaps)
    try:
        r = redis.Redis(host="127.0.0.1", port=PORT, db=0, protocol=2, socket_timeout=60)
        for i in range(3000):
            r.set("mapped%05d" % i, "v%d" % i)
        assert r.get("mapped02999") == b"v2999"
    finally:
        clean_log = stop(proc)
    assert "arena snapshots" in clean_log, clean_log[-600:]
    metas = [f for f in os.listdir(snaps) if f.endswith(".meta")]
    assert metas, "an orderly shutdown wrote no snapshots"

    proc = start("--config", "arena_dir=" + snaps)
    try:
        r = redis.Redis(host="127.0.0.1", port=PORT, db=0, protocol=2, socket_timeout=60)
        assert r.get("mapped02999") == b"v2999", "a mapped arena lost its data"
        assert r.get("mapped00001") == b"v1"
        # read once and gone, checked while it is running: a crash from here on has
        # to find nothing to trust. The clean stop below writes them again, which is
        # what they are for
        assert not [f for f in os.listdir(snaps) if f.endswith(".meta")], \
            "a snapshot survived being read"
    finally:
        mapped_log = stop(proc)
    assert "arenas back rather than loading" in mapped_log, "nothing was mapped back"

    print("a hard kill falls back to the shard file", flush=True)
    proc = start("--config", "arena_dir=" + snaps)
    r = redis.Redis(host="127.0.0.1", port=PORT, db=0, protocol=2, socket_timeout=60)
    r.set("afterkill", "here")
    r.execute_command("SAVE")
    proc.kill()
    proc.wait(timeout=30)
    assert not [f for f in os.listdir(snaps) if f.endswith(".meta")], \
        "a killed process left a snapshot behind"
    proc = start("--config", "arena_dir=" + snaps)
    try:
        r = redis.Redis(host="127.0.0.1", port=PORT, db=0, protocol=2, socket_timeout=60)
        assert r.get("afterkill") == b"here"
        assert r.get("mapped02999") == b"v2999", "the fallback lost data"
    finally:
        killed_log = stop(proc)
    assert "arenas back rather than loading" not in killed_log, \
        "a snapshot was trusted after a hard kill"

    # --- what an arena costs in RAM, not just in address space - TODO 340 -------
    print("KSRESIDENT reports mapped against resident bytes", flush=True)
    resid = os.path.join(src, "resident")
    os.makedirs(resid, exist_ok=True)
    proc = start()                                  # no global arena_dir
    try:
        r = redis.Redis(host="127.0.0.1", port=PORT, db=0, protocol=2, socket_timeout=60)
        # one space mapped from files, one left anonymous, same keys in each
        r.execute_command("configuration:SET", "mapped.arena_dir", resid)
        r.execute_command("configuration:SET", "mapped.arena_map", "all")
        for i in range(4000):
            r.execute_command("mapped:SET", "k%05d" % i, "v" * 400)
            r.execute_command("anon:SET", "k%05d" % i, "v" * 400)

        def resident(space):
            rows = r.execute_command(space + ":KSRESIDENT")
            out = {}
            for at in range(0, len(rows), 2):
                name = rows[at].decode() if isinstance(rows[at], bytes) else rows[at]
                out[name] = rows[at + 1]
            return out

        m = resident("mapped")
        a = resident("anon")
        assert m["arenas"] > 0, m
        assert m["file_backed"] == m["arenas"], \
            "every arena of a mapped space should be file backed: %s" % m
        assert a["file_backed"] == 0, "an anonymous space owns no arena files: %s" % a
        # resident is a part of what is mapped, and the split adds up
        for got in (m, a):
            assert 0 < got["resident_bytes"] <= got["mapped_bytes"], got
            assert got["mapped_bytes"] == got["leaves_mapped_bytes"] + got["nodes_mapped_bytes"], got
            assert got["resident_bytes"] == got["leaves_resident_bytes"] + got["nodes_resident_bytes"], got

        # and it follows reclaim. mincore counts page cache, mapped into this
        # process or not, so dropping the clean cache of the arena files lowers it
        # while the mapping itself stays exactly as big - see TODO 340.
        if LINUX:
            before = resident("mapped")["resident_bytes"]
            libc = ctypes.CDLL("libc.so.6", use_errno=True)
            for name in os.listdir(resid):
                if not name.endswith(".arena"):
                    continue
                fd = os.open(os.path.join(resid, name), os.O_RDONLY)
                os.fsync(fd)
                libc.posix_fadvise(ctypes.c_int(fd), ctypes.c_long(0), ctypes.c_long(0),
                                   ctypes.c_int(4))          # POSIX_FADV_DONTNEED
                os.close(fd)
            time.sleep(0.5)
            after = resident("mapped")
            assert after["resident_bytes"] <= before, \
                "resident did not follow the cache being dropped: %s then %s" % (before, after)
            assert after["mapped_bytes"] == m["mapped_bytes"], \
                "dropping cache changed the mapping size: %s then %s" % (m, after)
            assert r.execute_command("mapped:GET", "k03999") == b"v" * 400, \
                "the space stopped answering after its pages went out"

        # the named subtotal in INFO covers the file backed arenas and nothing
        # else, so it matches what this space maps and leaves the anonymous one
        # out - TODO 341
        def named_subtotal():
            mem = r.info("memory")
            return (int(mem["barch_named_vmm_bytes_allocated"]),
                    int(mem["barch_vmm_bytes_allocated"]))

        named, vmm = named_subtotal()
        assert named == m["mapped_bytes"], \
            "the subtotal should be what the mapped space maps: %d against %d" \
            % (named, m["mapped_bytes"])
        assert vmm >= named + a["mapped_bytes"], \
            "vmm should cover the anonymous space as well: %d against %d" \
            % (vmm, named + a["mapped_bytes"])

        # every space shows up in the ALL form, with the same numbers
        rows = r.execute_command("KSRESIDENT", "ALL")
        names = []
        for row in rows:
            for at in range(0, len(row), 2):
                key = row[at].decode() if isinstance(row[at], bytes) else row[at]
                if key == "space":
                    value = row[at + 1]
                    names.append(value.decode() if isinstance(value, bytes) else value)
        assert "mapped" in names and "anon" in names, names

        # and it comes back down: the mapping is gone, so the subtotal is too
        r.execute_command("UNLOAD", "mapped")
        gone, _ = named_subtotal()
        assert gone == 0, "the subtotal outlived the only file backed space: %d" % gone
    finally:
        stop(proc)

    print("a bad space name is refused before anything is written", flush=True)
    got = subprocess.run([BINARY, "--port", str(PORT), "--dir", DATA,
                          "--load-keys", src + "@not a name"],
                         capture_output=True, text=True, timeout=120)
    assert got.returncode == 1, got.returncode
    assert "not a key space name" in got.stdout + got.stderr, (got.stdout + got.stderr)[-400:]
finally:
    shutil.rmtree(src, ignore_errors=True)

# --- found while testing a watchdog job ------------------------------------
print("a second barchd on a busy port exits with the reason", flush=True)
proc = start()
try:
    # TODO 441: it used to log the bind failure, then "listening", and run on
    # with no listener at all
    other = os.path.join(os.getcwd(), "barchd_data_other")
    os.makedirs(other, exist_ok=True)
    got = subprocess.run([BINARY, "--port", str(PORT), "--bind", "127.0.0.1", "--dir", other],
                         capture_output=True, text=True, timeout=60)
    assert got.returncode == 1, (got.returncode, (got.stdout + got.stderr)[-600:])
    assert "could not listen" in got.stdout + got.stderr, (got.stdout + got.stderr)[-600:]

    print("--bind is the address it listens on", flush=True)
    # TODO 442: the endpoint was built from the port alone, so this listened on
    # 0.0.0.0 whatever --bind said. /proc/net/tcp has listeners as state 0A, with
    # the address in little endian hex: 127.0.0.1 is 0100007F
    if LINUX:
        want_port = "%04X" % PORT
        listening = []
        with open("/proc/net/tcp") as f:
            for line in f.readlines()[1:]:
                local, state = line.split()[1], line.split()[3]
                addr, port = local.split(":")
                if port == want_port and state == "0A":
                    listening.append(addr)
        assert listening == ["0100007F"], listening

    print("a client that runs commands and closes is not a network error", flush=True)
    # TODO 440: an EOF counted whenever the client had sent anything at all
    r = redis.Redis(host="127.0.0.1", port=PORT, db=0, protocol=2, socket_timeout=10)

    def net_errors():
        return int(r.info("errors").get("net_errors", 0))

    before = net_errors()
    for _ in range(5):
        c = redis.Redis(host="127.0.0.1", port=PORT, db=0, protocol=2, socket_timeout=10)
        c.set("polite", "yes")
        c.get("polite")
        c.close()
    time.sleep(0.3)
    assert net_errors() == before, (before, net_errors())
    # hanging up in the middle of a request still counts
    s = socket.create_connection(("127.0.0.1", PORT), timeout=5)
    s.sendall(b"*2\r\n$3\r\nGET\r\n$6\r\npol")
    time.sleep(0.2)
    s.close()
    end = time.time() + 5
    while time.time() < end and net_errors() == before:
        time.sleep(0.1)
    assert net_errors() == before + 1, (before, net_errors())

    print("a saved space is there after a restart without being read first", flush=True)
    # TODO 439: until something read a key in it, a cron job targeting it failed
    # with "not loaded" and its functions were unknown commands
    assert r.execute_command("rs:SETF", "HELLO",
                             "function call() return 'hi from rs' end") == b"OK"
    r.execute_command("rs:SET", "k", "v")
    assert r.execute_command("rs.HELLO") == b"hi from rs"
    assert r.execute_command("rc:SETF", "TICKRC", """
        function call()
            barch.call("INCR", "ticks")
            return "ok"
        end""") == b"OK"
    r.execute_command("rc:SET", "ticks", "0")
    assert r.execute_command("configuration:SETF", "cron/jobs/rcjob", """
        function transport()
            return { kind = "cron", space = "rc", call = "TICKRC",
                     every = "300ms", user = "default" }
        end""") == b"OK"
finally:
    stop(proc)

proc = start()
try:
    r = redis.Redis(host="127.0.0.1", port=PORT, db=0, protocol=2, socket_timeout=10)
    # rs is untouched since the restart: the dotted call is what opens it
    assert r.execute_command("rs.HELLO") == b"hi from rs"
    # rc too, until the cron job opens it. Its status is read from the
    # configuration space, which doesn't touch rc
    end = time.time() + 10
    st = ""
    while time.time() < end:
        st = r.execute_command("FUNCTIONS", "CRON").decode()
        line = [x for x in st.splitlines() if "name=rcjob" in x]
        if line and "runs=0 " not in line[0] + " " and "runs=" in line[0]:
            break
        time.sleep(0.2)
    line = [x for x in st.splitlines() if "name=rcjob" in x]
    assert line and "does not exist" not in line[0] and "not loaded" not in line[0], st
    assert int(r.execute_command("rc:GET", "ticks")) >= 1, st
    r.execute_command("configuration:REMF", "cron/jobs/rcjob")
finally:
    stop(proc)

print("barchd test complete", flush=True)
