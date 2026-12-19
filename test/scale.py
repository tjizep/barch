"""How big a test should be.

The suite takes about 510 seconds uninstrumented and several times that under a
sanitizer, which is why TSan only ever got pointed at chaostest by hand. Rather
than keep a second set of shortened tests in step with the real ones, the tests
read their size from here and the size comes from the environment:

    BARCH_TEST_SCALE=0.05 ctest -L short

Unset means 1.0, so a normal run is exactly what it was. See TODO 206.

Tests that already had their own knob keep it, and an explicitly set one wins -
`BARCH_PERF_ENTRIES=50000` still means fifty thousand whatever the scale says.
That is what `env_int` and `env_float` below are for.
"""

import os
import socket
import subprocess
import sys
import time
import uuid

_workdir = ""

# A test that can't run here prints "SKIP: why" and exits with this. ctest
# shows it as skipped (SKIP_RETURN_CODE, set on every test in CMakeLists.txt)
# and so does win32/run_tests.py. Exiting 0 counted a pass, and that hid five
# tests that never found barchd - TODO 1136. A test that skips only one part
# still exits 0: the rest of it ran.
SKIPPED = 77


def scale() -> float:
    """The multiplier. 1.0 unless BARCH_TEST_SCALE says otherwise."""
    try:
        s = float(os.environ.get("BARCH_TEST_SCALE", "1"))
    except ValueError:
        return 1.0
    # a negative or zero scale would mean "run nothing", which is never what
    # anyone wants from a test - treat it as unset
    return s if s > 0 else 1.0


def short() -> bool:
    """True when this is a shortened run."""
    return scale() < 1.0


def scaled(n: int, floor: int = 1) -> int:
    """`n` scaled, never below `floor`.

    The floor matters: a count that scales to zero does not run a small version
    of the test, it runs no version of it, and still reports success.
    """
    return max(floor, int(round(n * scale())))


def scaled_seconds(s: float, floor: float = 1.0) -> float:
    """A duration scaled, with the same floor argument as `scaled`."""
    return max(floor, s * scale())


def env_int(name: str, default: int, floor: int = 1) -> int:
    """An explicit environment value, else `default` scaled."""
    v = os.environ.get(name)
    if v is not None:
        return int(v)
    return scaled(default, floor)


def env_float(name: str, default: float, floor: float = 0.0) -> float:
    """An explicit environment value, else `default` scaled."""
    v = os.environ.get(name)
    if v is not None:
        return float(v)
    return max(floor, default * scale())


def port(offset: int = 0, default: int = 14000) -> int:
    """The port this test should bind.

    ctest hands each test its own base in BARCH_TEST_PORT so they can run
    together - 34 test files had a port literal in them and eighteen of those
    were 14000. Unset means the old literal, so running a test by hand is
    unchanged.

    `offset` is for tests that need more than one: each test owns a block, so
    port(0) and port(1) are both its own.

    A default and the 19 ports after it have to stay below 32768 - TODO 797.
    From there up, Linux hands ports out to outgoing connections, so a node
    restarted by hand can find its raft port taken. 29 defaults had crept up
    to 32900-37900 one new test at a time; the free blocks below 20000 are
    where new ones go now.
    """
    base = os.environ.get("BARCH_TEST_PORT")
    if base is None:
        if default + 20 > 32768:
            raise ValueError("port default %d: keep a test's block below 32768, "
                             "where outgoing connections take theirs" % default)
        return default + offset
    return int(base) + offset


def wait_for_port(port: int, host: str = "127.0.0.1", timeout: float = 60.0,
                  proc=None, what: str = "server") -> None:
    """Block until something answers on `port`, or raise saying what did not.

    The tests that spawn a valkey-server used to sleep a fixed second and carry
    on. That is 25x the time it takes on an idle box and not enough on a loaded
    one: measured at 0.04s idle, 2.0s against 64 busy loops on the same cpu and
    4.0s against 128. Past a second the `valkey-cli --eval` that follows runs
    against nothing, the data it was meant to create never exists, and every
    assertion afterwards fails for a reason unrelated to the test. See TODO 310.

    `proc` is the Popen to watch: if the server dies while we wait, say so now
    rather than after the timeout.
    """
    deadline = time.time() + timeout
    while time.time() < deadline:
        if proc is not None and proc.poll() is not None:
            raise RuntimeError(
                f"{what} exited with {proc.returncode} before it accepted a "
                f"connection on {host}:{port}")
        s = socket.socket()
        s.settimeout(0.25)
        try:
            s.connect((host, port))
            return
        except OSError:
            pass
        finally:
            s.close()
        time.sleep(0.02)
    raise RuntimeError(f"{what} did not accept a connection on {host}:{port} "
                       f"within {timeout:g}s")


def run_checked(cmd, timeout: float = 120.0, what: str = "command"):
    """Run a command and raise if it failed, with its output in the message.

    The tests used to `Popen` the `valkey-cli --eval` that seeds their data and
    never look at the result, so a cli that could not connect looked exactly
    like one that worked. See TODO 310.
    """
    r = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
    if r.returncode != 0:
        raise RuntimeError(
            f"{what} failed with {r.returncode}\n"
            f"  cmd: {' '.join(str(c) for c in cmd)}\n"
            f"  out: {r.stdout.strip()}\n  err: {r.stderr.strip()}")
    return r


def stop_hung(proc, sig, timeout: float, log: str = None, what: str = "barchd"):
    """`proc` didn't exit within `timeout` of `sig`: kill it and fail with what it said.

    The stop helpers used to kill a hung barchd and carry on, or raise a bare "did
    not stop", so a stop that hung in CI said nothing about how far it got. See
    TODO 655 and TODO 656.

    The output comes from `proc`'s stdout pipe when it has one, otherwise from the
    file it was sent to: `log`, or `proc.log_path`, which a test's start() sets when
    it sends barchd's output to a file. Its tail goes in the AssertionError.
    """
    log = log or getattr(proc, "log_path", None)
    proc.kill()
    out = ""
    try:
        piped = proc.communicate(timeout=10)[0]
        if piped:
            out = piped if isinstance(piped, str) else piped.decode(errors="replace")
    except Exception:
        pass
    if not out and log:
        try:
            with open(log, "rb") as f:
                out = f.read().decode(errors="replace")
        except OSError:
            pass
    raise AssertionError(f"{what} did not exit on signal {sig} within {timeout:g}s:\n"
                         + (out[-3000:] if out else "(its output wasn't kept)"))


def workdir(name: str = "", unique: bool = False) -> str:
    """Make a directory for this test and work in it.

    barch writes its shards to the current directory, so two tests in one
    directory fight over the files and a test run twice reads what the last run
    left. Doing it here rather than through ctest's WORKING_DIRECTORY means the
    isolation belongs to the test: running it by hand lands in its own directory
    too, instead of scattering .dat files through the build root.

    Named after the test, not a uuid, so a failure can be looked at afterwards
    and a hundred runs do not leave a hundred directories. BARCH_TEST_UNIQUE=1,
    or unique=True, appends one for when a guaranteed-empty directory matters
    more than being able to find it. See TODO 209.
    """
    global _workdir
    if _workdir:
        # calling twice would nest, since the cwd has already moved into it
        return _workdir
    if not name:
        # the ctest name first: TestScanGuarantees and TestScan are both
        # scantest.py, and so are the two redispytest runs, so the script name
        # would put two tests in one directory - which is the thing this is for
        name = os.environ.get("BARCH_TEST_NAME", "")
    if not name:
        name = os.path.splitext(os.path.basename(sys.argv[0]))[0] or "test"
    if unique or os.environ.get("BARCH_TEST_UNIQUE") == "1":
        name = f"{name}-{uuid.uuid4().hex[:8]}"
    # Pin the root in the environment before moving, so a child process that
    # calls this too resolves to the same directory instead of nesting a second
    # one inside it. rangeconverttest re-executes itself for its second phase and
    # has to find what the first phase wrote.
    root = os.environ.get("BARCH_TEST_ROOT") or os.getcwd()
    os.environ["BARCH_TEST_ROOT"] = root
    d = os.path.join(root, "t", name)
    os.makedirs(d, exist_ok=True)
    os.chdir(d)
    _workdir = d
    return d


def note(test: str) -> None:
    """One line saying the run was shortened, so a fast pass is not mistaken
    for a full one when reading ctest output."""
    if short():
        print(f"{test}: BARCH_TEST_SCALE={scale()} - shortened run", flush=True)


# LD_PRELOAD is how a sanitizer runtime gets into this process, because barch is a
# module python dlopens - see ci/README.md. It is also inherited by anything the
# test spawns, and git or valkey-server are not instrumented, so they die on it
# with "cannot allocate memory in static TLS block".
#
# The runtime is already loaded here by the time this runs, and LD_PRELOAD is only
# read at exec, so dropping it now costs this process nothing and leaves children
# clean. Import scale before spawning anything. See TODO 206.
SANITIZER_PRELOAD = os.environ.get("LD_PRELOAD", "")
if SANITIZER_PRELOAD:
    os.environ.pop("LD_PRELOAD")


def fwd(path: str) -> str:
    """A path with forward slashes, for writing into Luau source or a URL.

    A Windows path's backslashes are escapes in a Luau string. Windows and git
    take forward slashes just as well, and on Linux this changes nothing.
    """
    return path.replace("\\", "/")


def rss_bytes(pid=None) -> int:
    """Resident memory of a process (this one by default), in bytes.

    /proc on Linux; the working set on Windows, which is the same idea.
    """
    if os.name == "nt":
        import ctypes
        from ctypes import wintypes

        class Counters(ctypes.Structure):
            _fields_ = [("cb", wintypes.DWORD), ("PageFaultCount", wintypes.DWORD),
                        ("PeakWorkingSetSize", ctypes.c_size_t),
                        ("WorkingSetSize", ctypes.c_size_t),
                        ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
                        ("QuotaPagedPoolUsage", ctypes.c_size_t),
                        ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
                        ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
                        ("PagefileUsage", ctypes.c_size_t),
                        ("PeakPagefileUsage", ctypes.c_size_t)]

        k32 = ctypes.WinDLL("kernel32")
        k32.OpenProcess.restype = ctypes.c_void_p
        k32.GetCurrentProcess.restype = ctypes.c_void_p
        psapi = ctypes.WinDLL("psapi")
        psapi.GetProcessMemoryInfo.argtypes = [ctypes.c_void_p, ctypes.c_void_p,
                                               wintypes.DWORD]
        if pid is None:
            h = k32.GetCurrentProcess()
        else:
            h = k32.OpenProcess(0x1000 | 0x0010, False, pid)   # query limited | vm read
        c = Counters()
        c.cb = ctypes.sizeof(c)
        ok = psapi.GetProcessMemoryInfo(h, ctypes.byref(c), c.cb)
        if pid is not None:
            k32.CloseHandle(ctypes.c_void_p(h))
        return c.WorkingSetSize if ok else 0
    with open("/proc/%s/statm" % ("self" if pid is None else pid)) as f:
        return int(f.read().split()[1]) * os.sysconf("SC_PAGE_SIZE")


def barch_child_env(env=None):
    """Environment for a child that loads barch itself.

    The opposite case to the one above: a python child that imports barch needs
    the sanitizer runtime just as this process did, so it gets LD_PRELOAD put
    back. Children that are not instrumented - git, valkey-server - want the
    plain `os.environ`, which no longer has it.
    """
    e = dict(os.environ if env is None else env)
    if SANITIZER_PRELOAD:
        e["LD_PRELOAD"] = SANITIZER_PRELOAD
    return e


# Windows has no SIGTERM to send from outside: Popen.send_signal(SIGTERM) and
# terminate() there are TerminateProcess, a kill with no save, and the tests that
# stop a barchd and then look at what it saved would all fail on that alone. A
# Windows barchd waits on an event named Local\barchd-stop-<pid> instead and
# stops on it the way it does on SIGTERM (src/main/barchd.cpp). So on Windows,
# SIGTERM and SIGINT, by send_signal, terminate() or os.kill, set that event
# when the process has one. Anything else - a python child, git - has none and
# is killed as before. kill() is a kill on both. See TODO 599.
if os.name == "nt":
    import ctypes
    import signal as _signal

    _EVENT_MODIFY_STATE = 0x0002
    _kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    _kernel32.OpenEventW.restype = ctypes.c_void_p
    _kernel32.OpenEventW.argtypes = [ctypes.c_uint32, ctypes.c_int, ctypes.c_wchar_p]
    _kernel32.SetEvent.argtypes = [ctypes.c_void_p]
    _kernel32.CloseHandle.argtypes = [ctypes.c_void_p]

    def _ask_barchd_to_stop(pid: int) -> bool:
        """Set barchd's stop event; False when pid isn't a barchd that has one."""
        h = _kernel32.OpenEventW(_EVENT_MODIFY_STATE, 0, f"Local\\barchd-stop-{pid}")
        if not h:
            return False
        try:
            return bool(_kernel32.SetEvent(h))
        finally:
            _kernel32.CloseHandle(h)

    # no SIGKILL on Windows, and sixty tests kill barchd with it. os.kill there
    # ends the process with TerminateProcess for anything that isn't a console
    # event, which is what SIGKILL means, so a number is all that's missing
    if not hasattr(_signal, "SIGKILL"):
        _signal.SIGKILL = 9

    _polite = (_signal.SIGTERM, _signal.SIGINT)
    _popen_terminate = subprocess.Popen.terminate
    _os_kill = os.kill

    def _send_signal(self, sig):
        if self.poll() is not None:
            return
        if sig in _polite:
            if not _ask_barchd_to_stop(self.pid):
                _popen_terminate(self)
            return
        _os_kill(self.pid, sig)

    def _terminate(self):
        _send_signal(self, _signal.SIGTERM)

    def _kill(pid, sig):
        if sig in _polite and _ask_barchd_to_stop(pid):
            return
        _os_kill(pid, sig)

    subprocess.Popen.send_signal = _send_signal
    subprocess.Popen.terminate = _terminate
    os.kill = _kill

    # A pipe on Linux holds 64KB before the writer blocks; one subprocess makes on
    # Windows holds about 4KB. Plenty of tests start barchd with stdout=PIPE and
    # only read it once it has exited, so on Windows barchd fills the pipe with
    # its start-up log and then blocks for good on the next line - typically the
    # one saying it's stopping. Ask for more room than Linux gives, rather than
    # changing every test that relies on the Linux size.
    import _winapi

    _create_pipe = _winapi.CreatePipe

    def _roomy_pipe(attributes, size):
        return _create_pipe(attributes, max(size, 1 << 20))

    _winapi.CreatePipe = _roomy_pipe

    # git marks its object files read-only, and shutil.rmtree on Windows can't
    # delete a read-only file: it fails and, with the ignore_errors=True the
    # tests use, quietly leaves the tree behind. A stale functions/origin/ from
    # one run then makes the git tests fail on the next. Clear the bit and
    # retry, which is what rm -rf does everywhere else. See TODO 599.
    import shutil as _shutil
    import stat as _stat

    _rmtree_orig = _shutil.rmtree

    def _rmtree(path, ignore_errors=False, onerror=None, *, onexc=None, dir_fd=None):
        def clear(func, p, exc):
            try:
                os.chmod(p, _stat.S_IWRITE)
                func(p)
            except OSError:
                if not ignore_errors:
                    raise
                if onexc is not None:
                    onexc(func, p, exc)

        return _rmtree_orig(path, onexc=clear, dir_fd=dir_fd)

    _shutil.rmtree = _rmtree

    # wine's kernel32 has no CopyFile2, and python 3.12's shutil.copy2/move use it
    # when it's there (shutil.copy2 checks at call time, so removing it here is
    # enough). Deleting the attribute makes them fall back to the read/write loop
    # that works everywhere. Only under wine: on real windows CopyFile2 is there
    # and should be the one used. See TODO 599.
    try:
        _is_wine = hasattr(ctypes.WinDLL("ntdll"), "wine_get_version")
    except OSError:
        _is_wine = False
    if _is_wine:
        import _winapi
        if hasattr(_winapi, "CopyFile2"):
            del _winapi.CopyFile2


# redis-py 8 times a read out at 5 s, and its default retry sends the command again
# on a new connection. barch keeps the space a client chose with USE per connection,
# so the resend ran in the default space: a slow INDEX BUILD came back "no index
# called live" (TODO 900). Every redis.Redis a test makes has no retry and no
# timeout, unless it asks for its own. A slow command is waited for, and a lost
# connection fails at the command that lost it. The next command still connects
# again. See TODO 957.
def _quiet_redis():
    try:
        import inspect
        import redis
        from redis.backoff import NoBackoff
        from redis.retry import Retry
    except ImportError:
        return
    init = redis.Redis.__init__
    if getattr(init, "_quiet", False):
        return
    given = inspect.signature(init)

    def quiet_init(self, *args, **kwargs):
        named = given.bind_partial(self, *args, **kwargs).arguments
        if "socket_timeout" not in named:
            kwargs["socket_timeout"] = None
        if not ({"retry", "retry_on_error"} & named.keys()) and not named.get("retry_on_timeout"):
            kwargs["retry"] = Retry(NoBackoff(), 0)
        init(self, *args, **kwargs)

    quiet_init._quiet = True
    redis.Redis.__init__ = quiet_init


_quiet_redis()
