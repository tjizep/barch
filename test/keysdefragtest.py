"""
KEYS over a space that depends on another, while defrag runs - TODO 1157.

For each key of the source, KEYS asks the space on top if it has the key, or a
tomb for it. It took no latch for that. Defrag lifts a tomb out and puts it back
under the write latch, so KEYS could look in between and list a deleted key. In
an ordered space it could also read a node that was being freed, and barchd
aborted.

Every key of the source is deleted through the top space, so KEYS must never list
one. Other keys are written and deleted meanwhile, which gives defrag work. It
runs until defrag has moved enough pages, not for a time. A correct server can't
fail it, however the threads fall.
"""
import os
import subprocess
import sys
import tempfile
import threading
import redis
import scale

scale.workdir()
PORT = scale.port(default=14157)
BINARY = os.environ.get("BARCHD", os.path.join(os.getcwd(), "barchd"))
if not os.path.exists(BINARY):
    print("SKIP: no barchd at %s" % BINARY)
    sys.exit(scale.SKIPPED)

KEYS = 1000
WALKS = 200
PAGES = 1000

failures = 0


def check(ok, what):
    global failures
    print("  %-74s %s" % (what, "pass" if ok else "FAIL"), flush=True)
    if not ok:
        failures += 1


def client(name):
    c = redis.Redis(host="127.0.0.1", port=PORT, socket_timeout=None, retry=None,
                    single_connection_client=True, decode_responses=True)
    c.execute_command("USE", name)
    return c


def pages_defragged(c):
    s = c.execute_command("STATS")
    if not isinstance(s, dict):
        s = dict(zip(s[::2], s[1::2]))
    return next(int(v) for k, v in s.items() if k.lstrip("$") == "pages_defragged")


def churn(name, stop, errors):
    """writes keys of changing sizes and deletes them, so pages fragment"""
    try:
        c = client(name)
        n = 0
        while not stop.is_set():
            for i in range(400):
                c.set("f%d" % i, "v" * (100 + (n + i) % 50))
            for i in range(400):
                c.delete("f%d" % i)
            n += 1
    except (redis.RedisError, OSError) as e:
        errors.append(e)


def run(kind):
    base, top = client("base_" + kind), client("top_" + kind)
    top.execute_command("KSOPTIONS", "SET", kind)
    top.execute_command("SPACES", "DEPENDS", "top_" + kind, "ON", "base_" + kind)
    for i in range(KEYS):
        base.set("z%d" % i, "1")
    for i in range(KEYS):
        top.delete("z%d" % i)

    stop, errors = threading.Event(), []
    writer = threading.Thread(target=churn, args=("top_" + kind, stop, errors))
    before = pages_defragged(top)
    writer.start()
    walks = wrong = 0
    try:
        while not errors and (walks < WALKS or pages_defragged(top) - before < PAGES):
            if top.execute_command("KEYS", "z*"):
                wrong += 1
            walks += 1
    except (redis.RedisError, OSError) as e:
        errors.append(e)
    finally:
        stop.set()
        writer.join()
    check(not errors, "%s: barchd answers throughout %s" % (kind, errors[:1] or ""))
    check(wrong == 0, "%s: no KEYS reply lists a deleted key (%d of %d did)" % (kind, wrong, walks))


def main():
    with tempfile.TemporaryDirectory() as cwd, open(os.path.join(cwd, "server.log"), "w+b") as log:
        env = scale.barch_child_env()
        env["BARCH_MAINTENANCE_POLL_DELAY"] = "5"
        env["BARCH_ACTIVE_DEFRAG"] = "on"
        proc = subprocess.Popen([BINARY, "--bind", "127.0.0.1", "--port", str(PORT), "--dir", cwd],
                                cwd=cwd, stdout=log, stderr=log, env=env)
        try:
            scale.wait_for_port(PORT, proc=proc)
            for kind in ("UNORDERED", "ORDERED"):
                if proc.poll() is None:
                    run(kind)
        finally:
            died = proc.poll()
            if died is None:
                proc.terminate()
                proc.wait()
            check(died is None, "barchd is still up at the end")
            if died is not None:
                log.seek(0)
                print(log.read()[-4000:].decode(errors="replace"))

    if failures:
        print("FAILED: %d check(s)" % failures)
        sys.exit(1)
    print("keysdefragtest: all checks passed")


if __name__ == "__main__":
    main()
