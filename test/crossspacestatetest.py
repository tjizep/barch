"""
A value keeps its meaning when it changes space or is compressed - TODO 1124.
A leaf carries state that belongs to its space: compressed with that space's
dictionary, and filed in the hash or the tree by that space's ordered flag.
MOVE and COPY ... DB copied the raw bytes and the source's flags into another
space. INCR and INCRBYFLOAT met a compressed number and did not decompress it.
Checks:
  - MOVE and COPY DB of a compressed value read back as written, in a space
    with no dictionary
  - MOVE and COPY DB from an ordered space into an unordered one, and back,
    leave a key that GET, EXISTS and KEYS find
  - INCR and INCRBYFLOAT on a compressed number add to it
"""
import os
import subprocess
import sys
import tempfile
import redis
import scale

scale.workdir()
PORT = scale.port(default=14124)
BINARY = os.environ.get("BARCHD", os.path.join(os.getcwd(), "barchd"))
if not os.path.exists(BINARY):
    print("SKIP: no barchd at %s" % BINARY)
    sys.exit(scale.SKIPPED)

failures = 0


def check(ok, what):
    global failures
    print("  %-74s %s" % (what, "pass" if ok else "FAIL"), flush=True)
    if not ok:
        failures += 1


def space(name):
    c = redis.Redis(host="127.0.0.1", port=PORT, socket_timeout=None, retry=None,
                    single_connection_client=True)
    c.execute_command("USE", name)
    return c


def answer(f):
    # the reply, or the error as text, so a failure shows what came back
    try:
        return f()
    except redis.ResponseError as e:
        return "error: %s" % e


def ensure_compressed(r, key):
    # Background compression can compress a key between SET and COMPRESS,
    # making COMPRESS return 0 (TODO 954). Confirm via DECOMPRESS + COMPRESS.
    if r.execute_command("COMPRESS", key) == 1:
        return True
    if r.execute_command("DECOMPRESS", key) != 1:
        return False
    r.execute_command("COMPRESS", key)
    return True


def compressed(r, value):
    # the value under a fresh key, compressed, or False if COMPRESS refused it
    key = "probe"
    r.set(key, value)
    done = ensure_compressed(r, key)
    r.delete(key)
    return done


def main():
    text = b" ".join(b"order %d for customer c%d: %d widgets, depot %d"
                     % (i, i * 7 % 101, i % 13, i % 9) for i in range(200))
    with tempfile.TemporaryDirectory() as cwd, open(os.path.join(cwd, "server.log"), "wb") as log:
        proc = subprocess.Popen([BINARY, "--bind", "127.0.0.1", "--port", str(PORT), "--dir", cwd,
                                 "--no-save-on-exit"], cwd=cwd, stdout=log, stderr=log,
                                env=scale.barch_child_env())
        try:
            scale.wait_for_port(PORT, proc=proc)
            r = space("")
            r.config_set("compression", "zstd")
            r.config_set("min_compressed_size", "1")
            # COMPRESS answers 0 while the dictionary trains, so train it first
            for i in range(300):
                r.execute_command("TRAIN", " ".join(
                    "order %d for customer c%d: %d widgets, depot %d"
                    % (i * 40 + j, (i * 40 + j) * 7 % 101, j % 13, j % 9) for j in range(40)))
            check(r.execute_command("TRAIN") == 0, "the dictionary is trained")

            # compressed values into a space with no dictionary of its own
            r.set("moved", text)
            r.set("copied", text)
            check(ensure_compressed(r, "moved") and ensure_compressed(r, "copied"),
                  "both values compressed")
            check(r.execute_command("MOVE", "moved", 1) == 1, "MOVE into db1")
            check(r.execute_command("COPY", "copied", "copied", "DB", 1) == 1, "COPY DB into db1")
            db1 = space("db1")
            got = answer(lambda: db1.get("moved"))
            check(got == text, "a moved compressed value reads as written (%r)" % got[:24])
            got = answer(lambda: db1.get("copied"))
            check(got == text, "a copied compressed value reads as written (%r)" % got[:24])
            check(r.get("copied") == text, "the copy's source still reads as written")

            # ordered into unordered, and back
            for name, ordered in (("db2", False), ("db3", True)):
                s = space(name)
                s.execute_command("KSOPTIONS", "SET", "ORDERED" if ordered else "UNORDERED")
            unordered = space("db2")
            unordered.set("from_unordered", b"u")
            unordered.set("copy_unordered", b"u")
            r.set("to_unordered", b"o")
            r.set("copy_ordered", b"o")
            check(r.execute_command("MOVE", "to_unordered", 2) == 1, "MOVE ordered into unordered")
            check(r.execute_command("COPY", "copy_ordered", "copy_ordered", "DB", 2) == 1,
                  "COPY DB ordered into unordered")
            check(unordered.get("to_unordered") == b"o", "GET finds a key moved into unordered")
            check(unordered.get("copy_ordered") == b"o", "GET finds a key copied into unordered")
            check(unordered.exists("to_unordered", "copy_ordered") == 2,
                  "EXISTS finds both in unordered")
            check(unordered.execute_command("MOVE", "from_unordered", 3) == 1,
                  "MOVE unordered into ordered")
            check(unordered.execute_command("COPY", "copy_unordered", "copy_unordered", "DB", 3) == 1,
                  "COPY DB unordered into ordered")
            ordered = space("db3")
            check(ordered.get("from_unordered") == b"u", "GET finds a key moved into ordered")
            check(ordered.get("copy_unordered") == b"u", "GET finds a key copied into ordered")
            keys = sorted(ordered.keys("*"))
            check(keys == [b"copy_unordered", b"from_unordered"],
                  "KEYS lists both in ordered (%s)" % keys)
            check(answer(lambda: ordered.delete("from_unordered")) == 1,
                  "DEL removes a key moved into ordered")
            check(ordered.get("from_unordered") is None, "and it stays gone")

            # numbers that zstd makes smaller
            whole = b"0" * 120 + b"41"
            real = b"1." + b"0" * 120
            check(compressed(r, whole) and compressed(r, real), "long numbers compress")
            r.set("n", whole)
            r.set("f", real)
            r.execute_command("COMPRESS", "n")
            r.execute_command("COMPRESS", "f")
            got = answer(lambda: r.incr("n"))
            check(got == 42, "INCR on a compressed number (%s)" % got)
            got = answer(lambda: r.incrbyfloat("f", 1.5))
            check(got == 2.5, "INCRBYFLOAT on a compressed number (%s)" % got)

            check(proc.poll() is None, "the server is still running")
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=60)
            except subprocess.TimeoutExpired:
                scale.stop_hung(proc, 15, 30, log=log.name)
    print("%d failures" % failures)
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
