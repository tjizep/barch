import sys
import scale
import redis
import barch

# barch writes its shards to the cwd, so work somewhere of our own
scale.workdir()

# The Luau states count against max_memory - TODO 1021.
#
# Refusing writes went by the data and the connection buffers alone. A script could
# build a table as big as it liked, INFO showed it as used_memory_luau, and with
# max_memory set just above the data a SET still went through.
#
# Checked here, with no eviction policy so the limit shows up as refused writes:
#   1. INFO has maxmemory_used and maxmemory_closeness, and the used figure takes in
#      used_memory_luau
#   2. a function keeps a big table between calls, the limit goes on just above the
#      data, and a SET is refused for memory
#   3. with the limit raised by the Luau bytes alone, the same SET goes through
#   4. the zstd, wasm, raft log and malloc figures are there. malloc is above 0
#      except on Windows, where it is always 0.

PORT = scale.port(default=14310)
HEADROOM = 1 << 20                  # max_memory = data + connection buffers + this
HELD = 8 << 20                      # what the function keeps, well past the headroom

print("start luau memory limit test")
barch.start("0.0.0.0", PORT)
barch.ping("127.0.0.1", PORT)
try:
    r = redis.Redis(host="127.0.0.1", port=PORT, db=0, protocol=2, socket_timeout=None)
    r.execute_command("CLEARALL")
    r.flushdb()
    r.execute_command("CONFIG", "SET", "eviction_policy", "none")
    r.mset({f"k{i}": "v" * 64 for i in range(1000)})

    # --- 1. the fields -------------------------------------------------------------
    m = r.info("memory")
    for field in ("maxmemory_used", "maxmemory_closeness", "used_memory_malloc",
                  "used_memory_malloc_uncounted", "used_memory_zstd", "used_memory_wasm",
                  "used_memory_raft_log"):
        assert field in m, f"INFO MEMORY has no {field}"
    # the malloc figure comes from glibc's mallinfo2. Windows has no glibc, so it is 0
    # there - TODO 1022.
    if sys.platform != "win32":
        assert m["used_memory_malloc"] > 0, m["used_memory_malloc"]

    # --- 2. a table the state keeps ------------------------------------------------
    # the chunk's local outlives a call: the session keeps the compiled function
    assert r.execute_command("SETF", "hoard", f"""
        local held = {{}}
        function call(n)
            n = tonumber(n)
            held = {{}}
            for i = 1, n do held[i] = string.rep("x", 1024) .. i end
            return #held
        end
    """) == b"OK"
    assert r.execute_command("hoard", str(HELD // 1024)) == HELD // 1024
    m = r.info("memory")
    luau = m["used_memory_luau"]
    used = m["maxmemory_used"]
    assert luau >= HELD, f"used_memory_luau is {luau}, the table alone is {HELD}"
    assert used >= luau, f"maxmemory_used {used} leaves out used_memory_luau {luau}"

    # the limit sits above everything but the table
    limit = used - luau + HEADROOM
    r.execute_command("CONFIG", "SET", "max_memory_bytes", str(limit))
    closeness = float(r.info("memory")["maxmemory_closeness"])
    assert closeness > 1.0, f"maxmemory_closeness {closeness} with {used} of {limit}"
    try:
        r.set("after", "x" * 100)
        refused = None
    except redis.exceptions.ResponseError as e:
        refused = str(e)
    assert refused is not None, (
        f"a SET went through with {luau} bytes in Luau and max_memory at {limit} - "
        f"the Luau states aren't counted")
    assert "memory" in refused, f"the SET was refused, but for {refused!r}"
    print(f"SET refused at closeness {closeness}: {refused}")

    # --- 3. room for the table, and nothing else -----------------------------------
    r.execute_command("CONFIG", "SET", "max_memory_bytes", str(limit + luau))
    m = r.info("memory")
    assert r.set("after", "x" * 100) is True, (
        f"a SET was still refused with max_memory at {limit + luau}, "
        f"{m['maxmemory_used']} used")
    print(f"room for the table: closeness {m['maxmemory_closeness']}")

    # --- 4. the rest ---------------------------------------------------------------
    print("malloc", m["used_memory_malloc"], "uncounted", m["used_memory_malloc_uncounted"],
          "zstd", m["used_memory_zstd"], "wasm", m["used_memory_wasm"],
          "raft log", m["used_memory_raft_log"])
    r.close()
finally:
    barch.stop()
print("complete luau memory limit test")
