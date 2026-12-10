# BARCH Test Plan

TODO 1072. This document lists what the repo already tests, what is missing, and
the order to close those gaps.

## Current Coverage

- **Unit and integration tests (`test/`):** Over 400 C++, Python, and Lua tests
  run on Ubuntu 22.04, Ubuntu 24.04, Fedora, Arch, and Windows.
  `ubuntu24-coverage.yml` tracks line coverage.
- **Address and thread sanitizers (`ubuntu24-asan.yml`, `ubuntu24-tsan.yml`):**
  Both run the `short` test label with `BARCH_COMPRESSION=zstd` and
  `BARCH_USE_AFTER_FREE_CHECK=on`.
- **Cluster tests (`ubuntu24-cluster.yml`):** Runs `ctest -L cluster` both
  uninstrumented and under TSan.
- **Cluster soak and Elle (`soak_testing/`, `soak.yml`):** Runs a four-node
  Raft cluster in Docker nightly (3 rounds) and weekly (10 rounds). `nemesis.py`
  injects `kill`, `pause`, `isolate`, `delay`, and `loss`. Drivers exercise
  `kv`, `reads` (`CLUSTER AFTER`), `locks`, `lists`, and (weekly) `membership`.
  Checks run `anytime_leader_check`, `eventually_converge`, `lib/listcheck.py`,
  Jepsen `elle-cli` (`list-append`, strict-serializable), and
  `src/antithesis_hooks.h` invariants.
- **Antithesis (`antithesis.yml`):** Wired for deterministic hypervisor runs on
  `v*` tags or manual dispatch.

## Gaps

1. **Undefined behavior:** `CMakeLists.txt` accepts `SANITIZE=thread` and
   `SANITIZE=address`, not `undefined` (UBSan). Cluster tests run under TSan
   only, not ASan or UBSan.
2. **Malformed inputs:** No coverage-guided fuzzers target wire parsers, HTTP
   and WebSocket framing, on-disk formats, or decompression.
3. **Stateful randomized testing:** ART node transitions, prefix compression,
   range-shard splits and merges, eviction with compression, and transactions
   are tested with fixed scripts rather than randomized operation streams
   checked against a reference model.
4. **Multi-key transaction isolation under Elle:** `soak_testing/` checks
   single-operation `RPUSH` and `LRANGE` linearizability on Raft. It does not
   run multi-key `BEGINTX`/`COMMITTX` transactions through Elle.
5. **Harder cluster faults:** `nemesis.py` runs one fault at a time and isolates
   one node at a time. It does not inject 2-vs-2 splits, asymmetric partitions,
   overlapping faults, clock skew, or disk faults.
6. **Systematic crash recovery and protocol parity:** Targeted crash tests exist
   (`test/aoftorntest.py`, `test/queuecrashtest.py`), but there is no systematic
   torn-write fuzzer and no automated differential test against `valkey-server`.

---

## Phase 1: Undefined Behavior Sanitizer (UBSan)

Goal: catch misaligned loads, signed integer overflow, bad shifts, and null
dereferences in the existing test suite.

1. Extend `SANITIZE` in `CMakeLists.txt` to accept `undefined` and
   `address,undefined` (with `UBSAN_OPTIONS=print_stacktrace=1:halt_on_error=1:exitcode=66`
   when failing on findings).
2. Run the `short` set and `ctest -L cluster` under `address,undefined` and fix
   every reported finding.
3. Wire UBSan into `ubuntu24-asan.yml` (switching `SANITIZE=address` to
   `SANITIZE=address,undefined`) and add an ASan+UBSan job to
   `ubuntu24-cluster.yml`.
4. Optional: add a 1-round soak run with an ASan+UBSan `barchd` image.

Exit criteria: `short` and `cluster` test sets pass clean with
`SANITIZE=address,undefined` and `SANITIZE_EXITCODE=66`.

---

## Phase 2: Coverage-Guided Parser and Format Fuzzing (libFuzzer)

Goal: find crashes, out-of-bounds reads, hangs, and UB on arbitrary bytes. Clang
already builds `barch` (DONE 1004), so libFuzzer works with no extra runtime.

1. Add a `FUZZ` CMake option that compiles fuzz targets with Clang and
   `-fsanitize=fuzzer,address,undefined`.
2. Add five focused targets under `test/fuzz/`:
   - **RESP parser (`src/rpc/redis_parser.cpp`, `src/rpc/barch_parser.h`):**
     split fuzz input into random chunk sizes to exercise partial reads,
     pipelining, inline commands, and RESP2/RESP3 framing.
   - **HTTP and WebSocket parser (`src/http_api.cpp`):** headers, chunked
     bodies, upgrade requests, and WebSocket frames.
   - **On-disk readers (`src/aof_record.cpp`, `src/queue_file.cpp`,
     `src/dictionary_compressor.cpp`, `src/stream_backup.cpp`):** truncated and
     corrupted records and compressed blocks.
   - **Glob matcher (`src/glob.cpp`):** differential fuzz against a simple
     reference matcher to catch mismatches and exponential backtracking.
   - **Luau sandbox (`src/rpc/barch_functions.cpp`):** short scripts exercising
     memory limits, coroutine parking, `simdjson`, and `nk` vector calls.
3. Add a scheduled GitHub workflow that runs each target for a fixed time budget
   (for example 60 seconds per target) and saves crash inputs as artifacts.
   Commit minimal regression inputs for every bug found.

Exit criteria: all five targets build and run clean for at least 5 minutes each
locally, and run on a nightly schedule in CI.

---

## Phase 3: Stateful Differential Fuzzing

Goal: catch logic bugs in core data structures and transactions by comparing
`barch` against a simple reference model over randomized operation sequences.

1. **ART and sharded store oracle:** Decode random streams of `SET`, `DEL`,
   `RANGE`, `LOWER_BOUND`, `COUNT`, `EXPIRE`, `DEFRAG`, `SAVE`/`LOAD`, and
   range-shard splits/merges. Check every result against
   `std::map<std::string, std::string>`.
2. **Transaction oracle:** Fuzz interleaved `BEGINTX`, `GET`, `SET`, `RANGE`,
   `SAVEPOINT`, `ROLLBACK`, `COMMITTX`, and range locks against a sequential
   model.
3. Use libFuzzer for coverage guidance or RapidCheck when automatic shrinking of
   failing operation sequences is needed.

Exit criteria: both oracles run clean under ASan+UBSan and reproduce any failure
from a saved seed or input file.

---

## Phase 4: Expand Soak Testing and Elle

Goal: find multi-key isolation bugs and multi-fault Raft recovery bugs in
`soak_testing/`.

1. **Multi-key transaction driver with Elle:** Add a driver that runs multi-key
   `BEGINTX`/`COMMITTX` list-append transactions and checks the history with
   `elle-cli` (`list-append`, strict-serializable). Run it on a single
   high-concurrency node first, then inside the Raft soak.
2. **Harder faults in `soak_testing/nemesis.py`:**
   - 2-vs-2 splits and asymmetric partitions (A talks to B, B talks to C, A and C
     drop each other).
   - Overlapping faults (for example killing one node while another is delayed
     or isolated).
   - Clock skew and jumps in node containers to test Raft leases and TTLs.
   - Slow or full disk faults on `/data` to test `ENOSPC` and partial writes.

Exit criteria: the multi-key transaction driver passes `elle-cli`, and `soak.sh`
passes with the new fault modes enabled.

---

## Phase 5: Crash Consistency and Valkey Differential Testing

Goal: verify persistence across arbitrary crash points and protocol parity with
Valkey.

1. **Torn-write fuzzer:** Run writes, compactions, and snapshots; truncate or
   corrupt AOF logs, sharded save files, queue files, and Raft logs at random
   byte offsets; restart `barchd` and verify recovery to a valid prefix with no
   crash or silent corruption.
2. **Valkey differential test:** Send identical random command streams (`SET`,
   `GET`, `HSET`, `ZADD`, `LPUSH`, `SCAN`, `EXPIRE`, `MULTI`/`EXEC`) to both
   `barchd` and `valkey-server` and compare replies.
3. **Local race replay:** Use `rr --chaos` locally to reproduce and debug
   intermittent concurrency failures found by TSan or soak runs.

Exit criteria: torn-write runs recover cleanly across all four persistence
formats, and Valkey differential runs match on all supported commands.
