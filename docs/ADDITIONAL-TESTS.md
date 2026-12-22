# Finding more bugs

This page lists the ways BARCH tests look for bugs, and the ways it could add.
Use it to pick the next kind of test to build. Each new kind has a TODO number
where the work is tracked.

## What runs now

| Kind | Where | What it finds |
|---|---|---|
| Sanitizers | the ASan+UBSan and TSan jobs, and the cluster ASan+UBSan and TSan jobs | memory errors, undefined behavior, data races |
| Coverage | the coverage job, `docs/COVERAGE.md` | code no test runs |
| Fuzzing | the fuzz job (clang libFuzzer), `test/fuzz/` | crashes and wrong results in the RESP parser and replies, AOF records, glob, the queue file, transaction locks, and the tree against an oracle |
| Differential testing | `test/valkey_diff_fuzz.py`, `test/valkeytrans/differential.py` | replies that differ from Valkey for the same commands |
| Torn writes | `test/torn_write_fuzz.py` | a single node that loses or corrupts data after SIGKILL and damaged AOF or shard files |
| Faults and history checks | the soak job, `soak_testing/` | lost or stale writes while `nemesis.py` kills, pauses, isolates, delays and partitions nodes. Elle checks the histories |
| Antithesis | the Antithesis job, run by hand or on a `v*` tag | interleavings and faults that Antithesis searches for |
| Mutation testing | planned, `docs/MUTATION-TESTING.md` (TODO 1137) | lines that no test checks |

## What to add

In order of value for the bugs CI has found so far.

### 1. Test points (TODO 1147)

Races between two threads show up in CI only when a slow build widens the
window. TestClusterTxSplit failed that way under TSan (DONE 1091).

`docs/TEST-POINTS.md` describes the mechanism. A test names a point and arms
it with a file. barchd then stops there until the test lets it go, or exits
there as in a power cut. The first point is `handoff_applied`. Its crash case
found a second bug on its first run (TODO 1149).

Next:

- Add points wherever one thread updates state that another thread checks.
- Move the older one-off hooks onto points: the `BARCH_TEST_*_HOLD_FILE` latches
  and the `*_PAUSE_MS` and `*_DELAY_MS` sleeps.
- A sweep that runs the cluster tests with each point held or crashed once.

### 2. Clang thread-safety analysis (TODO 1148)

Clang's `-Wthread-safety` checks, at compile time, that code holds the right
lock. Mark a field `BARCH_GUARDED_BY(its_mutex)`, and any access without the
mutex is an error. DONE 1091 was two fields meant to change together under one
lock.

`src/thread_safety.h` has the macros and annotated lock types:
`barch::mutex`, `barch::shared_mutex`, `barch::lock_guard`,
`barch::unique_lock` and `barch::shared_lock`. Under GCC the macros are empty
and the types wrap the std ones. The std scoped locks carry no annotations, so
use these with an annotated mutex.

Run the check with `ci/thread_safety.sh <build dir>`, given a tree configured
with `-G "Unix Makefiles"` and `-DBARCH_CLUSTER=ON`. It needs clang. It parses
every `.cpp` file that includes `thread_safety.h`, directly or through another
header. That is 81 files, about 35 seconds on 16 cores. Set `JOBS` to use
fewer. The Thread safety workflow runs it on each push.

The analysis can't see into a condition variable's predicate. A predicate
that reads a guarded field gets a warning. Write the wait as a loop instead:

    while (!stopping && !sync_wanted)
        sync_cv.wait(l.std_lock());

A lambda that runs with a lock held, such as a callback handed to a walk,
says so:

    file->for_each([&](const uint8_t* d, uint32_t n) BARCH_REQUIRES(mut) { ... });

State kept in a function-local static can't be marked. Mark the function that
returns it instead:

    std::vector<...>& listed() BARCH_REQUIRES(listed_lock()) { ... }

A constructor fills fields before any other thread can see them. The analysis
doesn't check constructors, but a lambda or a helper called from one is
checked. Take the lock in the constructor rather than opt out.

clang 18 can't follow a scoped lock passed by reference into a function that
lets it go and takes it back. Two functions do that: `aof::log::sync_locked`
and `resp_session::stream_wait`. Their bodies opt out with
`BARCH_NO_THREAD_SAFETY_ANALYSIS`, and keep `BARCH_REQUIRES`, so callers are
still checked.

What's annotated: every mutex in `src/` that guards named state. That covers
the cluster runtime, the Raft log and groups, transactions (status, locks,
versions, commit gate, shard claims), the change log, the message queue and
queue service, shard flights and the Raft write gate, dictionaries,
replication, function sync, HTTP, the RPC server's sessions and publisher,
the foreign drivers and pools, the Luau scheduler, wasm, and the Python API.

Left as they are:

- Recursive mutexes (`configuration`, the space registry, the HTTP
  websocket hub, `srv_get`). clang 18 can't model taking one twice.
- Locks that only keep two threads out of the same code and guard no fields:
  `sending`, `socket_write_mutex`, `get_dc_mut`, `runtime_lock`, `log_mutex`,
  `copy_mutex`, `save_load_mutex`, and the function-local statics that
  serialise one function.
- Locks over atomics only, for a condition variable: `wake_mu`, `stop_mu`,
  `save_view_mut`, `post_mu`.
- The lock types themselves: `debuggable_server_lock.h`, `shared_mutex.cpp`,
  the shard latch and the commit gate. The commit gate's own state is
  annotated; making the gate a capability would let the analysis check its
  holders too.
- Locals (`vklock`, `first_mut`): an attribute can't go on a local.
- `circular_queue.h`, which nothing includes.

### 3. Crash points in the cluster (TODO 1152)

`test/torn_write_fuzz.py` covers one node's files. The soak job kills cluster
nodes at random times. `test/clustercrashtest.py` kills barchd at a named place
instead: in a log append, a compaction, a log rewrite, a snapshot taken or
installed, a split or a JOIN. Then it restarts the node and checks that every
acknowledged write reads back and the three copies match.

It uses the test points from item 1. `docs/TEST-POINTS.md` lists them. Give it
point names to run only those cases.

Its first runs found five bugs. DONE 1097 has them. Two lost acknowledged
writes with no crash needed.

Next:

- A filesystem that drops unsynced writes, for power loss. A test point's crash
  leaves the page cache, so a missing sync doesn't show. LazyFS is one.
- Crash points in a rebuild and in a transaction across groups.

### 4. More fuzz targets (TODO 1153)

The fuzz job runs six more targets. Each takes bytes that come from the network, a
disk or a user:

| Target | What it reads |
|---|---|
| `fuzz_raft_message` | bytes on a Raft group's port, and what a peer answers. A real group listens |
| `fuzz_group_file` | a group's file, raw or with every checksum right |
| `fuzz_raft_entry` | a batch, a command, a hand-off line, a snapshot's batches, a transaction's reads |
| `fuzz_function_meta` | a Luau header, a WASM module's sections, a declared transport |
| `fuzz_luau_source` | Luau source, compiled, loaded and run with a cap on memory and time |
| `fuzz_wasm_module` | a WASM module, loaded and called with a cap on memory and instructions |

A crash isn't the only failure. `fuzz_raft_message` stops if an unsigned message
changes the group or an unsigned answer is taken. `fuzz_group_file` stops if a file
reads differently the second time.

They found eight bugs. DONE 1098 has them. Four were in NuRaft. Three of those
needed no secret, only a way to reach a Raft port or to answer in a member's place.

Next:

- Signed messages. Only a member can send one, so NuRaft trusts what it says. A
  target that signs its input would show what a broken member can do to the others.
- barch's own WASM imports. `fuzz_wasm_module` skips a module that imports any.
- Memory a stranger can hold. A Raft port reads up to 1GB before it checks a
  signature.

### 5. A full mutation run

`docs/MUTATION-TESTING.md` describes the tool. Run it over `src/cluster/`
first. Each mutant that survives marks a check no cluster test makes.
