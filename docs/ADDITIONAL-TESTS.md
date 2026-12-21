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
header. That is 71 files, about 30 seconds on 16 cores. Set `JOBS` to use
fewer. The Thread safety workflow runs it on each push.

The analysis can't see into a condition variable's predicate. A predicate
that reads a guarded field gets a warning. Write the wait as a loop instead:

    while (!stopping && !sync_wanted)
        sync_cv.wait(l.std_lock());

Annotated so far:

- `src/cluster/cluster.cpp`: the runtime's 14 mutexes.
- `src/cluster/group_store`: one mutex over the file and its state.
- `src/cluster/raft_group`: `ptrs`, the lease, the lease marks, the call
  count and the durable notice.
- `tx_status` in `src/tx_session.h`: every field under `m`.
- `key_space` in `src/key_space.h`: `versions` and `locks` under
  `versions_mu`, and `tx_settle_lock`.

Next: the rest of the mutexes in `src/`.

### 3. Crash points in the cluster

`test/torn_write_fuzz.py` covers one node's files. The soak job kills cluster
nodes at random times. A crash point kills barchd at a named place instead: in
a Raft log append, a snapshot install, or between a split's hand-off and the
new group's start. The test restarts the node and checks that no acknowledged
write is lost and its copy matches the others.

A crash point can reuse the hold points from item 1: stop there, then kill.

A filesystem that drops unsynced writes tests power loss the same way. LazyFS
is one.

### 4. More fuzz targets

These inputs come from the network or disk and have no fuzz target yet:

- Raft messages from peers
- snapshot and group files read at start
- the cluster's control entries, such as `handoff`
- Luau and WASM function input

### 5. A full mutation run

`docs/MUTATION-TESTING.md` describes the tool. Run it over `src/cluster/`
first. Each mutant that survives marks a check no cluster test makes.
