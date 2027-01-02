# Running barch under Antithesis

Antithesis runs a barch Raft cluster in a deterministic hypervisor. It injects
faults: network partitions, delays, node kills and pauses, and clock jitter.
Drivers write to the cluster while it does. Checks assert that no acknowledged
write is lost and that the members agree. A failure replays exactly.

This directory holds the images, the topology and the test template. See TODO 1057.

The same directory runs the local soak (`soak.sh`, `.github/workflows/soak.yml`). It
needs no Antithesis account. The Antithesis run (`launch.sh`,
`.github/workflows/antithesis.yml`) is dormant: it starts only on a v* tag or by hand,
and stops without the ANTITHESIS_TENANT secret. The folder was `antithesis/` until
TODO 1068.

## What runs

| Container | Image | Does |
|---|---|---|
| `n1`, `n2`, `n3` | `barch-antithesis-node` | The cluster's voters. Each runs barchd on port 14000 with `raft_port` 15100. |
| `n4` | `barch-antithesis-node` | A spare. The membership driver adds it and removes it. |
| `workload` | `barch-antithesis-workload` | Forms the cluster, then runs the drivers. |

At start, the workload's `setup.py` runs `CLUSTER INIT` on n1 and joins n2 and n3.
It applies a seed-driven profile from `SOAK_SEED` (`raft_snapshot_entries`,
`compression` with trained dictionaries, `active_defrag`, and `kv` storage mode:
`ordered`, `unordered`, or `range`), turns on Raft for `kv`, `reads`, `locks`,
`lists`, `tx`, `structs`, and `queues`, seeds the `tx` accounts, and installs
the `SOAK_TAKE` queue handler. Then it signals `setup_complete`. Antithesis
starts faults after that.

## The test template

The scripts are in `test/v1/barch/`. Antithesis runs them by their name prefix.

| Script | Checks |
|---|---|
| `parallel_driver_kv` | An acknowledged SET reads back. INCR moves its counter by one per acknowledged INCR, plus at most one for each INCR with an unknown outcome. |
| `parallel_driver_reads` | A follower read after `CLUSTER AFTER <index>` returns the write at that index, or is redirected. |
| `parallel_driver_locks` | A renewed lock gets a higher token. Every grant goes in the ledger. |
| `parallel_driver_lists` | Appends unique values to four shared lists with RPUSH and reads them whole with LRANGE, on the leader. Every operation goes in the history. |
| `parallel_driver_tx` | Runs concurrent 2- and 3-account cross-group `BEGINTX` / `COMMITTX` balance transfers and range walks in `tx`. |
| `parallel_driver_structs` | Runs `MSET`/`MGET`, `HSET`/`HINCRBY`/`HDEL`, `ZADD`/`ZSCORE`/`ZRANGE`/`ZREM`, and `DEL` + short-TTL churn in `structs`. |
| `parallel_driver_queue` | Pushes messages to the replicated `soakq` queue in `queues` and checks `QUEUE STATUS`. |
| `singleton_driver_split` | Splits `tx` via `CLUSTER SPLIT` (up to 4 groups) while transfers and faults run. |
| `singleton_driver_membership` | Adds n4 if it's out, removes it if it's in. In `soak.sh`, removed `n4` Raft state is wiped between rounds so membership churn repeats every round. |
| `anytime_leader_check` | No two nodes lead one group in one term. |
| `eventually_converge` | After faults stop: waits for `soakq` to drain, then checks that every group of every space settles on one leader and applied index, members agree on the digest, no acknowledged write is lost, KV and hash counters stay in range, sorted-set scores match, every queued message was delivered, no two lock grants share a token, and `tx` balances conserve their sum. |
| `eventually_linearizable` | After faults stop: reads each list once more, then checks every list history with `lib/listcheck.py`. |
| `finally_digest` | The same checks as `eventually_converge`, at the end. |

Drivers record each write in a ledger under `/ledger` in the workload container.
They record an intent before they send a write and an acknowledgement after.
The checks read every driver's ledger.

## The linearizability check

The ledger checks see what a healed cluster holds. They can't see a read
that returned an old list while a newer one was committed, or an append
that was acknowledged and then overwritten. The list driver records a
history for that (TODO 1065). Each operation writes two lines under
`/history`: one before it's sent and one after, with the time from the
container's monotonic clock and the result. The result is `ok`, `fail` (it
certainly didn't happen) or `info` (it may have).

`lib/listcheck.py` checks the history the way Elle's list-append checker
does, for single operations on one list. Each value is unique and each read
returns the whole list, so the reads fix the order of the appends. The check
finds that order, then tries to give each operation a point inside its own
start and end, in that order. It needs no search, so a long history checks in
well under a second. It reports:

- a stale read: a read missed an append that ended before it began
- a lost append: no read saw an acknowledged append, including the final one
- two reads that disagree on the order, or a value seen twice
- a read of a value nobody appended, or whose append failed
- an append placed before one that ended before it began

The line after an operation also lists, as `why`, every error its call met,
retried ones too (TODO 1067). The check ignores them. The summary counts the
operations that met a TRYAGAIN, and the reads refused because they waited on
a write that may not commit (DONE 1012). That refusal has its own words, and
it's also a `sometimes` assertion. redis-py drops the word TRYAGAIN from the
error, so `Cluster.call` puts it back before it decides to retry.

`lib/listcheck_selftest.py` runs it on planted bad histories, then on 3000
random small ones, where a brute-force search must give the same answer.
`soak.sh` runs the self-test first.

The check also writes `/history/lists.edn`, in the EDN form that
`elle-cli`'s list-append model reads, for a cross-check with Jepsen's own
tool. `elle.sh` runs that check (TODO 1070). It writes the EDN again on
the host, then runs elle-cli's list-append model, strict-serializable:

    ELLE=<elle-cli jar> soak_testing/elle.sh <OUT>/history <OUT>/elle

soak.sh runs it after the last round when ELLE is set, and fails unless Elle
says valid. The soak workflow sets ELLE: it fetches elle-cli 0.1.11 and checks
its sha256. Locally, without ELLE, Elle is skipped. EDN written before TODO
1069 merged each round's keys into one and gives false anomalies; elle.sh
never reads it.

A failed check is an Antithesis `always` assertion. Outside Antithesis, the
script prints `FAIL` and exits 1.

## Assertions

The Python drivers use the `antithesis` package. The checks above are
`always` assertions. `sometimes` and `reachable` assertions mark what a run
should reach: a NOTLEADER redirect, an UNKNOWN outcome, a lost connection
mid-write, a follower read, a lock renewal and a lock refusal, and n4 joining
and leaving under load.

barchd has assertions too, in `src/cluster/`, through
`src/antithesis_hooks.h`. A normal build compiles them to nothing. With
`SDK=1` they use the C++ SDK, v0.5.1, which the build fetches and checks by
hash.

| Assertion | Where |
|---|---|
| `always`: Raft applies entries in increasing order | `machine::commit` |
| `reachable`: a node became leader of a group | the `BecomeLeader` event |
| `reachable`: a member installed a snapshot | `machine::apply_snapshot` |
| `unreachable`: a member could not apply or run a committed entry (four kinds) | `machine::commit` |
| `unreachable`: a committed entry has a version this build can't read | `machine::commit` |
| `unreachable`: a snapshot was applied that was never copied | `machine::apply_snapshot` |
| `unreachable`: Raft stopped the process | `system_exit` in `raft_group.cpp` |
| `unreachable`: the log store stopped the process | `die` in `group_store.cpp` |

`CLUSTER SPLIT` runs in `singleton_driver_split` against the `tx` space while `parallel_driver_tx` runs transfers.

With `SDK=1`, `run-local.sh` sets `ANTITHESIS_SDK_LOCAL_OUTPUT` on the nodes.
At the end, `sdk-report.py` lists the assertions that were hit and fails the
run if an `always` failed or an `unreachable` was reached.

## Run it locally

```bash
soak_testing/run-local.sh
```

This builds both images and starts the five containers on their own Docker
network. It runs the template once with no faults, restarts n2, and checks
convergence again. Then it removes everything. Set `KEEP=1` to leave the
containers up.

The build downloads the base image, packages and barch's pinned dependencies,
including NuRaft and Crow from the tjizep forks. It all happens inside the
container and never touches the build trees in the checkout. Configure also
builds Valkey for the tests, because `TEST_OD` can't be turned off.

The script doesn't need `docker compose` or `buildx`. It copies the sources the
build reads into a temporary directory and builds from there.

## Soak under faults

Antithesis is paid. `soak.sh` gives a cheaper check on free hardware: the
same nodes and drivers, with faults from `nemesis.py` (TODO 1062).

```bash
SEED=42 ROUNDS=3 soak_testing/soak.sh
```

Each round runs the drivers while the nemesis picks a fault and a node, holds
the fault for 1 to 8 seconds, heals it, and waits up to 4 seconds. The faults:

| Fault | What it does | Heal |
|---|---|---|
| `kill` | `docker kill -s KILL` on a random voter | `docker start`; the node keeps `/data` |
| `kill-leader` | `docker kill -s KILL` on a current Raft leader | `docker start`; the node keeps `/data` |
| `pause` | `docker pause` | `docker unpause` |
| `isolate` | iptables drops traffic to and from the other nodes | flush the rules |
| `delay` | tc netem, 300 ms +-150 ms | remove the qdisc |
| `loss` | tc netem, 20% packet loss | remove the qdisc |
| `reorder` | tc netem, 100 ms +-50 ms with 25% packet reorder | remove the qdisc |

iptables and tc run in the `barch-at-nemesis` image inside the node's network
namespace. The nodes get no extra capabilities. Clocks are not skewed, because
containers share the host's clock.

A round lasts until the nemesis has done `FAULTS_PER_ROUND` faults (4 by
default) and healed every node. The list drivers run until then, so every
round sees the same number of faults on a fast machine as on a slow one
(TODO 1071). Then `eventually_converge`, `eventually_linearizable` and `finally_digest` run on
the healed cluster. The
nodes run with the SDK, so a broken `always` or a reached `unreachable` in
barchd fails the run through `sdk-report.py`. Nothing is judged by time.

The seed fixes the faults: which, where, how long and the gaps. Round `r`
uses `SEED+r`. A failed run prints its seed and keeps the node logs and
`nemesis.log` in `OUT`, with the list histories in `OUT/history`. Running again with that seed replays the same faults.
It does not replay barchd's thread schedule, so a rare failure may need
several tries.

Settings: `ROUNDS`, `SEED`, `FAULTS` (a comma list), `BUILD=1` to rebuild the
images, `SDK=0` for nodes without the SDK, `OUT`, `KEEP=1`, and
`FAULTS_PER_ROUND`. A node image
with the SDK comes from `COMPILER=clang SDK=1 BUILD=1`.

`.github/workflows/soak.yml` runs it on GitHub's free runners: 3 rounds
Monday to Friday at 02:00 UTC, 10 rounds on Saturday, or by hand with any
rounds, seed and faults. The logs are kept as a workflow artifact.

## Build arguments

`Dockerfile.barchd` takes four build arguments:

| Argument | Default | Does |
|---|---|---|
| `COMPILER` | `gcc` | `gcc` or `clang`. Clang means clang-20. Clang 18 crashes on NumKong. |
| `MARCH` | `x86-64-v2` | Passed as `BARCH_MARCH`. The CMake default is `native`, which can fail with SIGILL on another host. |
| `SDK` | `0` | `1` builds in the assertions in barchd. It forces clang. |
| `INSTRUMENT` | `0` | `1` adds Antithesis coverage. It sets `SDK=1`. |

barch builds with clang-20 since TODO 1058. `run-local.sh` takes the same
names from the environment, e.g. `SDK=1 soak_testing/run-local.sh`.

The image also has gcc for liburing. Its configure runs `--cc=gcc`, so
liburing is never instrumented.

## Build for Antithesis

Build with coverage instrumentation:

```bash
docker build -f soak_testing/Dockerfile.barchd --build-arg INSTRUMENT=1 -t barch-antithesis-node .
```

```bash
docker build -f soak_testing/Dockerfile.workload -t barch-antithesis-workload soak_testing
```

```bash
docker build -f soak_testing/Dockerfile.config -t barch-antithesis-config soak_testing
```

The first command needs BuildKit, which reads `Dockerfile.barchd.dockerignore`.
Without BuildKit, use the staged directory from `run-local.sh`.

The build compiles with `-fsanitize-coverage=trace-pc-guard,pc-table` and
links with `--build-id`. The SDK's `antithesis_instrumentation.h` defines the
coverage callbacks. The build compiles it once, without coverage, and links
the object into every executable. CMake's compiler check links a test program,
so the callbacks can't live in a barch source file. At start
they load `/usr/lib/libvoidstar.so` if it's there, and do nothing if it isn't.
Nothing links `libvoidstar.so`. The build fails if barchd lacks
`antithesis_load_libvoidstar`.

The build also passes `-fno-sanitize-link-runtime`. Without it, clang links
its UBSan runtime, which isn't installed and has weak default callbacks.

If `soak_testing/libvoidstar.so` exists, the image gets it at `/usr/lib`. That's
for a check outside Antithesis. This path was checked with a stand-in that
counts calls. It hasn't run with the real library.

Push the three images to the Antithesis registry. The config image holds only
`docker-compose.yaml`. Debug symbols for barchd are in `/symbols`.
`launch.sh`, below, does all of this.

## Schedule

`.github/workflows/antithesis.yml` starts the runs, by hand or on a pushed
`v*` tag. It has no timer; the scheduled runs are the soak above. It calls
`launch.sh`,
which builds the instrumented node image and the workload image, tags them
with the commit, pushes them to `registry.<tenant>.antithesis.com` and starts
the run with `snouty launch`. The config is `docker-compose.yaml` with the
registry names filled in.

| Run | When | Length | Membership driver | Property history |
|---|---|---|---|---|
| `nightly` | by hand | 3 h | off | `main-nightly` |
| `weekly` | by hand | 12 h | on | `main-weekly` |
| `release` | a pushed `v*` tag, or by hand | 6 h | off | `release` |
| `request` | by hand, on any branch | 1 h | off | none |

A run by hand is "Run workflow" on the Antithesis workflow in GitHub. Pick the
branch and the kind. The length and the membership driver can be changed
there too. From a shell:

```bash
KIND=request DURATION=30m soak_testing/launch.sh
```

```bash
KIND=weekly DRY_RUN=1 BUILD=0 soak_testing/launch.sh
```

`DRY_RUN=1` prints the push and launch commands and the config, and runs
neither. The script's header lists the other settings.

The membership driver runs only weekly. At `MEMBERSHIP=0` it exits at once.
It adds n4, then removes it. A removed node keeps its cluster state and
refuses a later `CLUSTER JOIN` with "already in a cluster". So each weekly run
adds n4 once and removes it once, and the refused JOINs after that are
allowed. A removed node still lists its groups in `CLUSTER INFO`, so the
checks count n4 only while the cluster space holds its `node:<id>` record.

### Before the first run

These are the account owner's to set up. None of it is in the repository.

1. An Antithesis tenant, with the tenant registry turned on.
2. Repository secrets `ANTITHESIS_TENANT` and `ANTITHESIS_API_KEY`. The API
   key also logs in to the registry, as user `antithesis`.
3. Optional: secret `ANTITHESIS_GITHUB_TOKEN`, a token that can write commit
   statuses. snouty posts the result on the commit.
4. Optional: repository variable `ANTITHESIS_RECIPIENTS`, where reports are
   mailed.

Without `ANTITHESIS_TENANT` the workflow prints a notice and stops.

### A release

Run the `release` kind by hand on the candidate commit before tagging. Tag
only when its report is clean. The tag push starts another `release` run on
the tagged commit. A release whose report has a new failure isn't published
until that failure has a TODO entry and a decision.

### A report

Antithesis mails a report link after each run. It also shows on the tenant's
page. For each property that failed and has no TODO entry yet:

1. Open a TODO entry. Give the property's name, the run kind, the commit, and
   the report link.
2. Save the replay's logs. A replay can rerun the failure exactly. Name its
   moment in the entry.
3. Find the cause. Add a test that fails on the old code, as for any bug.
4. Close the entry into DONE.md as usual.

A property that failed before and has an entry gets a line in that entry, not
a new one.

### Not checked yet

- No run has started. There is no tenant yet.
- The flags are from the snouty docs and changelog, read 09-12-2026, not from
  `snouty launch --help`. `--duration` is marked deprecated there, in favour
  of `--max-compute-hours`. The docs don't say whether that is wall-clock time.
  If the warning turns into an error, change the one line in `launch.sh`.
- The instrumented build has not run on a GitHub runner. The job has 180
  minutes and the runner's disk.

## Checked against the docs

On 09-12-2026, against Antithesis's documentation: the coverage flags and the
header method above, the template path `/opt/antithesis/test/v1/<name>/` and
its prefixes, the Python SDK modules `antithesis.assertions`,
`antithesis.lifecycle` and `antithesis.random`, and the C++ SDK macros.

The C++ docs list an LLVM bug (107642) in clang 17 to 20 that can break
instrumented builds. clang-20 built and ran here. If Antithesis reports broken
coverage, try clang 16 or link-time instrumentation with `-flto=thin`.
