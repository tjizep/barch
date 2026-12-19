# Mutation testing plan

**Status: planned, TODO 1137.** A proof run of 5 mutants has been done. No
full run has been done.

Mutation testing changes one line of barchd, rebuilds, and runs the tests. If
every test still passes, the mutant survives. A survivor marks a line that no
test checks. Each survivor becomes a TODO for a missing test.

## Tool: a small source mutator

Use a home-made source mutator, not Mull.

- The build uses gcc 13 (`/usr/bin/c++`). No clang is installed. Mull is an
  LLVM plugin and needs clang and the Mull package, so you'd have to download
  both. Builds here must run offline.
- Mull compiles every mutant into one binary and runs one test program per
  mutant. Here, ctest runs Python scripts that start barchd. Mull's runner does
  not fit that, so you'd need a custom driver anyway.
- A source mutator works with the existing gcc build and ninja. It needs no new
  toolchain. Its cost is one incremental rebuild per mutant.

The mutator makes these changes, one per mutant:

| Kind | Change |
|---|---|
| arithmetic | `+` to `-`, `*` to `+` |
| boundary | `<` to `<=`, `>` to `>=`, and back |
| relation | `==` to `!=`, and back |
| logic | `&&` to `\|\|`, and back |
| condition | `if (x)` to `if (!(x))` |
| delete | remove one statement that ends in `;` |

Skip comments, string literals, `#` lines, template angle brackets, and lines in
`abort_with`, `log`, or `throw_exception` calls.

## How a mutant runs

Run each mutant inside a bubblewrap overlay of the checkout. Writes land in a
scratch upper directory, so the real tree, its build, and its venv stay
untouched. The network is off.

```bash
bwrap --dev-bind / / \
  --overlay-src /home/test/barch --overlay "$UP" "$WORK" /home/test/barch \
  --unshare-net --chdir /home/test/barch/cmake-build-release sh -c "$CMD"
```

For each mutant:

1. Write the mutated file into the upper directory.
2. Run ninja.
3. Copy `_barch.so` and `barch.py` into `venv/lib/python3.12/site-packages/`.
   `TestBarchInstallPy` can't run offline: pip fetches setuptools for its build
   step, and the venv has no setuptools. The installed `_barch.so` is the same
   file as the built one, so a copy does the same job.
4. Run the short suite with an empty `BARCH_TEST_ROOT`:

   ```bash
   ctest -L short -E '^TestBarchInstallPy$' -FS '.*' -j8 --timeout 120 --stop-on-failure
   ```

   `-FS '.*'` stops ctest from skipping tests that depend on the pip test.
5. Write the original file back to the upper directory. The next mutant's build
   puts the binary back to normal.

   Don't delete the mutated file from the upper directory instead. The real
   file shows through again, but its timestamp is older than the mutant's
   object, so ninja doesn't rebuild and barchd stays the mutant. Writing the
   file gives it a new timestamp, so ninja rebuilds.

Run a baseline first, with no mutant. It must pass in full, or no result
counts.

The proof-run driver, `run_mutants.py`, and the `ov.sh` wrapper are in the
session notes folder under `mutation-proof/`. They are not in the repository.

## Cost

Measured on this machine (16 cores) at commit `dd6b985`:

| Step | Time |
|---|---|
| ninja after a change to `src/shard.cpp` | 24 s (3 objects, 15 links) |
| short suite, 199 tests, `-j8` | 59 to 63 s for a survivor; 36 to 55 s for a kill |
| full suite, 372 tests, `-j8` | 145 s |
| one mutant, end to end | about 60 to 90 s on the short suite, 170 s on the full suite |

That gives about 40 to 60 mutants an hour on the short suite, or about 20 on
the full suite. The proof run did 5 mutants in about 6 minutes.

A header costs more. A change to `src/shard.h` rebuilds 28 objects. A change to
`src/art/art.h` rebuilds 155. `src/art/art.cpp` rebuilds 3, the same as
`src/shard.cpp`. Leave header mutants for later.

`src/shard.cpp` has about 1,200 candidate sites. All of it would take about a
day. So start with a few functions, not whole files.

## Scope

Start with `src/shard.cpp`, in this order:

1. `load_hash` (the proof run started here).
2. `refile_hashed_containers` and the other load paths.
3. The callers of `hash_only` at lines 2273, 2393, 2956 and 3119.

Then `src/art/art.cpp`. `hash_only` and `get_size` live in `src/shard.h`, so
they wait for the header round.

Mutate only lines that the tests reach. A mutant on a line no test runs always
survives, and tells you nothing the coverage report doesn't. To get the line
counts:

1. Build the coverage tree at the same commit as the source:
   `cmake -DCOVERAGE=ON -DTEST_OD=ON -DCMAKE_BUILD_TYPE=Debug`, as in
   `docs/COVERAGE.md`.
2. Run the short suite in it.
3. Read the counts with `gcov --json-format` on the `.gcno` and `.gcda` files.
   `lcov` is not installed here. The `coverage_report` target uses it in CI.

The coverage data in `cmake-build-coverage` is from 21-11-2026. It no longer
matches the source: gcov reports more than 100% of lines run for some
functions. Don't use it. CI builds `coverage.info` for the badge but does not
keep it as an artifact.

## Scoring

- **Killed**: any test fails, crashes, or passes its timeout.
- **Survived**: every test passes.
- **Stillborn**: the mutant does not compile. Drop it.
- **Equivalent**: the mutant can't change behavior. An example is a change to
  a value that no code reads. These have to be found by hand. Mark them in the
  results so the next run skips them.

Each test gets `--timeout 120`, so a hang counts as a kill and doesn't block the
run. Tests with their own `TIMEOUT` property keep it.

Before a survivor becomes a TODO, run it once against the full suite. The
short suite is 199 of 375 tests. A survivor of the full suite is a real gap.

Run the full suite without `--stop-on-failure`, and run a baseline with it.
Compare the failures with the baseline's. In the overlay, exclude the three
pip tests (`TestBarchInstallPy`, `TestInstallRedisPy`,
`TestInstallRequestsPy`). `TestForeignMysql` and `TestForeignPostgres` need a
database on 127.0.0.1, which the unshared network hides. They fail with or
without a mutant, so their failures don't count. `TestForeignPostgres` passed
once in a baseline anyway, so check any new failure by running that test alone
with and without the mutant.

## Output

Write one line per mutant to `results.tsv`:

```text
id  file:line  status  build_s  test_s  change
```

For a kill, also keep the name of the first failing test. For a survivor, the
line becomes a TODO entry: the file and line, the change, and what a test would
have to check to catch it.

The line number must be the changed line. The proof driver reported the first
line of its match, which was one line early for mutant 3.

## Proof run

Five mutants in `barch::shard::load_hash`, short suite only:

| # | Line | Change | Result | Killed by |
|---|---|---|---|---|
| 1 | `src/shard.cpp:4060` | `encountered != h.size()` to `==` | killed | TestTxLocal |
| 2 | `src/shard.cpp:4063` | `h.size() > 0` to `>= 0` | killed | TestTxLocal |
| 3 | `src/shard.cpp:4040` | delete `expiry_seen.store(true, ...)` | survived | |
| 4 | `src/shard.cpp:4034` | delete `tomb_stones.fetch_add(1, ...)` | survived | |
| 5 | `src/shard.cpp:4053` | `!old_hash_layout()` to `old_hash_layout()` | killed | TestOldHashedFields |

Both survivors also survive the full suite (TODO 1138). The only failures
were the two foreign-database tests, which fail without a mutant too. Both are
real gaps.

- Mutant 4: a load does not count its tombstones. A later write that revives a
  hashed tombstone should then throw `invalid tombstone count`
  (`src/shard.cpp:3125`). No test saves a tombstone in an unordered
  space, reloads, and writes that key again.
- Mutant 3: a load does not mark that it has seen an expiring key, so the code
  behind `src/shard.h:833` may skip expiry after a restart. No test
  saves a key with a TTL, reloads, and waits for it to expire.

## Next steps

1. Build a fresh coverage tree and list the reached lines in `src/shard.cpp`.
2. Turn the proof driver into a mutator that finds sites by itself and skips
   unreached lines.
3. Run `load_hash` and the load paths in full, about 50 mutants, in an hour.
4. Both proof-run survivors now have tests: TestTombReload (TODO 1139) and
   TestExpiryReload (TODO 1140). Writing the first found a real bug: a SET over
   a hashed tomb was not taken off the count.
5. Run each new survivor against the full suite and file a TODO for each one
   left.
