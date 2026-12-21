# Test points

A test point is a named place in barchd where a test can stop the server or
kill it. Use one to force a race or a crash at a known moment. Without it, a
test hits that moment only when a slow build happens to widen the window.

Test points are for tests. They do nothing unless the environment names them.

## Switch points on

Set two environment variables when you start barchd:

| Variable | Value |
|---|---|
| `BARCH_TEST_POINTS` | the points to watch, comma separated, for example `handoff_applied` |
| `BARCH_TEST_POINT_DIR` | a directory the test owns. Defaults to barchd's working directory |

Give each node its own directory, so you can arm a point on one node only.

## Arm, wait, release

A watched point does nothing until the test creates a file for it in the
directory. You can create and delete these files while barchd runs.

| File the test creates | What barchd does at the point |
|---|---|
| `<name>.hold` | writes `<name>.at`, then waits until the test deletes `<name>.hold`. Then it writes `<name>.passed` and goes on |
| `<name>.crash` | writes `<name>.at` and exits with code 91 at once. Nothing is saved, as in a power cut |

A held point is a latch, not a pause:

1. Create `<name>.hold`.
2. Make barchd reach the point, for example with `CLUSTER SPLIT`.
3. Wait for `<name>.at`. barchd is now stopped there.
4. Do what the test needs while it's stopped.
5. Delete `<name>.hold`, and wait for `<name>.passed` if the test needs to know
   it went on.

After a crash, delete `<name>.crash` before you start the node again, or it
exits at the same place.

A crashed node's exit code is 91. `clusternodes.Node.stop` reports any other
non-zero code as a bad exit, so set `node.proc = None` after you check the code.

## Waiting for the cluster thread

`CLUSTER INFO`'s second line ends with `ticks N`: how many times the cluster
thread has run its loop. A test that needs that thread to look at something
reads `ticks`, then waits until it has grown by two. One full pass has then
started and ended after the read.

## Points

| Point | Where | Used by |
|---|---|---|
| `handoff_applied` | on a follower of a group being split, after its hand-off is applied and queued, before the new group starts | `test/clustersplitheldtest.py` |

## Adding a point

Include `test_point.h` and call `barch::test::point("<name>")` where a test
needs to stop. A point costs one load when no points are switched on. Add a
row to the table above and a test that uses it.
