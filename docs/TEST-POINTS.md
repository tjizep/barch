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

A point in the Raft code runs for every group on the node. To stop only one,
write the group's number in the file. An empty file stops any group. Write the
file under another name and rename it, so barchd never reads half of it.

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
| `group_file_opened` | a group is starting: its file is there, and nobody is written in it yet if it's new | `test/clustercrashtest.py`, as are all below |
| `log_entry_torn` | half of a log entry's record is written. Crash only | |
| `log_appended` | an entry is in the log's file, not synced | |
| `log_synced` | a background sync of the log is done, and NuRaft isn't told yet | |
| `log_compacted` | a compaction is in the file and synced | |
| `log_rewrite_synced` | the rewritten log is synced as `<file>.tmp` | |
| `log_rewrite_renamed` | it has replaced the log, and the directory isn't synced | |
| `snapshot_spaces_saved` | a member's own snapshot: its spaces are saved, its index isn't | |
| `snapshot_copied` | a snapshot is copied from the leader and saved, and the leader isn't told | |
| `snapshot_last_object` | the leader's last object for it is here, and nothing is installed | |
| `log_install_torn` | half of the record that installs it is written. Crash only | |
| `snapshot_applying` | that record is synced, and the state machine doesn't know yet | |
| `snapshot_installed` | the snapshot is applied, and NuRaft isn't told | |
| `split_group_started` | a split's new group runs, and its shards aren't saved | |
| `split_group_ranged` | its shards are saved, and the hand-off is still in the old group's file | |
| `rebuild_copy` | a rebuild has stopped its group and hasn't copied from the leader yet | |
| `rebuild_copied` | a rebuild has copied and saved its spaces, and hasn't restarted the group yet | |

## Adding a point

Include `test_point.h` and call `barch::test::point("<name>")` where a test
needs to stop. A point costs one load when no points are switched on. Add a
row to the table above and a test that uses it.
