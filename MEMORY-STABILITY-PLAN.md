# Barch memory stability plan

Keep the memory needed to serve requests predictable as data size and client
count grow. A command should return the right result or a clear error. A client
should be able to use the server after a request runs out of working space.

Start with one read, one write and one sorted set operation. Follow each from
the first input buffer until the client drains the reply. Use the same checks
for the other workloads below. Phase 1 describes the counters. Phase 2 links
to the measured baseline. Phase 3 reports budget use. Phase 4 records the
first reductions. Phase 5 records the failure handling. Phase 6 describes
how to keep the results stable.

## 1. Measure what happens between samples

`INFO MEMORY` updates `used_memory_peak` when it reads the current total in
`src/info_api.cpp`. A temporary allocation can come and go between reads.
Track the high point when tracked bytes increase. Keep the scope of the peak
consistent with the current total. Give partial counters their own names.

Record three views side by side:

| View | What it answers |
| --- | --- |
| Live and peak working bytes per request | How much temporary storage did this command hold at once? |
| Server totals and `memory_for_limit()` | What did Barch count toward `max_memory`? |
| Process resident memory and, where available, container memory | How much physical memory did the workload use? |

`src/statistics.h` counts logical data, connection buffers, Luau and Wasm in
`memory_for_limit()`. Check which counters already include each allocation
before changing that sum. These views overlap. Adding them would count some
bytes twice.

Track input, command workspace, scratch storage and queued output separately.
Record total bytes allocated as a measure of copying and reuse. Keep it separate
from peak live bytes. Aggregate by command name using a fixed set of counters.
Measure the cost of tracking on small `GET` and `SET` calls.

**Pass when:** a test allocates and releases a known buffer between two reads
of `INFO MEMORY`. The relevant peak records the increase and the live count
returns to its starting value. Repeat with overlapping requests and check the
server peak against the bytes held at the same time.

### Reading the phase 1 counters

Run `INFO MEMORY` before and after the workload. `used_memory_peak` tracks
the high point of `used_memory` since startup, including mapped arenas.
`maxmemory_used` reports the bytes that count toward the configured limit.
`used_memory_rss` reports resident process memory. `barch_cgroup_current_bytes`
reads the whole cgroup's `memory.current` and returns zero if unavailable.

`barch_input_bytes` counts pending RESP query bytes. `barch_output_bytes`
counts published send and stream queues. Their high points appear as
`barch_input_peak_bytes` and `barch_output_peak_bytes`. A query can include
its own bytes in the input count. These counters measure queue contents,
not allocated buffer capacity.

Run `INFO COMMANDSTATS ZUNION` for one built-in command, or omit the name
for all commands with calls. `CONFIG RESETSTAT` clears command statistics
for all clients. It leaves the process and queue high points in place.

| Field | Meaning |
| --- | --- |
| `heap_allocated_bytes` | Sum of requested sizes of successful tracked heap allocations. A resize contributes the replacement size. |
| `heap_peak_bytes` | Largest sum of those blocks live at once within one execution scope. |
| `scratch_written_bytes` | Encoded key and value bytes written through scratch containers, including replacements. This measures write volume, not resident pages. |

The command counters cover Barch heap and counted library allocations on the
executing thread. They include blocks kept after the call and exclude ordinary
system allocations and direct arena mappings. A free on another thread updates
the server total but can leave the local peak high. Each worker attempt has its
own scope. Pipelined GETs that share a buffer use one scope for the batch.
Counters publish at scope exit. The allocator stores an eight-byte owner ID
after each ordinary heap block. As with other allocator metadata, this cost
appears in physical memory but falls outside the requested byte count.

### Repeating the measurement

Run `TestMemoryPeak` in a release build with `lbarch` and `TestRespInfoMemory`
with the Python module. The first checks overlapping allocations, resize and
nested calls. The second reads the counters through RESP.

Compare release builds on the same host with a fresh data directory for each.
Warm up each server with 20,000 operations per command. Alternate which build
runs first across six pairs. Use the median requests per second for each command.

```sh
redis-benchmark -p "$PORT" -t set,get -r 1000 -n 150000 -d 16 -c 8 -P 8 --csv
```

## 2. Establish a baseline for normal use

See [the measured baseline](MEMORY-BASELINE.md) for results and repeat steps.

Start with `GET`, `SET` and `ZUNION`. Use a fixed fixture and record the build,
allocator, memory settings, worker count and client count. Warm up the server.
Run each case alone, then mix reads and writes at normal client concurrency.
Vary entry count and value size independently. Compare requests with similar
total bytes but different numbers of entries.

| Workload | Examples | Follow the bytes through |
| --- | --- | --- |
| Point and batch operations | `GET`, `SET`, `MGET`, `MSET` | Decode, value copies, write staging and reply |
| Key enumeration | `KEYS`, `SCAN`, `RANGE` | Shard reads, merge, page and cursor |
| Hashes and lists | `HGETALL`, `HMGET`, `HSCAN`, `LRANGE`, list updates | Field selection, element copies and result encoding |
| Sorted sets | `ZRANGE`, `ZSCAN`, `ZUNION`, `ZINTER`, `ZDIFF` and store variants | Accumulation, ordering and destination writes |
| Indexes and graphs | Index lookup and graph walk | Candidate keys, visited entries and final results |
| Transactions | `MULTI`, `EXEC`, `DISCARD` where available | Queued arguments, staged changes and replies |
| Functions | Luau and Wasm calls | Runtime memory, nested commands and converted values |
| HTTP and WebSocket | Route call and message exchange | Body, handler state and encoded output |
| Queues | Publish, consume and acknowledge | Message ownership and delivery buffers |
| Connections | RESP2, RESP3 and pipelined commands | Input, in-flight work and pending replies |

For each run, save peak working bytes, scratch bytes, queued reply bytes,
resident memory, throughput and median and p99 latency. Record live bytes again
after replies drain. Use a fixed dataset for repeated reads. For writes, account
for the change in stored data before comparing runs.

**Pass when:** each row has a repeatable case, expected results and a baseline.
Document which allocations the counters cover. Investigate gaps with a heap
profile before setting limits. Allocators can retain free pages, so a high
resident count alone does not establish a leak.

## 3. Set a shared working memory budget

### Read and adjust the reporting thresholds

`barchd` reports how much working memory requests use together and how much
one request holds. Crossing a threshold records an event. It does not refuse
work, evict keys or change `max_memory_bytes`.

```text
CONFIG GET *work_bytes
CONFIG SET request_work_bytes 4194304
CONFIG SET shared_work_bytes 33554432
INFO MEMORY
```

Both settings take unsigned decimal bytes. Set either to zero to stop that
comparison. Changes apply on the next reservation, including work already
in progress. `CONFIG RESETSTAT` clears the event counts for all clients.
It keeps active charges and high points.

| `INFO MEMORY` field | Meaning |
| --- | --- |
| `barch_work_mode` | `report` |
| `barch_work_bytes` | Current shared reservations, including active reply buffers and queued arguments |
| `barch_work_peak_bytes` | Highest shared total since startup |
| `barch_request_work_peak_bytes` | Highest total for one request, including its workers |
| `barch_request_work_over` | Reservations that put or kept one request above its threshold |
| `barch_shared_work_over` | Reservations that put or kept the shared total above its threshold |

One call may record several events. An allocation can cross both thresholds.
`INFO` itself also needs working memory. Use the before and after fields from
`test/memory_baseline.py` to compare workloads.

### Starting values and scope

The largest measured release command peak in phase 2 was 1,492,744 bytes.
The 4 MiB starting threshold leaves 2,701,560 bytes above that observation.
Eight such requests give a 32 MiB shared threshold on the eight-worker test
host. These are trial values. The release run used no `maxmemory` limit and
did not measure the spare physical memory of a production deployment.

The counters include scoped Barch heap and counted library allocations,
active RESP reply capacity, copied async and transaction arguments and
selected sorted set member strings. A resize reserves the replacement before
releasing the old block. Active replies keep their shared charge until the
write finishes or the connection drops. Empty cached buffers leave this
working total. A queued `MULTI` keeps its account through `EXEC` or disconnect.

Worker jobs and resumed calls share a request handle. Ordinary heap charges
end on a matching free or at scope exit. A free on a different thread can
leave the charge high until scope exit. The counters exclude idle capacity,
most system allocator calls, direct arena mappings and the parser's input
storage. Check phase 1's queue, arena and process figures alongside these
numbers. The totals overlap. Keep separate headroom for the dataset, runtime
states, connection pools, background work and error handling before enforcement.

### Reporting run, 12 December 2026

The phase 2 release runner completed 4,600 timed operations across 20 cases
with the trial thresholds. Every case ended with zero active reservations
and zero pending reply bytes. No timed reservation crossed either threshold.

HTTP and WebSocket setup each reached 4,837,677 bytes for one request and
recorded 90 reservations above 4 MiB before the runner reset the counters.
These are events during setup, not 90 failed calls. Include service startup
when choosing a threshold. A hard 4 MiB limit would affect this workload.

### Conditions for enforcement

Use the baseline to choose a per-request allowance and a server-wide allowance
for concurrent work. Leave room for the dataset, connections, runtimes,
background work and allocator overhead. Record the measured headroom and the
deployment it applies to. Test the policy in reporting mode before enforcing it.

1. Reserve bytes against both allowances before growing a buffer. If either
   reservation fails, release any partial reservation.
2. Charge allocated capacity, including separately owned string data. During a
   resize, account for the time when both old and new storage are live.
3. Share the request allowance across shards, nested calls and worker handoffs.
   Attach it to the work so it survives a pause or a change of thread.
4. Transfer the charge when a connection takes ownership of a reply. Keep the
   bytes accounted for until the client drains them or disconnects. Apply the
   same rule to queued transactions and other work that outlives a command.
5. Release reservations on success, cancellation and error. Keep enough space
   to report an error and finish cleanup.

**Pass when:** simultaneous requests respect the shared allowance even when
each fits on its own. After completion, only live data and outstanding work
retain charges. Check this after a disconnect and a cancelled operation too.

## 4. Reduce the working set

Choose the first changes from the measured peaks. Use the simplest approach
that preserves command semantics.

- Read values in place while their owner guarantees their lifetime.
- Process a page at a time where the API supports it. `src/scan_page_core.h`
  defines how `HSCAN` and `ZSCAN` resume. Check the byte cost of each page as
  well as its entry count.
- For complete replies, preserve ordering and framing. Pause producers when
  the output queue is full. Resume as the client drains it.
- For operations that need all intermediate results, compare a tracked heap
  container with managed scratch storage. `ZOPER` in `src/ordered_api.cpp`
  uses 4,096 entries and a 1 MiB estimate to decide when to switch. These are
  local thresholds. Measure the whole operation, including the transfer,
  sorting, scratch pages and reply. Scratch storage still uses resources.

**Pass when:** compare results before and after each change, including order,
duplicates, scores and stored values. Test both sides of each switch point.
Record the change in peak bytes and latency against the phase 2 baseline.

### Changes, 12 December 2026

- `HSCAN` and `ZSCAN` end a page at about 256 KiB of entries as well as at
  `COUNT`. A page always takes at least one entry, so the cursor advances
  past an entry larger than the target. `NOVALUES` and `NOSCORES` skip the
  values they do not return.
- `MGET`, `HMGET`, `LRANGE`, `HSCAN`, `ZSCAN`, `EXEC` and the `ZOPER` family
  reserve their reply arrays from a known count.
- Closing a nested reply moves its children. `EXEC` moves each queued reply.
- `ZINTER`, `ZDIFF` and `ZINTERCARD` move their first input to scratch
  storage at 4,096 members or 1 MiB. `ZINTERCARD` counts and keeps no result.
- The store forms build one score key and one member key at a time. They no
  longer copy the result into a row list before writing it.

### Results, 12 December 2026

`test/workingsettest.py` checks 224 results under RESP2 and RESP3. It covers
first inputs of 4,095, 4,096 and 4,097 members and of just under and over
1 MiB. It checks order, ties, scores, `WEIGHTS`, `AGGREGATE`, `LIMIT`, stores
into their own input and every entry of a full scan. All pass. The 210 raw
replies with fixed content, 46 MB in all, match a build from before phase 4
byte for byte. The old build fails the two page size checks, as expected.

The release runner passed all 20 cases three times. Every case ended with
zero work bytes and zero pending reply bytes. Heap peaks against phase 2:

| Command | Phase 2 | Phase 4 |
| --- | ---: | ---: |
| `ZUNION`, 4,100 members | 1,492,744 | 686,158 to 706,645 |
| `ZUNION`, 32 members | 9,504 | 4,896 |
| `ZUNIONSTORE` | 72,432 | 5,616 |
| `ZINTERSTORE` | 39,312 | 5,904 |
| `ZDIFFSTORE` | 37,776 | 4,368 |
| `HGETALL` | 14,160 | 7,248 |
| `LRANGE` | 8,400 | 3,792 |
| `MGET`, 32 × 512 B | 34,548 | 40,788 |

`MGET` rose 3 to 18 percent. A build without its reserved array gave the
same peaks, so the rise comes from phase 3's reply buffer accounting.

Every row ran faster than in phase 2, including `GET` and `SET`, which did
not change. `GET` p50 fell from 41.5 to 31.9 µs, so the host was faster.
`ZUNION` of 4,100 members fell from 14,435 to 10,817 µs at p50, about the
same ratio. Treat latency as unchanged until a run on one host shows
otherwise.

`HSCAN` inside `MULTI` adds an extra element to the `EXEC` reply. The build
from before phase 4 does the same. TODO 1095 tracks it.

## 5. Make failure predictable

Reserve the space needed to finish a write before making changes visible.
For commands with atomic semantics, verify that a failed reservation leaves
the old state intact. Preserve the documented error rules for transactions.
After a write commits, a reply failure must not claim that the write failed.

Check reply capacity before sending a header that promises a fixed result.
If the server cannot finish an already started reply, close the connection
rather than send a second reply inside the first one.

**Pass when:** controlled reservation failures in tests produce the expected
error or connection outcome. Verify stored values, release of locks and
scratch space, and successful reads and writes from another client.

### Changes, 14 and 15 December 2026

- A reply that fails part way is cut back to where it began. One error takes
  its place. `vector_stream::truncate()` does the cut. Nothing has reached the
  socket by then, so the connection stays open.
- A reply already written stays when a later step fails. The write has
  committed, so the error is only counted.
- `KEYS` claims its array header and items in one piece.
- Writes reserve their temporaries before the first change. `work::need()`
  and `work::need_for_args()` do this. In report mode they do nothing.
  `BARCH_TEST_FAULT=work_limit` makes them refuse past `request_work_bytes`.
- Pops that copy and remove in one loop get a read-only sizing pass first.
  Collect-then-remove loops reserve each entry before they build it.
- `SET ... GET` moved to the locked path. The plain path had no safe point
  before the change.
- `EXEC` sent a failed command's error as `+message`. It now sends an error
  entry. When the last queued command failed, `EXEC` sent that error alone
  and dropped the array. It now sends the array.

A refusal inside the allocator was tried first and dropped. It refused
storage bookkeeping and maintenance work, not just command temporaries.
`MSET` wrote part of its keys, `MSETNX` reported a use after free and `ZADD`
stopped the server.

### Results, 15 December 2026

Two fault knobs drive the tests. `reply_limit` refuses a reply buffer that
must grow past `request_work_bytes`. `work_limit` makes `work::need()`
strict. `after_reply` throws after a command has written its reply.

`test/replyframingtest.py` checks `LRANGE`, `MGET` and `EXEC` under RESP2
and RESP3. The old code failed 6 `reply_limit` checks and 4 `after_reply`
checks. All pass now.

`test/writereservetest.py` runs each write over 30 limits. A refusal gives
one error and leaves the old value. A success gives the new value. Another
client then writes the same keys, so no lock is held. `barch_work_bytes`
ends where it started. On the old code no limit refused any of the first
10 writes, and 23 of the next 25 also failed. All 183 checks pass now.

Not covered by reservations:

- Callbacks for woken blocked pops run with nothing to catch a throw.
- `BLPOP`'s direct pop and `REM` write straight to the reply.
  `reply_limit` covers them.
- Writes with no sizable temporaries, such as `INCR`, `DEL` and `HDEL`.

### Per-command accounts in a batch, 16 December 2026

Inside `EXEC` every queued command charged one account. That account held
the whole queue's arguments and the replies of the commands before it. A
small `SET` beside a large `MSET` was refused. Each queued command now sets
the account's floor to what it held when the command began. The request
limit counts only bytes above the floor. The shared total still counts all
of it.

A pipelined batch writes its replies into one buffer. When the buffer grew,
the command that made it grow was charged the whole new block, earlier
replies too. Those replies now stay on the shared total alone. The command
is charged only the growth.

`test/writereservetest.py` finds the lowest limit that lets an `MSET`
through alone. One step above it, `EXEC` of two such `MSET`s and a `SET`
runs all three, as one transaction and one by one. On the old code all
three were refused. `test/replyframingtest.py` sends two `LRANGE`s in one
batch, each about 0.6 of the limit. On the old code the second was
refused. Both pass now - TODO 1114.

### No room for the error, 16 December 2026

A reply that failed was cut back and replaced with an error. Writing that
error could fail too. On the synchronous path the exception reached the
read handler. Its catch wrote a protocol error into the same full buffer.
The wake, `CALLF` and worker paths had no catch at all.

Now the error write cannot throw. If it fails, the reply is cut back to
where it began and the session marks the reply lost. Nothing after it in
the batch runs. The replies before it go out, then the socket closes. The
server logs the close once and counts it in `request_errors`.

The `no_room_for_error` fault knob makes the error write fail.
`test/replyframingtest.py` uses it with `reply_limit` on `LRANGE`, `MGET`
and `EXEC`, over RESP2 and RESP3. Each batch starts with `SET before 1`.
On the old code the client got `-std::bad_alloc` and then `+PONG`. Now it
gets `+OK` and a closed connection, and another client still works -
TODO 1115.

### Storage growth is not request work, 16 December 2026

A write that grew the key index was charged for the resize. The index
lives on after the request, and maxmemory governs it. Small writes in
pipelines of 100 reached a request peak of 266 KB for `SET`, 473 KB for
`HSET` and 5.7 MB for `ZADD`. gdb put the large blocks in the
`oh::unordered_set` resize and rehash under `shard::insert_unlogged`.

The index set and its overflow vectors now use `heap::storage_allocator`.
It allocates with `explicit_storage` set, so no request account and no
shared work total is charged. Command statistics still see the bytes.

Maintenance was already uncharged. Defrag, eviction and save passes run on
the pool with no request account bound.

`test/storageworktest.py` writes 60,000 `SET`s, `HSET`s and `ZADD`s and
then `DEL`s the keys, in pipelines of 100. After each case the request
peak must stay under 64 KB and work bytes must be zero. On the old code
it failed five checks. Now the peaks are 3.5 KB for `SET` and `HSET`,
4 KB for `ZADD` and 16 KB after `DEL`. The 16 KB is `INFO`'s own file
buffers for the cgroup reads - TODO 1116.

### Out of memory inside the engine, 16 December 2026

A test knob makes a heap allocation fail as a real out of memory would. Run
the server with `BARCH_TEST_FAULT=heap_fail`. Then `CONFIG SET
request_work_bytes N` makes the next command's Nth heap block come back
null. `barch_test_heap_failures` in `INFO memory` counts the faults.

`test/heapfailtest.py` sweeps N over 22 writes until a write runs with no
fault left to hit. After each fault the server must still run, another
client must read and write, and the keys must hold the old state or the
new one. `MSET` is checked per key: it takes one lock per key and was
never atomic across keys. The sweep found four faults:

- `small_vector` copies were `noexcept`. A failed copy stopped the server.
  `ZADD` hit it on its first block.
- The tree's lookups caught every exception and logged it. A failed lookup
  read as a missing key. `INCR` on 41 stored 1. `ZREM` skipped members and
  answered a short count. Inside a command a `bad_alloc` now goes up to the
  command, which fails with an error.
- A free could fail while it recorded the freed page. The free list growth
  now drops the page from the list and counts it in `free_list_drops`. A
  free no longer throws.
- `ZREM`, `ZPOPMIN`, `ZMPOP`, `LPOP`, `RPOP` and `LMPOP` removed members
  as they copied them. A failed copy left some removed and the reply lost.
  Each now copies first and removes after. Removes only free.

Copying first made ZPOPMAX walk down the set with the tree iterator's
`previous()`. The old pop opened a new iterator per member. The walk showed
four bugs in `previous()`. ZPOPMAX of 600 members gave w599 five times. Of
5,000 it stopped with 511 left.

- On a node with 48 children it began at the current key byte, so it
  answered the element it stood on. It never looked at byte 0.
- That node's `last_index()` answered the slot for the key byte.
- On a node with 256 children it never reached child 0.
- From the first key it went back to the first key instead of answering
  false.

`test/zpopmaxtest.py` pops 14 set sizes from the top. It failed 60 checks
before the tree fix and passes now.

On the old code the sweep stopped the server on `ZADD`. Without that fault
it still left partial state in `INCR`, `ZREM`, `ZPOPMIN` and `LPOP`. Now
all 22 writes pass in about 3 seconds - TODO 1117.

Still open:

- The knob covers blocks from barch's heap allocator. Global `operator new`
  and arena pages are not covered.
- Background passes still log a failed lookup and go on. Nothing above them
  would catch it.

### A woken pop out of memory, 17 December 2026

A blocked `BLPOP`, `BLMPOP`, `BZPOPMAX` or `BZMPOP` pops when a push wakes
it. That pop runs on the connection's thread, outside any command. Nothing
caught a throw there. With io_uring the thread's loop caught it, logged
"io_uring context failed" and stopped. Every connection on that thread hung.
asio's loop has no catch, so the process would end.

`BARCH_TEST_FAULT=heap_fail_wake` arms the fault for the next woken call
instead. `test/wakefailtest.py` parks a waiter, arms block N, pushes, and
reads the reply. On the old code the BLPOP waiter was never answered.

`call_blocks` now catches the throw. The waiter gets an error and the
blocks go, as on a timeout.

That showed the pops were still not safe. The heapfail fix copied before it
removed, but it removed before it replied. A failed reply lost the values.
A list pop also wrote its header after its removes. Every pop now:

1. copies the values,
2. builds the reply,
3. reserves stream room for the encoded reply (`caller::reply_room`),
4. writes. A list writes its header first. The removes only free.

A failure in steps 1 to 3 changes nothing. heapfailtest now also checks
that an error leaves the old state. It failed 102 checks on `ZPOPMIN`,
`LPOP`, `RPOP`, `LMPOP` and `ZMPOP` before this.

Step 3 needed one more fix. `redis::rwrite` cast each nested element to a
`Variable`, which copied it and everything under it. Writing any array
reply allocated once per element. It now writes the element as held.

The sweep found two more faults:

- ZMPOP's `query_pool` was a `thread_local` that filled a heap set in its
  constructor. A failed allocation there calls `std::terminate`. It is a
  bitmask now.
- A call that threw left the arrays it opened on the caller's stack. A
  top-level call clears them. A nested call's would take the outer call's
  next push. The catch now cuts them back.

wakefailtest passes the four pops with 0 failures. heapfailtest passes all
22 writes - TODO 1118.

Still open:

- A pop that runs on the worker pool, as in a Raft space, has no stream to
  reserve in. Its reply can still fail after the write.
- A `BLPOP` key named twice now pops once. It used to pop twice.

### LMOVE out of memory, 17 December 2026

`LMOVE`, `RPOPLPUSH`, `BLMOVE` and `BRPOPLPUSH` popped, then pushed, then
replied. A failure in the push or the reply lost the value. The woken
`BLMOVE` case in wakefailtest showed it: an error left the value in neither
list.

A move now copies, replies, reserves room for the reply, then writes: the
push, the pop's header, then the pop's removes. A failure before the writes
changes nothing. A failed pop header leaves the value in both lists, never in
neither. A move within one list writes one header (`list_take::rotate`).
Two headers would undo each other.

Two more faults came out of it:

- A value the source held could be too large for the longer destination
  name. The move popped it, refused the push, answered nil and lost it. It
  is now refused before the pop, with an error.
- `oh::unordered_set::resize` grew `keys`, then `tags`. A failed `tags`
  grow left them at different sizes, and the next lookup in that shard read
  past the end and crashed. Resize is now all or nothing. Any first insert
  into a shard could hit this.
- `list_take` kept the list name without the NUL that command args carry.
  `convert` reads one byte past the name, so keys built from the copy took a
  stray byte. A move to the head of the same list wrote its value where no
  reader looked, and the value was lost. Pops built their removes the same
  way, so a remove could miss and leave a dead entry. The copy now keeps the
  NUL. No fault was needed: a plain `LMOVE k k RIGHT LEFT` lost the value.

heapfailtest has three LMOVE cases, the too-large move, and same-list
rotations with no fault. wakefailtest has BLMOVE - TODO 1119.

Still open:

- The hybrid insert writes the tree, then the hash index. A failed index
  insert leaves a key the index does not know.

### hash_insert out of memory, 17 December 2026

In an unordered space a SET goes through `shard::hash_insert`. A replace too
large for the old leaf erased the index slot, freed the old leaf, then made
the new one. A failed `make_leaf` lost the key: GET answered nil.

The new leaf is now made first. A replace writes the new address into the
old slot, then frees the old leaf. The key bytes are the same, so the slot's
hash still holds. A new leaf the index can't take is freed, not leaked. A
rehash that fails after the place leaves the key stored, and the write
stands.

The `heap_fail` knob now counts the leaf as one heap block in `hash_insert`.
heapfailtest has `SET hashed` (a replace) and `SET hashed new` - TODO 1120.
No test reaches a failed place or rehash: the knob does not cover the
index's storage.

The first full run found a separate fault. The test flips the default space
to `ordered_keys no` and back. Its probe key stayed hashed after the flip
back. A later MSET sweep ran defrag, and defrag aborted with "memory address
check failure" in `evict`. The old `hash_insert` aborts the same way, so the
rewrite did not cause it. The flip changed only the flag. Keys stayed in the
index they were written to, and the next large SET freed a leaf the tree
still held. The switch is now refused while the space holds keys, on all
three paths. heapfailtest empties the space before it switches - TODO 1121.

## 6. Keep the results stable

Run deterministic accounting, result and cleanup checks on each change.
Run the mixed workload on a fixed host on a schedule. Include normal background
activity such as a save. Repeat the same work and drain the queues between
rounds. Compare peaks, settled live bytes and latency with the saved baseline.

Set numeric limits for each workload from repeated baseline runs before enabling
regression checks. Keep exact counter assertions separate from host-dependent
memory and timing ranges. Record the reason for any baseline change.

**Release criteria:** all workload rows pass their result checks, tracked work
stays within both budgets, temporary charges clear after each round, and the
mixed run stays within the agreed memory and latency ranges.

### Changes, 16 December 2026

- `ctest -L memory` runs the exact checks: `TestMemoryPeak`,
  `TestScratchContainers`, `TestRespInfoMemory`, `TestMemClients`,
  `TestWorkingSet`, `TestReplyFraming`, `TestWriteReserve` and
  `TestMemoryRounds`. The fixture adds the venv install tests, which need the
  network. Add `-FA barch_env` to skip them when the venv is current.
- `test/memory_baseline.py --rounds N` repeats the timed work on one server.
  `--save` runs a `SAVE` beside each round. A round ends when every client
  has its last reply and `SAVE` has returned.
- After each round the runner asserts exact values. `barch_work_bytes` and
  `barch_output_bytes` match their values before the first round. The `GET` and
  `SET` call counts match what the clients sent. `SAVE` ran once. It
  records memory and latency per round and asserts nothing about them.
- `TestMemoryRounds` runs `mixed`, `get` and `set` for 3 rounds with a save.
  It takes about one second.
- `test/memory_spread.py` reads several runner outputs. It prints the low,
  median and high of each figure per case. Limits come from that table.

A server that left the send queue counted after it drained failed
`TestMemoryRounds` in its first round, as it should.

### Results, 16 December 2026

Five runs of the release build on the shared 16-thread host. Each ran
`mixed`, `get`, `set`, `zunion`, `sorted` and `batch` for 5 rounds of 200
operations per client, with a save. The case order rotated between runs.
All 225 rounds passed the exact checks.

Heap peaks are exact from the second round on. The first round of `MGET` is higher,
because its reply buffer grows once and then stays. Phase 4's `MGET` figure
of 40,788 bytes was a first round.

| Command | First round | Later rounds |
| --- | ---: | ---: |
| `MGET`, 32 × 128 B | 9,594 | 3,328 |
| `MGET`, 128 × 128 B | 50,872 | 13,312 |
| `MGET`, 32 × 512 B | 40,788 | 3,328 |
| `MSET`, 32 entries | 3,072 | 3,072 |
| `ZUNION`, 32 members | 4,896 | 4,896 |
| `ZUNION`, 4,100 members | 656,304 to 719,616 | same range |
| `ZRANGE`, 32 members | 5,968 | 5,968 |
| `SAVE` | 748 | 748 |

Settled `used_memory`:

- The first `SAVE` left about 3.15 MB counted after it returned. Later saves
  added nothing. Without a save, the first round adds about 3 KB. The 3.15 MB
  is fixed; see "First SAVE mapping" below.
- `get`, `set`, `sorted`, `zunion` and `batch` settle to the same value in
  every round after the first, within one byte.
- `mixed` grows by about 2.5 to 3.6 KB in some early rounds, with or without
  a save. Over 20 rounds it grew about 15 KB, then stayed flat. The cause is
  the reply buffers each connection keeps; see "Reply buffers a connection
  keeps" below.
- Across runs, settled `used_memory` varies by up to 0.2 percent.

Resident memory varies by up to 4 MB between runs. Latency varies much more:

| Case | p99 low | p99 median | p99 high | ops/s low | ops/s high |
| --- | ---: | ---: | ---: | ---: | ---: |
| `get` | 61.8 µs | 88.6 µs | 154.3 µs | 17,979 | 31,535 |
| `set` | 252.3 µs | 301.1 µs | 381.1 µs | 19,172 | 23,208 |
| `mixed`, 4 clients | 382.3 µs | 469.8 µs | 553.2 µs | 21,788 | 26,548 |
| `ZUNION`, 4,100 | 10,467 µs | 11,153 µs | 11,728 µs | 96 | 102 |
| `MGET`/`MSET`, 128 | 783.3 µs | 1,062.0 µs | 2,501.9 µs | 2,290 | 2,615 |

Limits, now checked (see "Compare mode" below):

- Heap peaks after the first round: the exact values above. `ZUNION` of 4,100
  members: 800,000 bytes.
- Settled `used_memory`: no more than 32 KB above the first round. `ZUNION`
  of 4,100 members: 224 KiB.
- Latency: none yet. This host is shared and the spread is too wide.

Still open:

- Run on a fixed host on a schedule, and set latency ranges from that host.

### Compare mode, 16 December 2026

`test/memory_compare.py` reads a `memory_baseline.py` output and
`test/memory-limits.json`. It prints each figure beside its limit. It exits 1
when a limit is broken, 2 when the run has fewer than two rounds, and 0
otherwise. It checks:

- Each command's heap peak in every round after the first.
- Settled `used_memory` in each round, against the first round.

A case or command with no limit fails. A new one needs a limit before it
counts. A run whose build type differs from the limits is skipped. The
sanitizer trees report RelWithDebInfo, so they skip too. Latency is printed
and not judged.

The limits came from three runs of six cases, 5 rounds each with a save,
in rotated order. Heap peaks were exact across runs, apart from `ZUNION` of
4,100 members (678,424 to 715,939). `mixed` grew up to 9,662 bytes.

`ZUNION` of 4,100 members grew exactly 59,150 bytes in round 1, then stayed
flat, in all three runs. Without a save it grew 60,942 and then 121,884. Its
reply is about 57 KB, under the 64 KiB cap. A connection has three reply
buffers, and each may keep one reply that size. Which buffers grow depends
on whether a write is still out, so the growth depends on timing. Its limit
is the design bound: three buffers at the cap plus 32 KiB.

Tests:

- `TestMemoryCompareSelf` (labels `short` and `memory`) gives the compare
  made-up runs and checks each verdict.
- `TestMemoryCompare` (label `memory_ranges`) judges `TestMemoryRounds`'
  output. A fixture runs `TestMemoryRounds` first. It stays out of `memory`,
  which holds exact checks only.

    ctest -L memory_ranges -FA barch_env

The shared loop that adds `barch_env` to each test replaced
`FIXTURES_REQUIRED`. It now appends. Before that, the new fixture was lost
and the compare read a stale file.

### First SAVE mapping, 16 December 2026

A save calls `begin()` on each shard's leaf and node arenas, then `commit()`.
`begin()` maps a copy-on-write region of at least one 512 KiB page. `commit()`
grew the main mapping to that size, even when nothing was written.

A shard with one key has a leaf root and an empty node arena. Its first save
mapped 512 KiB for that node arena. The pages were never touched, so resident
memory barely moved. `used_memory` and `barch_vmm_bytes_allocated` counted
them all.

The cost depended on how many shards held exactly one key, not on data size:

| Keys | Added by the first `SAVE` before the fix | After the fix |
| ---: | ---: | ---: |
| 0 | 2,951 | 3,094 |
| 1 | 527,274 | 2,986 |
| 32 | 2.6 to 3.1 MB | 3,021 |
| 200 | about 3 KB | 3,042 |
| 10,000 | about 3 KB | 3,062 |

The fix: `commit()` maps nothing when no page is flagged as modified. Every
write and every growth during the save sets a flag.

`test/savemappingtest.py` (`TestSaveMapping`, labels `short` and `memory`)
checks that a save of one key and of 32 keys leaves
`barch_vmm_bytes_allocated` unchanged. It then writes 2,000 more keys into the
same shards, saves, restarts and reads them all back. On the old code it
failed by 524,288 bytes for one key and 4,194,304 bytes for 32 keys.

The remaining 3 KB is the same with or without data. It is not yet named.

### Reply buffers a connection keeps, 16 December 2026

Each RESP session has three reply buffers: `stream`, `sending` and `queued`
(src/rpc/asio_resp_session.h). `send()` swaps `stream` and `sending` instead
of copying, so both keep their capacity. A reply ready while a write is still
out goes to `queued`, which keeps its capacity too. `vector_stream::clear()`
drops the working-memory charge but not the block. The bytes stay in
`used_memory` and leave `barch_output_bytes`.

So each buffer grows to the largest reply that passed through it, and stays
that size until the connection closes. Which buffer a reply lands in depends on
whether the last write has completed yet. That is why `mixed` grows in steps at
random rounds:

- The connection that reads `INFO` takes about 3.2 KB per buffer. A heap
  trace after 30 rounds found one 3,199 byte `INFO` reply block still held,
  plus a 136 byte `GET` reply block on each of the four clients.
- The steps stop once each buffer has held the largest reply it will see.

The same holds for large replies. One `MGET` of 128 values of 64 KiB on an
otherwise idle connection:

| After | `used_memory` added |
| --- | ---: |
| One 8 MiB reply | +8,406,364 |
| A `PING` on the same connection | +8,396,098 |
| Five more 8 MiB replies | +16,799,142 |
| Closing the connection | +5,510 |

None of this is in `barch_output_bytes`, so `maxmemory` sees it but the
working-memory limits do not. A pool of idle connections that each once read
a large reply holds up to three times that reply each.

The swap is there so a reply does not allocate a new buffer. The cap keeps
that for small replies. `vector_stream::clear()` frees a reply buffer over
64 KiB (`reply_keep_bytes`) instead of keeping it. Smaller ones keep their
block as before. So a connection keeps at most three 64 KiB buffers.

`test/replykeeptest.py` (`TestReplyKeep`, labels `short` and `memory`) runs
the same `MGET` on an open connection:

| After | Before the cap | With the cap |
| --- | ---: | ---: |
| One 8 MiB reply, then a `PING` | +8,392,902 | +3,005 |
| Six 8 MiB replies | +16,785,806 | +6,028 |
| A pipeline of four | +16,785,811 | +6,038 |

A reply over 64 KiB now allocates its buffer each time. Measured 16 December
2026: the same source built with the cap and with `reply_keep_bytes =
SIZE_MAX`, four rounds in rotated order, a fresh server each time.
`redis-benchmark` sent `MGET` of 16 KiB values from 6 clients:

| Reply | With the cap, req/s | Without, req/s | Ratio | p50 with | p50 without | Held without the cap |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 32 KiB | 72,317 | 73,242 | 0.99 | 0.039 ms | 0.039 ms | none |
| 80 KiB | 38,637 | 35,263 | 1.10 | 0.055 ms | 0.051 ms | +1.6 MB |
| 256 KiB | 10,279 | 12,413 | 0.83 | 0.099 ms | 0.071 ms | +3.1 MB |
| 1 MiB | 1,447 | 1,949 | 0.74 | 0.675 ms | 0.451 ms | +12.6 MB |
| 8 MiB | 169 | 254 | 0.67 | 18.6 ms | 4.2 ms | +100.7 MB |

Medians shown. Spread between rounds was up to 30 percent at 256 KiB and
1 MiB, so the 80 KiB and 256 KiB rows are within noise of each other. The
1 MiB and 8 MiB rows are not: the cap costs a quarter to a third of the
throughput there.

Why a fresh buffer costs that much: `heap::allocator` calls
`heap::allocate`, which zeroes the whole block. The reply then grows from
empty by doubling (`charge_and_grow`), so an 8 MiB reply allocates, zeroes and
copies about 16 MB through about 17 steps. The estimate is from the code;
no profile was taken. Large blocks come from `mmap`, so
each one also takes fresh page faults.

Two ways to cut it without keeping the memory, both done (TODO 1112):

- `vector_stream::buf` uses `heap::unzeroed_allocator`. The block is not
  zeroed when allocated, and `resize()` leaves new bytes alone. Every
  writer fills what it claims.
- A reply buffer records `last_large`, the bytes its last reply over the
  cap wrote. The next growth past 64 KiB reserves that size in one step.
  An overshoot maps pages it never touches, and `clear()` frees it.

Four builds, four rounds in rotated order. Medians in requests/s:

| Reply   | Cap alone | No zero | Size hint | Both | Both / cap |
|---------|-----------|---------|-----------|------|------------|
| 32 KiB  | 72,606    | 72,720  | 72,374    | 71,583 | 0.99 |
| 80 KiB  | 36,915    | 34,010  | 37,753    | 36,735 | 1.00 |
| 256 KiB | 8,930     | 8,610   | 8,790     | 9,718  | 1.09 |
| 1 MiB   | 1,444     | 1,501   | 1,686     | 1,586  | 1.10 |
| 8 MiB   | 157       | 213     | 197       | 230    | 1.46 |

At 8 MiB, p50 fell from 18.8 ms to 8.5 ms. The earlier run without the
cap gave 1.50x the cap. So both together win back nearly all of it.
Below 1 MiB the rounds spread too wide to tell the builds apart.

