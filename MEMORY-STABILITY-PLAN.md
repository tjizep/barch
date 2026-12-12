# Barch memory stability plan

Keep the memory needed to serve requests predictable as data size and client
count grow. A command should return the right result or a clear error. A client
should be able to use the server after a request runs out of working space.

Start with one read, one write and one sorted set operation. Follow each from
the first input buffer until the client drains the reply. Use the same checks
for the other workloads below. Phase 1 describes the counters. Phase 2 links
to the measured baseline. Phases 3 through 6 describe the work ahead.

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
