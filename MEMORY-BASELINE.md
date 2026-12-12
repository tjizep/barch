# Barch memory baseline, 12 December 2026

All 20 release cases returned the expected results. The four-client run
completed 600 reads and 200 writes. After the replies drained, Barch held
2,906 more tracked bytes than after warm-up. The dataset size stayed the same.
All 20 final samples showed zero pending RESP output bytes.

The [raw results](test/memory-baseline-release.json) include the build hash,
before and after samples, command counts and allocation totals. Use them to
compare runs with the same settings. One run on a shared host gives a starting
point for comparison. Repeat it before choosing limits.

## Repeat the run

Use a release build with Luau and HTTP enabled. Run this from the repository
root with Python 3 and redis-py. The runner starts a separate local `barchd`
for each row. It creates and removes its own data directories. It checks each
reply and writes the JSON file after all cases pass.

```sh
python3 test/memory_baseline.py cmake-build-release/barchd --output local-baseline.json
```

Use `--cases get set zunion` to run a subset. Each client runs 10 warm-up
iterations and 200 timed iterations. `--iterations` changes the timed count.
The runner takes a memory sample after warm-up, resets command statistics,
then times each operation through reply validation. It takes a second memory
sample after the last reply. Process and queue peaks include setup, warm-up
and `INFO` replies. The command peaks cover the timed interval.

This run used Barch 0.5.8 with the phase 1 changes on `af04d7a`, GCC 12.2,
Linux x86-64, glibc 2.39 and redis-py 7.1.0. It used `barch-vmm`, 17 shards,
eight RESP workers, io_uring, no compression, no eviction and no configured
`maxmemory` limit. Each row used one client except the mixed row.

## Release results

An operation is one iteration of the named case. The times include the client
and loopback connection. Compare like rows. A batch or transaction includes
more work than a single `GET`.

- **Heap** is the largest tracked command peak in bytes. Zero means the warm
  path made no new tracked allocation. Buffers already in use still take space.
- **Live change** is the change in server `used_memory` in bytes after warm-up.
  **RSS** is resident memory in MiB after the run. These counts overlap.
- **p50** and **p99** are client times in microseconds. The runner uses the
  median and the nearest rank at 99 percent.

| Operation | Heap | Live change | RSS | Ops/s | p50 | p99 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| GET | 0 | 69 | 38.12 | 22143.9 | 41.5 | 112.4 |
| SET | 0 | 69 | 38.19 | 21246.8 | 43.4 | 71.1 |
| ZUNION, 32 | 9504 | 49 | 37.43 | 9009.2 | 106.6 | 212.2 |
| ZUNION, 4100 | 1492744 | 0 | 39.30 | 68.2 | 14435.2 | 17788.2 |
| MSET + MGET, 32 × 128 B | 9322 | 2953 | 39.04 | 4904.4 | 192.9 | 353.2 |
| MSET + MGET, 128 × 128 B | 49240 | 20890 | 39.58 | 1657.9 | 549.6 | 926.2 |
| MSET + MGET, 32 × 512 B | 34548 | 17758 | 39.54 | 3776.2 | 255.5 | 378.9 |
| KEYS + SCAN + RANGE | 12896 | 68 | 38.73 | 443.0 | 2228.5 | 2903.5 |
| Hash and list operations | 14160 | 2472 | 37.91 | 1640.6 | 562.6 | 941.0 |
| Sorted set reads and stores | 72432 | 2331 | 37.80 | 746.4 | 1375.4 | 1875.3 |
| INDEX FIND | 16687 | 77 | 40.21 | 8675.9 | 108.0 | 190.7 |
| GRAPH BFS | 75966 | 86 | 38.61 | 745.5 | 1297.3 | 2187.4 |
| Transaction and readback | 432 | 69 | 38.11 | 6771.7 | 136.1 | 259.1 |
| Luau CALLF | 16392 | 16410 | 40.11 | 24787.0 | 38.1 | 64.2 |
| HTTP POST | — | −46753 | 45.67 | 8092.5 | 117.9 | 201.3 |
| WebSocket echo | — | 18687 | 45.91 | 16605.8 | 55.4 | 95.8 |
| Queue delivery and acknowledgement | 603944 | −42081 | 41.02 | 1883.0 | 528.5 | 674.1 |
| RESP2 pipeline | 0 | 0 | 38.05 | 5000.8 | 187.3 | 308.0 |
| RESP3 pipeline | 0 | 0 | 38.36 | 5017.6 | 194.3 | 286.9 |
| Four clients, 75% GET / 25% SET | 0 | 2906 | 40.77 | 17550.5 | 197.1 | 594.0 |

## What each case checks

The default fixture has 32 keys and 128-byte values. Writes replace existing
values. The two 16 KiB batches have the same value payload. The 128-entry
batch peaked at 49,240 tracked heap bytes versus 34,548 for 32 entries.
Record both cardinality and payload size when comparing requests.

The runner checks the complete key set, hash fields, list order, sorted
members and stored results. It reads the full cursor sequence. The index
lookup matches the fixture and the graph walk visits the root and its 32
children. `MULTI` and `EXEC` wrap a write and read, followed by a separate
read. The standalone server did not register `DISCARD` in this build.

Luau and both web transports echo the input. The queue uses `durability=none`.
The runner checks the sequence and payload, delivery count and empty queue.
The stored sequence gained one decimal digit, accounting for the queue's
one-byte dataset increase. All other dataset sizes held steady. Each pipeline
returns 32 values in request order.

The 4,100-member union wrote 55,070,400 encoded bytes to scratch over 200 calls,
or 275,352 bytes per call. Live tracked bytes returned to the warm baseline.
Scratch writes measure volume. They exclude page capacity and other uses of
private spaces. The smaller union made no scratch writes.

## Separate Wasm run

The release build had Wasm disabled. The [Wasm results](test/memory-baseline-wasm.json)
come from a RelWithDebInfo build with `ADD_WASM=ON`, ASan and UBSan. Keep its
timings and RSS separate from the release rows. The allocator reported zero
for malloc in this build, so its negative uncounted difference is unusable.

```sh
python3 test/memory_baseline.py cmake-build-ubsan/barchd --cases wasm --output wasm.json
```

All 200 `CALLF` replies matched the 128-byte input. The tracked command peak
was 64 bytes. `used_memory_wasm` held at 264,064 bytes and server live bytes
rose by 57. Throughput was 7,059.7 calls/s, with a median of 138.8 µs and a
p99 of 190.4 µs.

## Coverage and heap profile

HTTP and WebSocket handlers run outside the built-in command counters. The
dash means no command measurement. The RESP output peak in these rows covers
the reporting connection. Queue counters include `PUSH` and `STATUS`, not
the consumer's full lifetime. See [phase 1](MEMORY-STABILITY-PLAN.md#reading-the-phase-1-counters)
for worker, batch and allocator coverage.

On Linux with glibc, run a separate heap profile. The profiler changes timings.

```sh
python3 test/memory_baseline.py cmake-build-release/barchd --profile --cases get http websocket --output profile.json
BARCH_IO_URING=0 python3 test/memory_baseline.py cmake-build-release/barchd --profile --cases get --output asio.json
```

In this `libmemusage.so` profile of 210 operations per server, the process
heap peaks were 1,701,265 bytes for GET, 6,316,437 for HTTP and 6,882,953
for WebSocket. These figures include startup and omit some allocation
paths, including the aligned receive pools. They are separate from the timing run.

With io_uring on, `used_memory_malloc_uncounted` after GET was 34,710,886 bytes.
With `BARCH_IO_URING=0` it was 996,899 bytes. The 32.15 MiB difference is close
to the 32 MiB of receive buffers: eight rings, each with 256 buffers of 16 KiB
in `src/rpc/uring_io.cpp`. Include this startup cost once when planning capacity.
