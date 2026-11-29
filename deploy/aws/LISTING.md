# Marketplace listing text

Copy each block between `---` lines directly into the AWS Marketplace listing
form (README step 7). Field limits come from the Catalog API for AMI products;
run `check-listing` at the bottom to verify lengths.

The listing is free (buyers pay AWS for compute only; no seller tax or bank
details required).

Only claims backed by code, docs, or recorded benchmarks are included:

- **Restart (page cache, 8-core / 16-thread AMD Zen 4 single CCD):** 10M keys
  (818 MB across 17 shard files of ~50 MB) loaded in 0.491 s (~20M keys/s) and
  answered `PING` in 0.55 s; RSS 1.02 GB after load (1.04 GB after fill); fill
  1.70M SET/s, `SAVE` 0.46 s. An earlier 11.3M-key startup run took 0.75 s end
  to end. Cold EBS loads are bound by volume read throughput.
- **Throughput, ordered keys (high-power mode, same Zen 4, `memtier_run.sh s373
  ./barchd yes 10 6`, 6 threads x 16 clients, pipeline 50, 10 s):** 8,327,722
  ops/s at 1:10 SET:GET (7,570,652 GET/s, 757,070 SET/s), p50 0.551 ms, p99
  1.031 ms, p99.9 2.431 ms, fill 3,090,199 SET/s, 10M x 64-byte keys in 1.31 GB
  RSS. Uses default `ordered_keys=yes` + `hybrid_keys` with
  `internal_shards=373` (default 17). Standard power mode measured 8,023,641 ops/s
  (p50 0.575 ms, p99 1.143 ms).
- **Throughput, hash-only (`ordered_keys=no`, `internal_shards=373`):**
  8,200,173 ops/s at 1:10 SET:GET (7,454,698 GET/s, 745,475 SET/s), p50
  0.559 ms, p99 1.039 ms, p99.9 2.479 ms, fill 5,683,516 SET/s, 1.02 GB RSS.
  Power mode was not recorded, so the listing cites only its memory footprint.
- **Commands:** `RANGE`, standalone `COUNT` (not `RANGE ... COUNT`), and
  non-blocking `KEYS` (`docs/index.html`).
- **Omitted:** clustering (reserved for a paid edition), WASM (`ADD_WASM=OFF`
  by default), unverified 70% RAM claim, `STARTTX` (command is `BEGINTX`),
  Prometheus `/metrics`, Docker image, and Postgres miss-fill (the AMI builds
  `barchd` without `libpq-dev`, so `foreign=postgres` is off).
- **Trademark:** "Redis" is a trademark of Redis Ltd. It is omitted from the
  title and used only to name the wire protocol.

## Product title (max 72)

---
BARCH: Fast-Restart Ordered Cache with Postgres CDC
---

## Short description (max 1,000; kept under 350)

---
BARCH is a Redis-protocol cache that reloads 10M keys from disk in under 0.5 s and serves over 8M ops/s. Keys stay sorted for RANGE, exact COUNT, and non-blocking KEYS, with built-in Debezium Server for Postgres/RDS CDC without database extensions.
---

## Long description (max 5,000)

---
BARCH is a key-value cache and data server that speaks RESP2 and RESP3, so it works with your existing Redis clients and redis-cli (including HELLO/AUTH, blocking pops, HSCAN, ZRANGESTORE, and MSETNX).

Fast warm restarts
BARCH persists data in sharded files and loads them in parallel on startup. On an 8-core AMD Zen 4 (with files in the page cache), it loaded 10 million keys in 0.49 s (~20M keys/s) and answered its first command in 0.55 s. Reboots, upgrades, and Spot replacements come back warm instead of hitting your database with a cold-cache spike.

High throughput with low latency
On the same 8-core Zen 4 (high-power mode, 373 shards, default ordered keys), BARCH served 8.3M ops/s at a 1:10 SET:GET mix (7.6M GET/s) with 0.55 ms p50 and 1.03 ms p99 latency. Ten million 64-byte keys fit in 1.3 GB of RAM with ordering enabled, or 1.0 GB with ordering turned off.

Sorted keys, secondary indexes, and safe inspection
Keys are stored in a hybrid adaptive radix trie plus hash index. Run RANGE lower upper to read a key range or COUNT lower upper for an exact count without transferring keys or maintaining separate sorted sets. Secondary indexes are built in, and KEYS runs without blocking other clients so you can inspect keyspaces live in production.

Serializable and pessimistic transactions
Group multi-key writes with BEGINTX, COMMITTX, and ABORTTX (or MULTI/EXEC) for serializable transactions with group commits. Pessimistic transactions support key and range locks, deadlock detection, GETFORUPDATE/MGETFORUPDATE, and savepoints.

Built-in Postgres CDC
Debezium Server comes pre-installed (off by default) and connects to Amazon RDS, Amazon Aurora, or self-managed Postgres over standard logical replication—no Postgres extensions required. A per-table mapping file controls whether changes write JSON values or delete keys for reload. INSERT, UPDATE (including primary key changes), DELETE, and TRUNCATE are applied in order through an on-disk queue.

Server-side Luau, built-in services, and Git sync
Write custom commands in sandboxed Luau with per-function deadlines, native AOT compilation (--!native), simdjson, NumKong vector/matrix math, and SIMD column kernels (barch.vec). Stored functions can expose custom RESP commands, HTTP and WebSocket routes (with server push), durable at-least-once queues, and UTC cron jobs, plus make outbound HTTP, RESP, and SMTP calls. Deploy and pin packages directly from Git with FUNCTIONS SYNC.

Durability, storage engines, and extras
Enable a per-space append-only change log (AOF) with configurable durability (none, timer, each, or bytes) and replay on startup. Saves stream from frozen pages without blocking reads, and ROLLBACK restores prior snapshots and logs. BARCH also includes memory-mapped arenas (with cgroup memory limits), zstd dictionary compression, runtime config changes, traffic recording and replay, a file store (servable over HTTP), a transactional graph store, S3 keyspace backup, and vector search.

Security and supported architectures
First boot generates a random admin password, and unauthenticated clients can only run AUTH. No secrets are baked into the image, and SSH accepts keys only. Available for x86-64 (AVX2: Intel Haswell, AMD Zen, or newer) and arm64 (AWS Graviton2 or newer).

Open source under the MIT license: https://github.com/tjizep/barch
---

## Highlights (1 to 3)

---
Fast warm restarts & 8.3M ops/s: loads 10M keys in 0.49 s in parallel, avoiding cold-cache spikes after reboots or Spot replacements.
---

---
Sorted keys out of the box: run RANGE, exact COUNT without transferring data, and non-blocking KEYS using your existing Redis clients.
---

---
Built-in Postgres CDC: pre-installed Debezium Server syncs or invalidates keys from Postgres, RDS, or Aurora via logical replication with no DB extensions.
---

## Search keywords (max 15, each max 50)

---
fast restart
warm cache
postgres cache
rds cache
aurora cache
change data capture
debezium
cache invalidation
ordered keys
range query
radix tree
key-value store
redis protocol
graviton
low memory
---

## Categories (max 3)

The form gives a fixed list. Pick the nearest to these, in this order:

- Databases.
- Caching, or Storage if there is no Caching.
- Data integration or streaming, if offered. Otherwise leave it empty.

## Pricing

Free. Software price 0 for every instance type, in every region offered.

## Instance types

Offer any type with AVX2 (x86-64) or Graviton2 or later (arm64). Recommended,
and the two that were test-launched:

- x86-64: `m7a.large`
- arm64: `t4g.small`

Debezium Server runs on Java with no heap limit set. CDC was tested on the
m7a.large (8 GiB) only. A small type such as the t4g.small (2 GiB) has not been
tried with Debezium on, so don't recommend it for CDC until it has.

## EULA

The MIT license from `LICENSE-MIT`, as a custom EULA. The image also holds
Debezium Server (Apache 2.0), OpenJDK 21 (GPLv2 with the Classpath exception)
and Ubuntu packages under their own licenses.

## Usage instructions (max 4,000)

The text of `USAGE.md`, as it is.

## Support

---
Documentation and source: https://github.com/tjizep/barch
Report problems: https://github.com/tjizep/barch/issues
---

## Security group

- TCP 22 from the buyer's admin CIDR. SSH.
- TCP 14000 from the buyer's application CIDR. barchd, Redis protocol, not
  encrypted.

## AMI version details

| Field | x86-64 | arm64 |
| --- | --- | --- |
| AMI | `ami-0e3302025062bdc9a` | `ami-0acd3bfa416947f19` |
| OS | Ubuntu 24.04 | Ubuntu 24.04 |
| User name | `ubuntu` | `ubuntu` |
| Scanning port | 22 | 22 |
| Ingestion role | `arn:aws:iam::208041906338:role/AWSMarketplaceAmiIngestion-barch` | same |

Release notes for the version: barchd 0.5.8 (tag v0.5.8b), Debezium Server
3.7.1, Ubuntu 24.04 patched at build time.

## check-listing

From this folder:

    python3 - <<'EOF'
    import re
    t = open('LISTING.md').read()
    f = dict(re.findall(r'^## (.+?)\n\n---\n(.*?)\n---', t, re.S | re.M))
    for name, lim in [('Product title', 72), ('Short description', 1000),
                      ('Long description', 5000)]:
        k = next(x for x in f if x.startswith(name))
        print(name, len(f[k]), '/', lim)
    print('usage', len(open('USAGE.md').read()), '/ 4000')
    hl = re.search(r'## Highlights.*?\n(.*?)\n## ', t, re.S).group(1)
    print('highlights', [len(h) for h in re.findall(r'---\n(.*?)\n---', hl, re.S)])
    kw = re.search(r'## Search keywords.*?---\n(.*?)\n---', t, re.S).group(1)
    kw = kw.split('\n')
    print('keywords', len(kw), '/ 15, longest', max(map(len, kw)), '/ 50')
    EOF
