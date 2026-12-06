# Release v0.5.8b 2026-11-27

## New Features

### Clustering
1. Raft replication per key space, built on NuRaft, with gossip membership. It includes snapshots, learners, leader leases, follower reads and request routing.
2. A space can be split over several Raft groups, and a group can be split while the cluster runs.
3. Every write to a replicated space either goes through its log or is refused. This covers FS, GRAPH, LOADFS, LOADKEYS, KSPACE, queues, users, FLUSHALL, bulk loads and stored functions that write.
4. Locks with fencing tokens. Raft over TLS.
5. `RETRIEVE` copies a key space from another barch. Replication reconnects on its own, keeps order and refuses gaps, across restarts too.
6. A docs article on running a barchd cluster.

### Transactions
1. `BEGINTX`, `COMMITTX` and `ABORTTX` give serializable transactions. They work across split groups, in Raft spaces and in spaces without Raft.
2. Pessimistic transactions with key and range locks, deadlock detection, and `GETFORUPDATE` / `MGETFORUPDATE`.
3. `MULTI`/`EXEC` runs as a transaction.
4. Luau gets `barch.tx.run` and savepoints. GRAPH works inside transactions.
5. Group commits. `INFO transactions` lists open and waiting transactions.

### Redis compatibility
1. RESP3, `HELLO` with `AUTH`, `CLIENT LIST`/`INFO`, Redis `CONFIG` names, Redis `PING`. Command names are no longer case sensitive.
2. Redis's string, keyspace, hash, expire, zset and list test suites now run against barch, and what they found is fixed.
3. New commands: `INCRBYFLOAT`, `HSCAN`, `ZREVRANK`, `ZREMRANGEBYRANK`, `ZRANGESTORE`, `BZPOPMIN`/`BZPOPMAX`, blocking list pops, `ZCOUNT`, and the list moves.
4. `SET NX`/`XX` work. `MSETNX` is atomic. `WRONGTYPE` errors. Expiry uses unix time.

### Stored functions
1. User-defined Luau commands: `SETF`, `GETF`, `CALLF`, `KEYSF`, `REMF`, `FUNCTIONS`. Each function has its own deadline and time slice. `--!native` compiles a function to native code.
2. Stored WASM functions.
3. Luau libraries:
   - simdjson
   - NumKong vectors and matrix multiply
   - `barch.vec` column kernels for AVX2 and AVX-512
   - `barch.uuid` (v7), `barch.time`, getJson/setJson, dictionaries, store cursors
4. Outbound `http.request`, a RESP client and SMTP mail.
5. Service functions. A stored function can define `service()`, which returns a table that says what the function serves. barch reads it at `SETF`, and a rescan picks up new or removed ones. The older name, `transport()`, still works. A WASM module declares a `transport` in its `barch` section. The `kind` picks the service:
   - `resp` exposes RESP commands from one function key. Each command has its own ACL categories and arity, checked at `SETF`. `FUNCTIONS COMMANDS` lists them.
   - `queue` takes durable messages from `QUEUE PUSH` or `barch.queue()` and hands each to a stored function, at least once.
   - `cron` calls a stored function on a schedule, set by `every` or a cron line, in UTC.
   - `http`, `resource`, `files` and `websocket` serve HTTP routes (Crow) and WebSocket routes with server push.

   Queue and cron declarations live in the `configuration` space. On a replicated space only the leader runs them, through the space's log.
6. Lightweight CI from git. `barchd -g` or `FUNCTIONS SYNC` installs a repository, and barch then polls it. Each new commit runs `hooks.before`, applies the repository's `package.luau` (space settings, dependencies, imports, HTTP server), then runs `hooks.after`. `FUNCTIONS STATUS` reports each sync. A repository can be pinned to a commit, and libraries are kept by commit, so two packages can pin different versions of one library.

### Storage and server
1. `barchd`, barch as a standalone program. It has `--bind` and `-g`/`--from-git`, shows its build time, and says what and where when it crashes.
2. A file store (`FS`, `DIR`, `LOADFS`, `LOADKEYS`), which can be served over HTTP.
3. A graph store (`GRAPH`, and `barch.graph` in Luau). It's a file store whose paths are edges, so `LINK` lets one node answer at several paths. It works in transactions and in Raft spaces.
4. Coalesced foreign sources. A space can fill a local miss from MySQL, Postgres or a Luau script, and the caller waits for the fill. Misses for the same key share one query, so a cold key can't cause a stampede. A hit is stored as a normal key. A miss at the source is cached as a tomb, which can expire after `missing_ttl`. Connections are pooled, and `INFO FOREIGN` reports queries, misses, waiters and coalesced calls. A file source fills the file store the same way.
5. A change log (AOF) you can turn on per space. Durability is none, timer, each or bytes. The log replays on load.
6. Streaming save and load of a whole space. Saves read from frozen pages, so the space keeps answering. `ROLLBACK` restores the files and the change log.
7. Ordered range sharding, and per-shard statistics.
8. Arenas can map their pages from a named file, and can run with only half the data in memory. A cgroup memory limit can be set.
9. Secondary indexes. The hybrid ART plus hash index is now the default. Compression and `fs_chunk_size` are set per space.
10. Traffic recording and replay.

### Performance
1. Pipelined GETs run as one batch. MGET groups keys by shard. A SET finds its insert slot during the lookup. Shared atomics on the hot path are gone.
2. The Raft log syncs in the background. A write waiting on Raft no longer holds its RESP thread.

### Platforms and CI
1. Windows builds, including Python, the MySQL and PostgreSQL clients, and WASM. Arch Linux and Fedora builds.
2. CI runs TSan, ASan, cluster and coverage jobs, and the tests run in parallel.

## Fixes
1. An out-of-bounds read in both glob matchers.
2. Each element after the first of a remote reply was decoded one byte late.
3. `lower_bound` and `RANGE` dropped keys. A node's prefix length wrapped at 256. A node48 lower bound went into the wrong child.
4. A use-after-free on sessions the collector retires, and one at shutdown.
5. `SAVE` on a hash-sharded space could lose writes from the change log. A shard's two files are now saved and synced as a pair.
6. LRU eviction never set its bit, so it wasn't LRU. LFU evicted nothing. Volatile policies now take only keys that have an expiry.
7. Blocking and parked clients: lost wakes, double answers, missed disconnects, and an io thread that spun.
8. A big pipeline of GETs broke the RESP stream. A client that pipelines faster than it reads no longer grows the server's memory.
9. Many data races found by TSan in the tree, the allocator, the statistics and the latches.
10. A GCC 13 miscompile under TSan in the AVX-512 i16 compare.
11. Tests use no sleeps or timing thresholds. Configure pins its dependencies.
12. HTTP Server startup race/sequence violation.
    
# Release v0.5.7b 2026-05-09

## New Features

1. Show port on startup for tcp and ssl connections (v0.5.7b 2026-03-27)
2. Align some structs to cache lines (v0.5.7b 2026-03-27)
3. performance improvements 3-7% overall by reducing CPU use (v0.5.7b 2026-03-28)
4. further perf improvements, about 3% in parser and asynch io (v0.5.7b 2026-04-10)
   - async perf by adding session close thread and reducing shared pointer atomic increments
5. use a5 hash for shard selection (v0.5.7b 2026-04-16)
6. increase shard count (v0.5.7b 2026-04-16)
7. Add more explanatory README.md to examples for the overture python example (Release v0.5.7b 2026-04-23)
8. Add `SCAN` function with `COUNT` and `MATCH` parameters (v0.5.7b 2026-05-05)
9. Add nested array support (v0.5.7b 2026-05-05)
10. Add alt source support to `SCAN` (v0.5.7b 2026-05-08)
11. improve scan algorithm (v0.5.7b 2026-05-08,2026-05-09)

## Fixes
1. Add shard count check for `SPACES DEPENDS dest ON src` command (v0.5.7b 2026-03-29)
2. Fix `maintenance_cycles` counter to increment only when all shards have been processed (v0.5.7b 2026-05-05)
3. Fix `SCAN` iterator offset bug (v0.5.7b 2026-05-06)
4. Fix `SCAN` incompatibility (v0.5.7b 2026-05-06)

# Release v0.5.6b 2026-03-15

## New Features

1. Further improvements in glob performance (v0.5.6b 2026-02-09)
2. modify builds to produce valgrind compatible code (debug only) (v0.5.6b 2026-02-10)
3. ability to restart server to listen on new port while running by changing port or interface via
  `CONFIG SET server_binding` or `server_port`
4. add `ASYNCH` option to `START` function to restart server on the fly without causing deadlock errors 
   - downside is that server may not be started when function exits (v0.5.6b 2026-02-11)
5. Add some of the `INFO commandstats` as well as per command stats `INFO commandstats [Command]` like
   `INFO commandstats GET` for instance (v0.5.6b 2026-02-16)

## Fixes
1. Make `STOP` asynch only when called from a remote interface that runs through the internal server (v0.5.6b 2026-02-13)
2. fix release build optimizations 5% improvement (v0.5.6b 2026-02-14)
3. fix minor arg issue with `START` (v0.5.6b 2026-02-14)
4. fix overflow hash accidentally modified (v0.5.6b 2026-02-15)
5. Remove -Ofast release build parameter it may cause issues with floats (v0.5.6b 2026-02-16)
6. fix lock type in `EXPIRE` (v0.5.6b 2026-03-14)
7. fix lock type in `LB` and `UB` (v0.5.6b 2026-03-14)
8. fix update release doc (v0.5.6b 2026-03-14)

# Release v0.5.5b 2026-02-06

## New Features

1. add `max_resp_connections` variable to limit RESP connection count (v0.5.5b 2026-02-04) 
2. Improve `KEYS` and `VALUES` performance (v0.5.5b 2026-02-04)

# Fixes
1. SSL Config files not configurable (v0.5.5b 2026-02-04)
2. cmake version was wrong (v0.5.5b 2026-02-06)

## New Features

# Release v0.5.4b 2026-02-04

## New Features

1. `EXISTS` function also uses static bloom filter when available (v0.5.3b 2026-02-01)
2. `KEYS` command work with rendered composites and numerical keys as well (v0.5.3b 2026-02-02)
3. improve thread safety for page iterations (v0.5.4b 2026-02-03)
4. honor dependant source for glob and other scanning operations (v0.5.4b 2026-02-03)
5. `KEYS` and `VALUES` wont block or force short lived operations to buffer or block (v0.5.4b 2026-02-04)

# Release v0.5.2b 2026-02-01

## New Features

1. reduce internal write latency by 10% (v0.5.1b 2026-01-28)
2. make app/pre-pend work like redis (v0.5.1b 2026-01-28)
3. let errors map to 0 for integers in swig interfaces, like bools (v0.5.1b 2026-01-28)
4. display better connection info (v0.5.1b 2026-01-30)
5. add `LENGTH` function `LENGTH a` will return the length in bytes of the value of key `a` or `(nil)` if it does not exist(v0.5.1b 2026-01-30)
6. improve saving logic and add active lock statistics (v0.5.1b 2026-01-31)
7. reads don't block while saving anymore (v0.5.1b 2026-01-31)

## Fixes

1. compression on pre/ap-pend never actually compressed (for better or worse) (v0.5.1b 2026-01-30)
2. compression flag was not always stored which may lead to data errors (v0.5.1b 2026-01-30)
3. compression flag was cleared by defrag (v0.5.1b 2026-01-30)
4. use venv for python install and tests (v0.5.1b 2026-02-01)
5. improve build instructions for `README.md` file (v0.5.2b 2026-02-01)
6. improve build messages to confirm what has been built (v0.5.2b 2026-02-01)
7. fix dates in `RELEASES.md` (v0.5.2b 2026-02-01)

# Release v0.5.0b 2026-01-28

## New Features
1. improve conversions (v0.4.3.3b 2026-01-05)
2. add per key space configuration in the `configuration` key space (v0.4.3.3b 2026-01-06)
   currently only `shards` or shard count is configurable
   ```redis
      SELECT configuration
      SET mys.shards 1
      SELECT mys
      SET foo bar
      SELECT configuration
      GET mys.shards
   ```
3. add python/hints example (v0.4.3.3b 2026-01-06)
4. add multi key operations (v0.4.3.3b 2026-01-08)
   `SET "123 abc"` will create a key composed of a number and a string
   `SET "word 12"` can for instance be used to store a text index entry uniquely
5. add `ordered` to per space configuration (v0.4.3.3b 2026-01-10)
6. improve allocation (v0.4.3.3b 2026-01-10)
7. add large geo coding example (v0.4.3.3b 2026-01-12)
8. add standalone RESP server in python example - with messages passed using lbpop (v0.4.3.3b 2026-01-12)
9. rework replication (v0.4.3.3b 2026-01-13)
10. performance improvements (v0.4.3.3b 2026-01-14)
11. example improvements (v0.4.3.3b 2026-01-14)
12. add local socket support, just start with unix socket (i.e. `/tmp/barch') on port 0 (v0.4.3.3b 2026-01-17)
13. add luajit build support interfaces are suitable of for openresty and nginx (v0.4.3.3b 2026-01-17)
14. add java build and tests (v0.4.3.3b 2026-01-18)
15. multi thread buffer opt using KeyValue::put (v0.4.3.3b 2026-01-18) 
16. improve java example (v0.5.0b 2026-01-21)
17. improve memory defragmentation (v0.5.0b 2026-01-24)
18. 2x improve memory defragmentation (v0.5.0b 2026-01-26)
19. improve load speed and memory use  (v0.5.0b 2026-01-27)
20. add firstKey (min) and lastKey (max) functions  (v0.5.0b 2026-01-27)
21. improve java example to show various performance parameters and their impact (v0.5.0b 2026-01-28)

## Fixes
1. fix conversions (v0.4.3.3b 2026-01-05)
2. fix bloom filter bug when dependency is active (v0.4.3.3b 2026-01-06)
3. fix conversion bugs (v0.4.3.3b 2026-01-09)
4. fix multi key operations (v0.4.3.3b 2026-01-10)
5. fix string trimming (v0.4.3.3b 2026-01-10)
6. fix string decoding (v0.4.3.3b 2026-01-12)
7. fix `APPEND` and `PREPEND` functions (v0.4.3.3b 2026-01-12)
8. fix `INCR` and `INCRBY` edge cases, incl rollover/under (v0.4.3.3b 2026-01-13)
9. fix ordered flag (v0.4.3.3b 2026-01-19)
10. fix ordered flag (v0.4.3.3b 2026-01-19)
11. fix 0 after key (usually not a problem unless memory init is switched off) (v0.5.0b 2026-01-21)
12. fix race condition leading to double free (v0.5.0b 2026-01-25)
13. fix save when hash table is used (v0.5.0b 2026-01-26)
14. fix write lock timeouts to be less dangerous (v0.5.0b 2026-01-27)
15. fix error translation (v0.5.0b 2026-01-27)

# Release v0.4.3.2b 2026-01-05

## New Features
1. make replication shard count agnostic (v0.4.3.0b 2026-12-28)
2. add debug replication mode (v0.4.3.0b 2026-12-28)
3. Improve parser speed on micro-benchmarks (v0.4.3.2b 2026-01-02)
4. calculate default max memory to be 3/4 of physical memory (Release v0.4.3.2b 2026-01-05)

## Fixes
1. fix string push along with `CLIENT INFO` (v0.4.3.0b 2026-12-29)
2. hash test did not test hash (v0.4.3.0b 2026-12-29)
3. remove unused code (v0.4.3.1b 2026-12-30)
4. fix incr/decr for doubles (v0.4.3.1b 2026-12-30)
5. fix memcpy/buffer overflow bug (v0.4.3.2b 2026-12-31)

# Release v0.4.2.6b 2026-12-23

## New Features
1. Autodetect the appropriate shard count for the current platform
2. Improved docs
3. Publish binaries to pipeline builds
4. Memory use improvements for small caches
5. add a test coverage report
6. improve eviction algorithm

## Fixes
1. race condition in hash queries
2. fix a large key bug introduced in v0.4.2.0b

# Release v0.4.2.1b 2025-12-18

## New Features

1. Allocation improvement in multi, exec work flow (Release v0.4.2.0b 2025-12-14)
2. Improved `RANGE` function. Much reduced latency if count is specified (Release v0.4.2.1b 2025-12-17)
   - lets say `RANGE k0000001 k3333333` contains many keys then `RANGE k0000001 k3333333 10` will return much sooner  
   - uses a shard striated algorithm
3. Add some more build and version info to `INFO SERVER` (Release v0.4.2.1b 2025-12-18)
                     
## Fixes

1. Fix multi, exec allocation bug. sorry people (Release v0.4.2.0b 2025-12-14)
2. Some defaults where empty (Release v0.4.2.0b 2025-12-14)
3. Cleanup unused stats variables (Release v0.4.2.1b 2025-12-17)

# Release v0.4.0.1b 2025-12-02

## New Features

1. ZSTD Dictionary Compression
   - Use `SET CONFIG compression zstd` (port 14000) or `SET CONFIG B.compression zstd` on the valkey port
   - You can use `valkey-server --port 7777 --loadmodule _barch.so` which will put valkey on port 7777 and barch on port 14000
   - Use `TRAIN "SOME DATA"` to add samples for training the dictionary, should be at least five (5)
   - See test/test_data.py for generating some training data - training isn't required though you can just enable compression
   - Use `TRAIN` (no parameters) to complete training and save the trained dictionary - this is used to compress all data 
   - If training data does not exist barch will use the values as training data and save a dictionary automatically

## Fixes

1. Set shards to more sane values and increase maximum object size

# Release v0.3.4.20b 2025-11-27

## New Features

1. Add `BLPOP` and `BRPOP` for lists (v0.3.4.3b 2025-11-11)
2. Add lock timeouts (for potential deadlocks) (v0.3.4.7b 2025-11-13)
3. Add `RPUSH` and `RPOP` (Release v0.3.4.8b 2025-11-13)
4. Add `DEL`(v0.3.4.10b 2025-11-14)
5. Allow changing the order during a merge (v0.3.4.11b 2025-11-14)
6. improve hash resize (v0.3.4.11b 2025-11-14)
7. Make `RANGE`,`VALUES`,`KEYS` asynch so that they cannot overwhelm the server (v0.3.4.16b 2025-11-20)
8. Add simple atomic durability to avoid data corruption (v0.3.4.16b 2025-11-21)
9. Improve high thread count performance by reducing contention (Release v0.3.4.17b 2025-11-24)
10. Improve performance (Release v0.3.4.18b 2025-11-26)
11. Add real `SELECT` support with `SELECT 0` (v0.3.4.20b 2025-11-27) 

## Fixes

1. Add a smidgen of static analysis to builds
2. refactor `caller` vm
3. improve test build (v0.3.4.3b 2025-11-11)
4. fix intermittent crash when module gets unloaded (v0.3.4.5b 2025-11-12)
5. fix potential race condition in b[r,l]pop (v0.3.4.7b 2025-11-12)
6. refactor locking (v0.3.4.7b 2025-11-13)
7. fix file extension init bug, causing data to not load (v0.3.4.9b 2025-11-14)
8. Fix timeout on B*POP (v0.3.4.10b 2025-11-14)
9. config initializers  (v0.3.4.11b,v0.3.4.12b,v0.3.4.14b 2025-11-14,2025-11-15)
10. move to C++ 20  (v0.3.4.12b 2025-11-15)
11. fix leaf size bug when key >= 256 bytes (v0.3.4.15b 2025-11-17)
12. update readme (v0.3.4.15b 2025-11-20)
13. forgot to add `VALUES` (v0.3.4.16b 2025-11-20)
14. Fix stop time (Release v0.3.4.17b 2025-11-24)
15. Fix loading due to random gen init issue (Release v0.3.4.19b 2025-11-24)

# Release v0.3.4.2b 2025-11-06 (v0.3.4.5b 2025-11-12)

## New Features

1. Added server_port configuration, 0 disables server if required (v0.3.4.1b 2025-10-01)
2. Improve client replication io (v0.3.4.1b 2025-10-07)
3. Make server replication asynch and faster (v0.3.4.1b 2025-10-08)
4. server replication can be called multiple times per connection (v0.3.4.1b 2025-10-08)
5. add shard info `INFO SHARD [key]|[#(shard number)]` (v0.3.4.2b 2025-11-05)
   - `INFO SHARD 1` returns shard info for key `1`
   - `INFO SHARD #1` returns shard info for shard number 1
   - `INFO SHARD ##1` or `#ABC` returns shard info for key `##1` or `#ABC`
6. add key space support with these new api's key space name's should match `[0-9,A-Z,a-z,_]+` 
   - `SPACES USE ksname` the named keyspace is made the current store for all other API's, a new keyspace will be empty
   - `SPACES UNLOAD ksname` all memory used by named key space is cleared except if it's in use
   - `SPACES` returns a list of loaded key spaces and their sizes
   - total count in the entire db of all shards in all key spaces
     `SIZEALL`
   - save and clear all key spaces
     `CLEARALL`
     `SAVEALL`
   - Key space operators:
   - `SPACES DEPENDS {depend[e|a]nt key space} ON {source key space name} [STATIC]`
     Let a key space depend on a list of one or more source key spaces (dependant missing keys are resolved in source)
     keys are added to the dependent and not propagated to the source
   - `SPACES RELEASE {depend[e|a]nt key space} FROM {source key space name}`
     release a source from a dependent
   - `SPACES DEPENDANTS {key space name}`
     list the dependants
   - `SPACES DROP {key space name}`
       delete keyspace files when there's no more references to it or on program exit
   - `SPACES MERGE {depend[e|a]nt key space} [INTO {source key space name}]`
      Merge a dependent named key space to its sources or any other random key space 
   - `SPACES OPTION [SET|GET] ORDERED [ON|OFF]` sets the current key space to ordered or unordered, option is saved in key space shards
   - `SPACES OPTION [SET|GET] LRU [ON|OFF|VOLATILE]` sets the current key space to evict lru
   - `SPACES OPTION [SET|GET] RANDOM [ON|OFF|VOLATILE]` sets the current key space to evict randomly
   - Key Space random access i.e. `myspace:SET a spaced` or `:GET a` -> `(nil)` or `myspace:GET a` -> `"spaced"`
   - `KSPACE EXIST {key space name} return `1` if space exists else `0`
8. add optional extra part to storage for future backwards compatibility (v0.3.4.2b 2025-11-05)
9. Prevent the `KEYS` command from bringing down a server by allowing only one match using the reserved glob thread group (v0.3.4.2b 2025-11-05)
   So keys is still fast but can not bring down a server (v0.3.4.2b 2025-11-05)
10. `VALUES` match all values in the db against a glob pattern while (v0.3.4.2b 2025-11-05)
11. Added `CLIENT INFO` command - for resp interface only (v0.3.4.2b 2025-11-05)
12. Added `MULTI` command - for resp interface only (transaction support in redis style) (v0.3.4.2b 2025-11-05)
13. Key Space access i.e. `myspace:SET a spaced` (v0.3.4.2b 2025-11-05)
14. Reduce thread count

## Fixes

1. Fix bugs in sharding and replication logic (v0.3.4.1b 2025-10-08)
2. Fix potential network stats bugs (v0.3.4.1b 2025-10-08)
3. RPC Cleanup (v0.3.4.1b 2025-10-09)
4. Shard and Tree Cleanup (v0.3.4.2b 2025-10-14)
5. Thread and memory cleanup (v0.3.4.2b 2025-10-24)
6. Add key space name to rpc and repl (v0.3.4.2b 2025-10-24)
7. fix route test (v0.3.4.2b 2025-10-27)
8. parser case insensitivity (v0.3.4.2b 2025-10-28)

# Release v0.3.3.32b 2025-09-24

## New Features

1. Added `UINCR`, `UINCRBY`, `APPEND` and `PREPEND` (0.3.3.1b 2025-08-01)
2. Unsigned 64-bit integer support (64-bit signed already there) (0.3.3.1b 2025-08-01)
3. Improve parser and call performance (0.3.3.1b 2025-08-01)
4. Added io_context per server thread to try and reduce locking (0.3.3.3b 2025-08-02)
5. improve concurrency (0.3.3.3b 2025-08-02)
6. increase shards to improve write concurrency and performance (0.3.3.4b 2025-08-04)
7. use io_uring for resp socket operations (0.3.3.9b 2025-08-14)
8. general performance improvements (0.3.3.9b 2025-08-14)
9. jump cache to improve read performance (0.3.3.9b 2025-08-16)
10. reduce memory use by 10-15% (0.3.3.9b 2025-08-16)
11. improve update performance 8-15% (0.3.3.14b 2025-08-20)
12. add unordered only mode (unordered_keys config) (0.3.3.15b 2025-08-23)
13. add overflow hash to reduce memory consumption (unordered_keys config) (0.3.3.16b 2025-08-24)
14. buffer some statistics to improve concurrency (0.3.3.16b 2025-08-27)
15. improve write throughput by 80% using lockfree queue (moodycamel) (v0.3.3.19b 2025-09-01)
16. support up to 256 kb key and value size (v0.3.3.25b 2025-09-8)
17. rework and improve lru algorithm (v0.3.3.28b 2025-09-13)
18. add queue statistics (v0.3.3.29b 2025-09-15)
19. add `H` flag to insert into hash (`GET` works without a flag) (v0.3.3.29b 2025-09-16)

## Fixes

1. Readme instructions for docker
2. expose valkey and flask simultaneously
3. fix potential crash in resp parser due to temporary
4. improve code
5. fix stats not saving anymore (0.3.3.6b 2025-08-06)
6. remove performance bug in lowerbound (0.3.3.7b 2025-08-08)
7. fix resp reply string type for keys (not simple string anymore) (0.3.3.8b 2025-08-10)
8. fix auth read race condition (0.3.3.10b 2025-08-17)
9. improve jump cache retention (0.3.3.11b 2025-08-18)
10. fix jump cache race condition (0.3.3.12b & 0.3.3.13b 2025-08-19)
11. fix use after free issue introduced by jump table during updates (0.3.3.16b 2025-08-26)
12. fix release date doc (0.3.3.16b 2025-08-27)
13. fix hash size reporting (0.3.3.16b 2025-08-27)
14. remove mixed hash art - it crashes - art and hash operates separately (0.3.3.17b 2025-08-29)
15. fix loading issue (0.3.3.18b 2025-08-30)
16. fix insert thread ap bug (0.3.3.20b 2025-09-02)
17. improve eviction tests (0.3.3.21b 2025-09-02)
18. improve io uring throughput and latency (0.3.3.22b 2025-09-02)
19. potential fix modify flag in allocator (0.3.3.23b 2025-09-04)
20. hash->queue server rename and modularize. (0.3.3.23b 2025-09-04)
21.  remove thread_local's (0.3.3.23b 2025-09-06)
22.  fix stats vars (0.3.3.23b 2025-09-06)
23. use asio for resp again (0.3.3.24b 2025-09-07)
24. improve hash perf a bit (0.3.3.24b 2025-09-07)
25. fix the issue with last page eviction (0.3.3.25b 2025-09-08)
26. handle dequeue issue with empty keys (also add test) (0.3.3.26b 2025-09-09)
27. switch off memory overflow check in auth db which can lead to unexpected failures when memory is too low(0.3.3.27b 2025-09-10)
28. fix low memory check and test (0.3.3.27b 2025-09-10)
29. fix oom checks (v0.3.3.28b 2025-09-13)
30. fix lru bug with hash table (v0.3.3.28b 2025-09-14)
31. fix rpc bug with hash table (v0.3.3.28b 2025-09-14)
32. fix rpc error handling (v0.3.3.30b 2025-09-17)
33. improve rpc code (v0.3.3.30b 2025-09-18)
34. fix route/cluster test (v0.3.3.30b 2025-09-18)
35. fix lock-free queue order and test (2x yay) (v0.3.3.30b 2025-09-19)
36. disable update queue for now (v0.3.3.30b 2025-09-21)
37. Use simpler circular queue  (v0.3.3.31b 2025-09-22)
38. finalize circular queue  (v0.3.3.32b 2025-09-24)

# Release v0.3.3.7b 2025-08-08

## New Features

1. Added `UINCR`, `UINCRBY`, `APPEND` and `PREPEND` (0.3.3.1b 2025-08-01)
2. Unsigned 64-bit integer support (64-bit signed already there) (0.3.3.1b 2025-08-01)
3. Improve parser and call performance (0.3.3.1b 2025-08-01)
4. Added io_context per server thread to try and reduce locking (0.3.3.3b 2025-08-02)
5. improve concurrency (0.3.3.3b 2025-08-02)
6. increase shards to improve write concurrency and performance (0.3.3.4b 2025-08-04)

## Fixes

1. Readme instructions for docker
2. expose valkey and flask simultaneously
3. fix potential crash in resp parser due to temporary
4. improve code
5. fix stats not saving anymore (0.3.3.6b 2025-08-06)
6. remove performance bug in lowerbound (0.3.3.7b 2025-08-08)

# Release v0.3.3.5b 2025-08-04

## New Features

1. Added `UINCR`, `UINCRBY`, `APPEND` and `PREPEND`
2. Unsigned 64-bit integer support (64-bit signed already there)
3. Improve parser and call performance
4. Added io_context per server thread to try and reduce locking
5. improve concurrency
6. increase shards to improve write concurrency

## Fixes

1. Readme instructions for docker
2. expose valkey and flask simultaneously
3. fix potential crash in resp parser due to temporary

# Release v0.3.3.1b 2025-08-01

## New Features

1. Added `UINCR`, `UINCRBY`, `APPEND` and `PREPEND`
2. Unsigned 64-bit integer support (64-bit signed already there)

## Fixes

1. Readme instructions for docker
2. expose valkey and flask simultaneously
3. tweak docker a little

# Release v0.3.3.1b 2025-08-01

## New Features

1. Added `UINCR`, `UINCRBY`, `APPEND` and `PREPEND`
2. Unsigned 64-bit integer support (64-bit signed already there)

## Fixes

1. Readme instructions for docker
2. expose valkey and flask simultaneously

# Release v0.3.2.3b 2025-07-31

## New Features

1. Added `AUTH`, `ACL` with persistent db
2. Add alias for LB->FIRST and UB->NEXT

## Fixes

1. a grievous update reallocation bug was fixed
2. cleanup expired keys and release memory - adds test (also test issue 1)
3. lower bound can sometimes take very long. now returns quickly
4. update did not really work, works now
5. expiry time not added back during active defrag., now adds it back
6. do not add expired keys back during defrag.

# Release v0.3.1b 2025-07-25

## New Features

1. Added `TTL`, `COUNT`, `EXPIRE` and `RANGE` commands
2. `COUNT a b` command uses the cumulative index
3. Performance Improvements (3X throughput and 3.5x less latency than valkey)
   After 10 Million Keys where added
   Machine is 8 core AMD Zen 4 32 GiB Ram, Ubuntu 20.04
   CPU Usage 32% for Barch, 10% for Valkey and 22% for Benchmark
   BARCH Throughput
   ```
   ./valkey-benchmark -t get -r 10000000 -n 40000000 -P 12 -q --threads 3 -p 14000
   GET: rps=3314784.0 (overall: 3291016.0) avg_msec=0.118 (overall: 0.127)
   ```
   Valkey Throughput
   ```
   ./valkey-benchmark -t get -r 10000000 -n 40000000 -P 12 -q --threads 3
   GET: 1066126.62 requests per second, p50=0.519 msec
   ```
   
# Release v0.3.0b 2025-07-21 

## New Features

1. RESP interface
   Barch provides a RESP (Redis .. Protocol) interface created by the START function or barch.start(interface,port)
   This is a multi threaded asynchronous server provided by the ASIO C++ library
   Performance characteristics are excellent and latency can be 4 times less while throughput at least 2x more than valkey and redis
   (for the API's exposed i.e. SET GET HSET HGET ZADD etc)
   This allows Barch to be used by standard redis clients
   Example performance using standard valkey benchmark
```
./valkey-benchmark -t set -r 10000000 -n 40000000 -P 16 -q --threads 4 -p 14000
WARNING: Could not fetch server CONFIG
SET: 1926411.12 requests per second, p50=0.399 msec  
```
Benchmark latency can go as low as 0.07 ms using these benchmark settings (not possible with valkey or redis)
```
./valkey-benchmark -t set -r 10000000 -n 40000000 -P 1 -q --threads 4 -p 14000
WARNING: Could not fetch server CONFIG
SET: 428908.41 requests per second, p50=0.071 msec 
```
2. ASIO based rpc server on the same port as above
   This is used by the new clustering mechanisms described in the `routetest.py`

3. ROUTE, ROUTEADD, REMROUTE
   To define routes to internal shards in other servers and clients in a cluster.

4. Transparent Failure Recovery
   Cluster network or node failures recover transparently

## Fixes

1. Crash when lru enabled
2. Race condition on max page variable when data is saved
3. Missing and unsorted data in RANGE function
4. 

## Release v0.2.9b Whats New (17 June 2025)
### Replication to Facilitate micro second local level api's

Barch contains two modes of replication now
- Block retrieve using barch.load("ip","port")
- Publish to another instance of barch barch.publish("ip","port")
- replication and local server example at /test/repltest.py

These can be used in conjunction to facilitate ultra low latency read caching.

### Python API

Barch has a new python api - these mostly follows redis api's but runs on the local in process barch db created by the client. This facilitates very low read latency
- Api examples are under examples/flask/example.py showing how barch can be used as a low latency cache while being replicated to from an existing
- a docker demo image is located at docker hub teejip/barch:main
- Further examples can be found at test/testbarch.py

### Docker Demo Image
The `Dockerfile` contains a python and flask build to demonstrate some of barch's features

### Fixes
- fixed lowerbound and iterators
- fixed large page support

