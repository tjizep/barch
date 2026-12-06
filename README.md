# Introducing *BARCH*
[![Ubuntu 24.04 CI (GCC 13)](https://github.com/tjizep/barch/actions/workflows/ubuntu24.yml/badge.svg)](https://github.com/tjizep/barch/actions/workflows/ubuntu24.yml)
[![Ubuntu 22.04 CI (GCC 11)](https://github.com/tjizep/barch/actions/workflows/ubuntu22.yml/badge.svg)](https://github.com/tjizep/barch/actions/workflows/ubuntu22.yml)
[![Windows CI (MinGW-w64)](https://github.com/tjizep/barch/actions/workflows/windows.yml/badge.svg)](https://github.com/tjizep/barch/actions/workflows/windows.yml)
[![Arch Linux CI](https://github.com/tjizep/barch/actions/workflows/arch.yml/badge.svg)](https://github.com/tjizep/barch/actions/workflows/arch.yml)
[![Fedora CI](https://github.com/tjizep/barch/actions/workflows/fedora.yml/badge.svg)](https://github.com/tjizep/barch/actions/workflows/fedora.yml)
[![coverage](https://tjizep.github.io/barch/coverage.svg)](https://github.com/tjizep/barch/actions/workflows/ubuntu24-coverage.yml)

`BARCH` is a low-memory, dynamically configurable, constant access time ordered cache similar to [valkey](https://valkey.io/) and redis

Additionally, it has an embedded server+client for python which can reduce read latency to micro-seconds.
It implements the Z* (OrderedSet), H* (HashSet) and key value API's available in redis.
Each [release](https://github.com/tjizep/barch/releases) has prebuilt x86_64 downloads for Linux and Windows.
See [Installation and Running](#installation-and-running).
A demo ubuntu 22.04 docker image is available at teejip/barch:v0.4.2.6b

### Docs 
*[Documentation for API's](https://tjizep.github.io/barch)*

### What BARCH is

BARCH is a sharded, in-memory key-value and ordered data server that speaks RESP2 and RESP3, so existing Redis clients and `redis-cli` work out of the box. Keys live in a hybrid adaptive radix trie (ART) and hash index, giving constant-time point lookups alongside sorted `RANGE` queries, exact `COUNT` without scanning values, secondary indexes, and non-blocking `KEYS`. Data persists to sharded files that load in parallel on startup for fast warm restarts, with optional per-space append-only logging (AOF), memory-mapped arenas, and zstd dictionary compression.

### How it can be used

- **Standalone cache and data server (`barchd`):** Run a single-binary server with serializable and pessimistic transactions (`BEGINTX`/`COMMITTX`, `MULTI`/`EXEC`, key and range locks), built-in file (`FS`) and transactional graph (`GRAPH`) stores, and optional Raft replication for multi-node clusters.
- **Programmable backend with Luau:** Store sandboxed Luau functions (with `--!native` AOT compilation, `simdjson`, and SIMD vector/matrix libraries) to expose custom RESP commands, HTTP and WebSocket routes, durable queues, and cron jobs—synced directly from a Git repository.
- **Database cache and CDC target:** Keep keyspaces current from Postgres, RDS, or Aurora via Debezium CDC, or configure coalesced read-through foreign sources to fill cache misses without stampedes.
- **Embedded in-process store:** Use the Python module for sub-microsecond local reads (standalone or synced with a remote `barchd`), or load BARCH as a Valkey module on Linux.

### Advantages of the embedded L1 server

- far lower read latency (sub micro-second instead of milli-seconds)
- automatic scaling (to a point)
- concurrency through sharding
- optionally serverless (L1 only or L1 + L2)
- future work may add object stores such as S3 or dynamo as L2 or even L3 layers

The embedded server can also run in a multi-writer replication configuration in conjunction with a standalone server.
An embedded server can also be quickly synchronized with a standalone server using the block load api.
   - See [python example](https://tjizep.github.io/barch/PYTHONSERVEREXAMPLE)

### [Some Benchmarks](https://tjizep.github.io/barch/BENCHMARKS)

# Features

1. Ordered: minimum, lower-bound and maximum operations are constant time
2. Low memory footprint: Half that of standard hash map while providing similar single threaded latency 
   - Also see [Compression](https://tjizep.github.io/barch/COMPRESSION)
3. Dynamic config: All options can be configured at runtime without restarts or reload
4. Scalability: All reads are concurrent and scales linearly with core count

# Use Cases

1. [Fast Ranged Queries, Prefix Queries and Aggregates](https://tjizep.github.io/barch/USECASE)
2. Prefix-cache for fast loading of hints  
3. Z-Order/Morton code range queries for quick spatial bounds checking
4. Fast and accurate counting of small ranges (age, population etc) See [ZfastRank](https://tjizep.github.io/barch/ZFASTRANK)
5. Many small key value pairs in small footprint with minimal overhead
6. Constant time access priority queue

# Installation and Running

Note: BARCH builds to multiple shared libraries for different environments.

## Windows

Each [release](https://github.com/tjizep/barch/releases) has a Windows build:

- `windows-amd64-<version>.zip` holds `barchd.exe`, the standalone server.
- `barch-py-windows-x86_64.zip` holds the Python module, for python.org's 64-bit
  Python 3.12.

Unzip it and start the server:

```
barchd.exe --port 14000 --dir C:\barch-data
```

`--dir` is where barchd saves its data. Any Redis client can connect to the port.

The exe needs Windows 10 version 1803 or later and a CPU with AVX2, and nothing
else installed. Installing functions from git with `-g` also needs `git.exe` on
the `PATH`. The Valkey module is Linux only.

AVX2 is the floor, not the ceiling. The NumKong vector and matrix code behind
Luau's `nk` library also has AVX-512 kernels, and some for newer Intel CPUs
(AMX, AVX-VNNI). It checks the CPU at start and uses the best kernel the CPU
has. On an AVX-512 CPU it runs as fast as a build made for that machine.

See [barch for Windows](win32/README.md) for the Python module, building it
yourself with MSYS2, and how Windows differs from Linux.

## Linux

Each [release](https://github.com/tjizep/barch/releases) has Linux builds for
Ubuntu 22.04, Ubuntu 24.04, Fedora and Arch, all x86_64:

- `barchd-<distro>-x86_64.tar.gz` holds `barchd`, the standalone server.
- `barch-py-<distro>-x86_64.tar.gz` holds the Python module.
- `barch-valkey-module-<distro>-x86_64.tar.gz` holds the Valkey module.

Unpack barchd and start it:

```
tar -xzvf barchd-ubuntu24-x86_64.tar.gz
./barchd --port 14000 --dir ~/barch-data
```

The Linux builds need a CPU with AVX2 as well. As on Windows, NumKong still
uses its AVX-512 kernels when the CPU has them.

See [running barchd](RUNBARCHD.md) for the libraries it needs, settings and
stopping it.

### Building on Linux

Checkout and build on Linux with gcc 10 or above...

1. Install python development tools
      ```
      sudo apt update && sudo apt upgrade -y
      sudo apt install -y build-essential make curl ca-certificates libssl-dev libffi-dev
      sudo apt install -y python3-pip python3-venv python3-full
      sudo apt install cmake
      ```
2. REQUIRED: install swig (to generate luajit, python and java bindings)
      ```
      sudo apt install swig
      ```
3. OPTIONAL: install jdk and maven - for barchjni, barchj and running java examples.
   Examples for java are located in examples/java/barchj. Both are off unless
   asked for, so add `-DGEN_JNI=ON` to the cmake line below.
      ```
      sudo apt install default-jdk
      sudo apt install maven
      ```
4. OPTIONAL: install openresty for barchlua (luajit) - add `-DGEN_LUA=ON` to the
   cmake line below. 

    - Follow instructions for openresty at https://openresty.org/en/linux-packages.html#ubuntu 
    - after building barch for lua should be located in the /var/lib/lua/5.1/barch.so
    - To install:
      ```
      sudo cmake --install . --component barchlua
      ```
5. NOTES:
   - The build will download valkey sources and build lbarch which is the barch valkey runtime for the `B.*` api's.
   - Barch can run without valkey as a python library in which case you can connect to the barch resp port of your choice using redis-cli or valkey-cli. See the examples/flask/server.py for more information on how to do this.

6. FINALLY: 
   - Build with cmake (barchj and lbarch will be built if the environments from above is detected)

      ```
      cmake -B build -DTEST_OD=ON
      cmake --build build --target barch --parallel "$(nproc)"
      cmake --build build --target lbarch --parallel "$(nproc)"
      ```

     Give `--parallel` a number. With no number it reaches make as a
     bare `-j`, which starts every source at once; a machine with less
     memory than that needs will have the build killed with no error
     from the compiler to explain it. Ninja picks its own limit, so
     this only bites the Makefile generator.

     The build uses `-march=native`, so the binaries only run on CPUs like
     the one that built them. To build for other machines, set
     `BARCH_MARCH`. The releases use `-DBARCH_MARCH=x86-64-v3`, which needs
     AVX2. Use `x86-64-v2` for older CPUs. NumKong's AVX-512 kernels are
     built in at any of these levels, and picked when the CPU has AVX-512.
     
   - Test: `ctest`
   - start `valkey-server valkey.conf --loadmodule {src code location}/build/_barch.so`

   - install barch for lua
     (In build directory) 
     ```
      sudo cmake --install . --component barchlua 
     ```
Or alternatively [Via Docker image](https://tjizep.github.io/barch/DOCKER)

# Docs
1. [Documentation for API's](https://tjizep.github.io/barch)

# Configuration
See [Configuration](https://tjizep.github.io/barch/DOCKER) docs

# Hardware Compatibility
1. amd64+sse
2. arm+neon

# Toolchain Compatibility
1. Debian + gcc 11+
2. Windows: MSYS2 UCRT64 (MinGW-w64 gcc), see [barch for Windows](win32/README.md)
3. any compiler that supports C++ 20

# Server Environment
1. Valkey v. 8.0+
2. any python 3.10 program
