### Thanks for trying BARCH

This archive holds `barchd`, the standalone barch server for x86_64 Linux. It
speaks RESP, so any Redis or Valkey client can use it. It needs no Valkey.

The archive name says which distribution built it: ubuntu22, ubuntu24, fedora
or arch. Use the one that matches your system. It may run on later versions.

For Windows, the same release has `windows-amd64-<version>.zip`. It holds
`barchd.exe` and a README on running it. It needs 64-bit Windows 10 version
1803 or later.

It needs a CPU with AVX2 (Intel Haswell or AMD Excavator, 2013 or later). That
is the floor, not the ceiling. The NumKong vector and matrix code behind
Luau's `nk` library also has AVX-512 kernels, and some for newer Intel CPUs
(AMX, AVX-VNNI). It checks the CPU at start and uses the best kernel the CPU
has. On an AVX-512 CPU it runs as fast as a build made for that machine.

## 1. Unpack

```
tar -xzvf barchd-ubuntu24-x86_64.tar.gz
```

## 2. Check the libraries

```
ldd ./barchd | grep "not found"
```

No output means it's ready. Otherwise install the missing libraries. The
MySQL and PostgreSQL clients are the usual ones. On Ubuntu:

```
sudo apt-get install libmysqlclient21 libpq5
```

On Fedora, `mariadb-connector-c` and `libpq`. On Arch, `mariadb-libs` and
`postgresql-libs`.

## 3. Run

```
./barchd --port 14000 --dir ~/barch-data
```

- `--port` is the port to listen on. The default is 14000.
- `--dir` is where barchd saves its data. It must exist. Only one barchd can
  use a directory at a time.
- `--bind` is the address to listen on. The default is `0.0.0.0`, which is every
  interface. Use `--bind 127.0.0.1` to keep it on this machine.

## 4. Connect

```
redis-cli -p 14000
127.0.0.1:14000> SET hello world
127.0.0.1:14000> GET hello
```

`valkey-cli -p 14000` works too, and so does any Redis client library.

## 5. Stop

Press Ctrl+C, or send SIGTERM:

```
kill <pid>
```

barchd saves before it exits. `--no-save-on-exit` turns that off. Run `SAVE`
first if you stop it some other way, such as `kill -9`.

## Settings

Set any configuration value at start with `-c NAME=VALUE`. It's repeatable:

```
./barchd --dir ~/barch-data -c max_memory_bytes=2000000000
```

The names are the same ones `CONFIG SET` takes. Each one also reads
`BARCH_<NAME>` from the environment, so `BARCH_MAX_MEMORY_BYTES` sets
`max_memory_bytes`. `--config` wins over the environment.

`./barchd --help` lists every option.

## If it won't start

- **Illegal instruction**: the binary needs a CPU with AVX2 (Intel Haswell or
  AMD Excavator, 2013 or later). On an older CPU, build barchd from source. See
  the main README.
- **cannot work in ... No such file or directory**: `--dir` doesn't exist.
  Create it with `mkdir -p`.
- **The directory is held**: another barchd is using `--dir`. Stop it or pick
  another directory.
- **Address already in use**: something else has the port. Pick another one
  with `--port`.

More: https://tjizep.github.io/barch
