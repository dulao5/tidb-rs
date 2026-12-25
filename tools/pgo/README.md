# Profile-guided release build

`build.sh` builds `tidb-server` twice: first with instrumentation, to record which code runs under
a read-only load, then again with that profile. The compiler uses it for inlining and code layout.
This is a build option only; the server behaves the same. It has no counterpart in Go TiDB's build
here (not a Go port, #1649).

## Use

You need a running cluster (PD, TiKV and a Go TiDB v8.5.8 for the first run), Go, and
`rustup component add llvm-tools`.

```sh
# first run: creates test.sbtest1 and test.cachet through the Go TiDB on port 4000
tools/pgo/build.sh --pd 127.0.0.1:2379 --prepare 4000
# later runs
tools/pgo/build.sh --pd 127.0.0.1:2379
# build again with a profile of an earlier run (one build instead of two, no cluster needed)
tools/pgo/build.sh --profile server.profdata
```

The result is `target/pgo/<triple>/release/tidb-server`, the profile `target/pgo/server.profdata`.
Keep the profile outside `target/` if you want to use it again.

- A profile of older sources still works: functions that changed are compiled without it.
- Build on the platform you ship for. The training needs Linux (the load generator reads `/proc`);
  only arm64 Linux has been measured.
- The training load must look like production. Statements it does not contain gain little or nothing.

## The load generator

`load/` runs prepared and text statements over the MySQL protocol and prints the server's CPU time
per statement (Linux only, from `/proc/<pid>/stat`). `build.sh` uses it for training; it
also compares servers:

```sh
(cd tools/pgo/load && go build -o /tmp/load .)
/tmp/load run all 6 64 5000 go=4000=<pid> rs=4001=<pid>
```

The arguments are the statement set, seconds per point, connections, statements per second
(0 = as fast as possible), and one `name=port=pid` per server.
