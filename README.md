# LakeStore

A distributed key-value store built from scratch: a **LevelDB-style LSM-tree
storage engine in C++17** underneath a **from-scratch Raft consensus layer in
Go**, exposed as a replicated KV service over **gRPC** with a CLI client.

```
                        ┌─────────────┐
              lakectl → │  gRPC (KV)  │  Put / Get / Delete / Scan / Status
                        └──────┬──────┘
   ┌───────────────────────────┼───────────────────────────────┐
   │ lakestored (node 1)       │ node 2            node 3      │
   │  ┌──────────────┐   Raft RPCs (gRPC)   ┌──────────────┐   │
   │  │  Raft (Go)   │◄────────────────────►│  Raft (Go)   │…  │
   │  │ election ·   │                      └──────────────┘   │
   │  │ replication ·│  committed entries                      │
   │  │ snapshots    ├────────────┐                            │
   │  └──────────────┘            ▼                            │
   │                     ┌────────────────┐                    │
   │                     │  FSM (cgo)     │                    │
   │                     │ ┌────────────┐ │                    │
   │                     │ │ LakeStore  │ │  C++ LSM engine:   │
   │                     │ │ engine C++ │ │  WAL · MemTable ·  │
   │                     │ └────────────┘ │  SSTables · Levels │
   │                     └────────────────┘                    │
   └───────────────────────────────────────────────────────────┘
```

**New to the project?** The [`docs/`](docs/) directory has a four-part
deep-dive written for readers starting from zero: [the big picture](docs/01-overview.md) →
[the storage engine](docs/02-storage-engine.md) → [Raft](docs/03-raft.md) →
[the distributed KV layer](docs/04-distributed-kv.md).

## Components

| Layer | Language | What it does |
|---|---|---|
| [`storage-engine/`](storage-engine/) | C++17 | LSM-tree: WAL with group commit, lock-free-read SkipList memtable, checksummed SSTables with bloom filters + block cache, leveled compaction, MVCC snapshots, MANIFEST recovery |
| [`raft/`](raft/) | Go | Raft consensus from scratch: leader election with PreVote, log replication, append-only durable log, snapshot-based log compaction, ReadIndex reads |
| [`engine/`](engine/) | Go (cgo) | Go binding over the engine's C API |
| [`server/`](server/) | Go | Replicated state machine: batched proposals, linearizable reads, snapshot/restore, gRPC services |
| [`client/`](client/), [`cmd/lakectl`](cmd/lakectl/) | Go | Leader-following client library and CLI |
| [`cmd/lakestored`](cmd/lakestored/) | Go | The server daemon |

## Quick start

Prerequisites: CMake ≥ 3.20, a C++17 compiler, Go ≥ 1.22.

```sh
make build          # builds the C++ engine, then lakestored + lakectl into ./bin
make cluster-up     # starts a local 3-node cluster on 127.0.0.1:7101-7103
                    # and a page to use it at http://127.0.0.1:8101/data

./bin/lakectl put hello world
./bin/lakectl get hello
./bin/lakectl scan "" 100
./bin/lakectl status
./bin/lakectl bench --n 20000 --concurrency 64

make cluster-down
```

Kill any node (including the leader) and the cluster keeps serving; restart
it and it catches up from the leader's log — or, if the log was compacted,
via a full snapshot install.

## Testing

### Automated

```sh
make test
```

runs everything in about a minute:

- **C++ engine**: unit tests for every component plus end-to-end flush,
  compaction, recovery and concurrency tests. Also clean under
  AddressSanitizer, UBSan and ThreadSanitizer.
- **Raft** (with `-race`): elections, partitions, divergent-log repair, crash
  recovery, message loss, snapshots, linearizable reads.
- **cgo binding**: CRUD, batches, iterators, reopen durability.
- **Cluster** (with `-race`): real 3-node clusters over gRPC, including
  failover, restarts, snapshot catch-up, and a check that reads never go
  backwards while leaders keep getting cut off.

`regression_test.*` in each package holds one test per bug that was found by
review, each of which failed before its fix.

Individual suites:

```sh
make engine-test                          # C++ engine only
go test ./raft/ -race -v                  # raft, verbose
go test ./server/ -run TestClusterLeaderFailover -v
```

### Manual verification drills

Everything below runs against a local cluster. Most of it can also be done, and
watched, in demo mode.

```sh
make demo                                 # flushes every 4MB
WRITE_BUFFER=262144 make demo             # or every 256KB, to see more of them
```

**1. Basic operations — put / get / delete / scan:**

```sh
./bin/lakectl put user:1 alice
./bin/lakectl put user:2 bob
./bin/lakectl get user:1                  # → alice
./bin/lakectl scan user: 10               # ordered listing
./bin/lakectl del user:1
./bin/lakectl get user:1                  # → (not found), exit code 1
./bin/lakectl status                      # roles, terms, commit/applied per node
```

**2. Replication — the write is on every node:** `commit` and `applied` in
`status` should match across all three nodes within a second, and a stale
read from any single node returns the value:

```sh
./bin/lakectl put replicated yes
./bin/lakectl status
./bin/lakectl --cluster 127.0.0.1:7102 get-stale replicated   # follower's local copy
```

**3. Leader crash / failover:** kill the node `status` shows as `Leader`
(say node 2), then keep using the cluster — reads and writes work after
~½s of re-election, and nothing written before the crash is lost:

```sh
./bin/lakectl put before-crash v1
kill $(cat data/node2.pid)
./bin/lakectl status                      # new leader, higher term
./bin/lakectl get before-crash            # → v1 (survived)
./bin/lakectl put after-crash v2          # cluster still accepts writes
```

**4. Crashed node catches up:** restart it and watch `applied` converge:

```sh
./scripts/run-cluster.sh 2
./bin/lakectl status                      # node 2 back, same commit/applied
./bin/lakectl --cluster 127.0.0.1:7102 get-stale after-crash   # it has the write it missed
```

**5. No quorum = no writes (safety):** kill two of three nodes; writes must
*fail* rather than silently succeed on the survivor. Restart one node and
writes resume:

```sh
kill $(cat data/node1.pid) $(cat data/node3.pid)
./bin/lakectl put should-fail x           # errors/times out — correct!
```

**6. Full-cluster restart durability:**

```sh
./bin/lakectl put durable forever
make cluster-down && make cluster-up
./bin/lakectl get durable                 # → forever
```

**7. Watch the storage engine work:** push enough data to force memtable
flushes and an L0→L1 compaction, then look at the files:

```sh
./bin/lakectl bench --n 8000 --concurrency 32
ls -lh data/node1/engine/                 # .ldb SSTables, one .log WAL, MANIFEST, CURRENT
```

Old WALs are deleted after each flush; `.ldb` files appear and are merged.
The inspector (next section) shows all of this live, decoded.

## The data page: get and set keys in the browser

`make cluster-up` serves a page at http://127.0.0.1:8101/data where you can find,
read, write and delete keys, and copy the matching `lakectl`, `curl` or Go call.
It is a client like any other: requests go through the Go client library and gRPC,
so it works on every node, including followers.

The same as an HTTP API, on any node started with `--http-listen`:

```sh
curl -X PUT 'http://127.0.0.1:8101/api/kv?key=city' --data-binary Paris
curl 'http://127.0.0.1:8101/api/kv?key=city'            # JSON with timing
curl 'http://127.0.0.1:8101/api/kv?key=city&raw=1'      # just the value
curl 'http://127.0.0.1:8101/api/kv?key=city&stale=1'    # from any node, may lag
curl 'http://127.0.0.1:8101/api/keys?prefix=user:&limit=20'
curl -X DELETE 'http://127.0.0.1:8101/api/kv?key=city'
```

There is no authentication, so keep it on localhost. Requests from other websites
are refused.

## Demo mode: watch how it works

```sh
make demo       # then open http://127.0.0.1:8101
```

Demo mode is a normal cluster running the same code. In addition every node
tracks what it does and serves an inspector (`--debug-listen` instead of
`--http-listen`). Otherwise nothing is recorded, and the tracking costs nothing.

The page is one picture of the whole system with your data in it: the client, the
Raft log of every node, and the storage engine of one of them, from the
write-ahead log and the memtable down to the files of every level.

- **Set, Get and Delete** play as a story. The key travels through the picture
  while each step is explained, with the time it really took. A write goes from
  the leader's log to the followers, is committed, and ends up in the write-ahead
  log and the memtable. A read shows each place that is searched and why files
  are skipped: key range, bloom filter, index, block, cache.
- The arrow keys step through a story and space pauses it.
- **The data** shows what a step works on: the message to the followers, who has
  the entry, the record in the log, the way through the skip list, the bits of the
  bloom filter, the index entries and the neighbors in the block.
- **The code** shows the functions that ran, in order, with the lines that do the
  work. It is cut from the source the binary was built from.
- **Write memtable to disk** and **Merge a level down** do right away what the
  engine would do later, and show which versions of the key survive.
- **Play the tour** goes through the life of one key: written, moved to disk,
  overwritten, merged, and read back from memory and from files.
- **Generate load** shows the same in bulk.
- **Cut network** isolates a node and the delay slows its Raft traffic down, so
  you can cause elections and lag without killing anything. Every node says
  whether it is up, and whether it is the leader, a follower or a candidate.
- Below the picture there is a timeline of everything that happened on all nodes,
  and the insides of one node: counters, decoded Raft log, memtable, and a
  decoder for every file on disk.

Something to try: generate load, cut off the leader halfway through, and watch its
uncommitted entries get replaced once you reconnect it.

The inspector can write keys and inject faults, so keep it on localhost. It
refuses requests coming from other websites. For scripting:
`GET /api/state?key=`, `GET /api/trace?index=&term=`, `GET /api/explain?key=`,
`GET /api/file?dir=engine|raft&name=`, `POST /api/op`, `POST /api/load`,
`POST /api/storage`, `POST /api/fault`.

## Benchmarking

### Storage engine (C++ microbenchmarks)

```sh
make bench            # = cd storage-engine/build && ./lakestore_bench
```

Suites and what they measure:

| Benchmark | What it exercises | Result (Apple Silicon) |
|---|---|---|
| `BM_Write_AsyncWAL` | WAL append + memtable insert | ~640K ops/s |
| `BM_Write_SyncWAL` | + fsync per write | ~49K ops/s |
| `BM_Write_InMemoryOnly` | pure SkipList (WAL off) | ~6.1M ops/s |
| `BM_Read_MemTable_p99` | memtable point reads | ~4.9M ops/s, p99 0.33µs |
| `BM_Read_SSTables_p99` | disk path: bloom→index→block+cache | ~2.2M ops/s, p99 0.67µs, warm cache |
| `BM_Scan_FullDatabase` | merged iterator over memtable+SSTables | ~32M entries/s |

Median of 5 runs on a MacBook Air (M5, 16GB, on battery) at commit `b3c6e33`: one
thread, ~10B keys, 13–23B values, elapsed time. The memtable reads are 100K keys
in memory, the SSTable reads 200K keys.

Useful flags: `./lakestore_bench --benchmark_filter=Read
--benchmark_min_time=2s --benchmark_repetitions=3`.

### Cluster (end-to-end, replicated)

```sh
make cluster-up
./bin/lakectl bench --n 20000 --concurrency 64                  # replicated writes
./bin/lakectl bench --n 20000 --concurrency 64 --read           # linearizable reads
./bin/lakectl bench --n 5000  --concurrency 1                   # single-client latency floor
```

Reports throughput and p50/p95/p99/max latency. Reference numbers, 3 nodes
and the clients on that same laptop, 100B values, median of 7 runs (3 for the last
row):

| Operation | Throughput | p50 | p99 |
|---|---|---|---|
| Replicated writes (64 clients) | ~66K ops/s | 0.8ms | 1.7ms |
| Linearizable reads (64 clients) | ~92K ops/s | 0.6ms | 1.3ms |
| Replicated writes, `LAKESTORE_FULLFSYNC=1` (64 clients) | ~2.3K ops/s | 27ms | 43ms |

Write throughput comes from batching at two levels: concurrent client
proposals coalesce into single Raft entries (one fsync + one replication
round per batch), and the Raft log itself is an append-only file, not a
rewritten blob. Watch it happen: run a bench and look at the raft log in
the inspector — entries carrying dozens of PUTs each.

Knobs that change the numbers: `--concurrency` (bigger batches),
`LAKESTORE_FULLFSYNC=1` (power-loss-proof fsync, ~30× slower writes),
`--engine-write-buffer` / `WRITE_BUFFER` (flush pressure), and
`--snapshot-threshold` (raft log compaction frequency).

## Design notes & guarantees

- **Writes** are linearizable: they go through the Raft log and are
  acknowledged only after commit + local apply.
- **Reads** (default) are linearizable too. The leader confirms with a majority
  that it still is the leader before answering (ReadIndex), so a leader that was
  cut off can't return old data. Concurrent reads share one round of messages.
  `get-stale` reads any node's local state instead.
- **Elections**: PreVote keeps a node that comes back from a partition from
  disturbing a healthy leader, and a leader that loses contact with the majority
  steps down within a second.
- **Durability**: entries are fsync'd to the Raft log on a majority before
  commit. The engine applies them *without* fsync: whatever it loses in a crash
  is applied again from the log, or restored from the snapshot if the log no
  longer goes back that far.
  On macOS, plain `fsync(2)` is used by default; set `LAKESTORE_FULLFSYNC=1`
  for `F_FULLFSYNC` power-loss guarantees at a large latency cost.
- **Integrity**: WAL records, SSTable blocks, Raft log entries and snapshots all
  carry CRC32C checksums. A node that can't read its data, or can't apply a
  committed entry, stops instead of carrying on with a hole in it.
- **Log compaction**: after `--snapshot-threshold` applied entries (default
  8192) a node serializes its state in the background and drops the log below
  it, except for the last quarter of that number, which lets followers that are
  only a little behind catch up without a full snapshot.
- **Limits**: keys up to 64KB, values up to 16MB.
- **Known limitations** (deliberate scope): membership is static, a snapshot is
  held in memory as a whole while it is taken or installed, and client retries
  are at-least-once. A write that was retried after a timeout can be applied
  twice, which only matters if another client wrote the same key in between.

## Repository layout

```
storage-engine/   C++ LSM-tree engine (CMake; tests + benchmarks)
raft/             Raft consensus package (pure Go, no deps)
engine/           cgo binding for the engine's C API
server/           node wiring: FSM, gRPC services, batching, snapshots, inspector
client/           leader-following Go client
cmd/lakestored    server binary
cmd/lakectl       CLI client
internal/rpc      gRPC settings shared by server and client
source.go         embeds the source for the inspector
api/              protobuf definitions + generated stubs
scripts/          local cluster helpers
```
