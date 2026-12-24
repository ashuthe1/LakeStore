# Benchmarks

How fast LakeStore is, how it was measured, and what the numbers don't tell you.

![LakeStore benchmark results](docs/images/benchmarks.png)

## Setup

| | |
|---|---|
| Machine | MacBook Air, Apple M5 (10 cores), 16 GB, macOS 27.2.1 |
| Build | commit `f82100e`, Release (`-O3 -DNDEBUG -march=native`), Apple clang 21 |
| Date | 25 December 2026 |
| Time | elapsed time, so waiting for the disk counts |
| Runs | one benchmark at a time; tables show the median and the lowest to highest run |

## Storage engine

One node, one thread, keys of about 10 bytes, 10 runs each.

| What | Benchmark | Median | Lowest to highest | p99 |
|---|---|---|---|---|
| Writes, log off | `BM_Write_InMemoryOnly` | 6.48M/s | 6.39M to 6.57M | |
| Reads from the memtable | `BM_Read_MemTable_p99` | 5.24M/s | 4.32M to 5.29M | 0.29 µs |
| Reads from SSTables, warm cache | `BM_Read_SSTables_p99` | 2.27M/s | 2.26M to 2.36M | 0.54 µs |
| Writes, log on, no fsync | `BM_Write_AsyncWAL` | 645K/s | 591K to 664K | |
| Writes, fsync each | `BM_Write_SyncWAL` | 48K/s | 46K to 52K | |
| Full scan, entries | `BM_Scan_FullDatabase` | 34.0M/s | 33.8M to 34.7M | |

- Values are 13 bytes, or 23 bytes for the SSTable reads.
- Memtable reads pick random keys out of 100,000 in memory. SSTable reads pick from
  200,000 keys that were all flushed to disk, with their blocks in the cache.
- The scan merges 100,000 entries in SSTables with 1,000 in the memtable.

Run it:

```sh
make engine
cd storage-engine/build
./lakestore_bench --benchmark_repetitions=10 \
    --benchmark_enable_random_interleaving=true \
    --benchmark_display_aggregates_only=true
```

The `p99_latency_ms` column is in milliseconds with a suffix, so `542u` means
0.000542 ms, or 0.54 µs.

## Cluster

Three nodes and all clients on the same laptop, over gRPC, with 100-byte values.
Writes are acknowledged after a majority has them in its log. Reads are linearizable.
There were no errors in any run.

| What | Clients | Operations × runs | Median | Lowest to highest | p50 | p95 | p99 |
|---|---|---|---|---|---|---|---|
| Linearizable reads | 64 | 100,000 × 10 | 105.9K/s | 103.0K to 107.4K | 0.56 ms | 0.94 ms | 1.16 ms |
| Replicated writes | 64 | 100,000 × 10 | 70.8K/s | 65.2K to 72.3K | 0.83 ms | 1.35 ms | 1.74 ms |
| Linearizable reads, short run | 64 | 20,000 × 10 | 91.7K/s | 90.0K to 94.7K | 0.57 ms | 0.99 ms | 1.23 ms |
| Replicated writes, short run | 64 | 20,000 × 10 | 61.7K/s | 52.8K to 67.7K | 0.86 ms | 1.46 ms | 2.30 ms |
| Replicated writes, one client | 1 | 5,000 × 5 | 4.7K/s | 4.6K to 4.8K | 0.20 ms | 0.28 ms | 0.37 ms |
| Replicated writes, `LAKESTORE_FULLFSYNC=1` | 64 | 5,000 × 5 | 2.5K/s | 2.4K to 2.6K | 25 ms | 35 ms | 38 ms |

Run it:

```sh
make cluster-up
./bin/lakectl bench --n 100000 --concurrency 64           # writes, run these first
./bin/lakectl bench --n 100000 --concurrency 64 --read    # reads of the same keys
./bin/lakectl bench --n 5000 --concurrency 1              # one client
make cluster-down

LAKESTORE_FULLFSYNC=1 make cluster-up                     # full disk sync
./bin/lakectl bench --n 5000 --concurrency 64
make cluster-down
```

Do one run that you don't count before the first measured one.

**Why short runs look slower.** The client starts with a random node. If that is a
follower, it waits 50 ms before it tries the leader. That is the slowest
request of about 52 ms in nearly every run, and it is a much larger share of a run
that takes 0.3 s than of one that takes 1.4 s. With `--cluster` set to only the
leader's address, the slowest request was 2 to 6 ms.

## What makes the difference

- **Batching.** Writes that wait at the same time share one Raft entry, one fsync and
  one round to the followers. That is how 64 clients get about 15 times the
  throughput of one.
- **The kind of sync.** On macOS, plain `fsync` hands the data to the drive but doesn't
  make the drive empty its own cache. `LAKESTORE_FULLFSYNC=1` does (`F_FULLFSYNC`),
  and makes replicated writes about 29 times slower.
- **Compared with the first version.** It did 169 writes a second with the full sync, one
  fsync and one round per write. Its p50 of 93 ms means about 16 clients, so it
  can't be compared with the 64-client row above. With 16 clients and the same sync,
  today's code does about 600 (median of 5 runs of 2,000 writes), or roughly 3.5 times
  as many. The 169 was noted during development; that version isn't in the repository,
  so it can't be measured again.

Settings that change the results: `--concurrency` (larger batches), `--value-size`,
`WRITE_BUFFER` (how often memtables are flushed) and `SNAPSHOT_THRESHOLD` (how often
the Raft log is compacted).

## What these numbers don't show

- **No real network.** All nodes share one laptop. Between machines, the round trip
  to the followers would add to every write and every linearizable read.
- **No power-loss safety by default.** With plain `fsync`, a power cut that hits a
  majority of the nodes can lose the latest writes. The full sync row is the one to
  compare with databases that guarantee this.
- **One thread for the engine.** The engine table says nothing about how it scales
  with more threads.
- **Small data.** Everything fits in memory, so reads from a cold disk aren't covered.
