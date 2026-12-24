# The Distributed KV Layer — Gluing Raft to the Engine

> Doc 02 gave us a fast, durable single-node engine. Doc 03 gave us a way
> for machines to agree on an ordered log of opaque commands. This document
> explains the layer that turns those two into one distributed database:
> `engine/` (the cgo binding), `server/` (the node), `client/` + `cmd/`
> (how you talk to it). It also covers the end-to-end failure scenarios and
> the two batching tricks the performance depends on.

---

## 1. The replicated state machine pattern

The entire design reduces to one sentence:

> **The Raft log is the database.** The C++ engine on each node is just a
> *materialized view* of that log — the result of applying entries 1..N in
> order.

Everything else follows. Writes must go through the log (that's what makes
them replicated and durable). Reads can be served from the local view (fast)
*if* you can argue the view is current enough. Recovery means "make the view
catch up with the log". Helping a lagging node means "ship it the view"
(a snapshot) when shipping the log would be too much.

```
        client Put ──► kvService ──► proposer (batches) ──► raft.Start()
                                                                │
                     ┌── the Raft machinery replicates it ──────┘
                     ▼
        applyCh ──► applyLoop ──► FSM.Apply ──► C++ engine
                     │                             (cgo)
                     └──► notify the waiting client: "committed & applied, OK"
```

## 2. The cgo binding (`engine/engine.go`)

Go can't call C++ directly, so the engine exposes a C API
(`storage-engine/src/c_api/`) and `engine/engine.go` wraps it:

- cgo directives compile against `src/` headers and link
  `storage-engine/build/liblakestore_lib.a` (plus `-lc++`/`-lstdc++`) —
  which is why `make engine` must run before any Go build.
- Error convention: C functions return `NULL` or a `malloc`'d error string;
  the Go side converts to `error` and frees the C memory.
- Byte-slice handling: Go pointers are pinned across the call with
  `runtime.KeepAlive`; returned values are *copied* into Go memory
  (`C.GoBytes`) then freed, so no C memory ever escapes into Go's world.
- Exposes exactly what the FSM needs: `Open/Close/Flush`, `Put/Get/Delete`,
  **`WriteBatch`** (atomic multi-op — the FSM's workhorse), and `Iterator`
  (snapshot scans — the basis of Raft snapshots).

## 3. The FSM (`server/fsm.go`) — applying the log exactly once

`FSM.Apply(index, payload)` is where a committed log entry becomes engine
state. Two invariants make it correct:

**Idempotence.** Raft re-delivers entries after a restart (its replay floor
is the last snapshot, not the last applied entry). So the FSM persists an
**applied-index marker** — a reserved engine key
`\x00lakestore:applied_index` — written **in the same atomic engine batch**
as the entry's effects. The marker and the data can never disagree, even if
the process dies between two syscalls. On `Apply`: `index ≤ lastApplied` →
skip silently. On startup: read the marker back from the engine — that's
the whole recovery protocol.

**No gaps.** An entry that isn't the direct successor of the last applied one is
an error, and so is a failed engine write. The node then stops: skipping an entry
would leave it silently different from the others for good.

**No double-fsync.** The engine write uses `sync=false`. Durability already
happened — in the Raft log, *before* commit. If the node crashes, whatever the
engine's own WAL didn't capture is simply re-applied from the Raft log. The log
is compacted, though, so on boot `NewNode` compares the engine with the stored
snapshot and restores it first if it is older. That also covers a crash in the
middle of installing a snapshot.

The `\x00` prefix marks a reserved key namespace: the server rejects user
keys starting with a zero byte, and `Scan` filters them out.

## 4. Life of a request, end to end

### Write path (`Put`/`Delete`)

```
1  client picks its cached leader address (or a random node)
2  kvService.Put validates, hands the command to propose()
3  the proposer goroutine batches it with concurrent commands (§5)
   and calls raft.Start(batch) → assigned log index i, term t
4  the proposer registers a waiter: index i → [response channels],
   holding waitMu across Start so that entry i can't be applied before that
5  Raft replicates; entry i commits; applyLoop receives it
6  FSM.Apply writes the batch + marker into the engine
7  notifyWaiters(i): every batched client gets its answer.
   Term check: if the entry at index i carries a term ≠ t, a different
   leader's entry landed there — OUR command was lost in a leadership
   change → respond errNotLeader and the client retries. (Retrying a
   lost-in-election write is safe; retrying is the client's decision.)
8  gRPC reply OK
```

If this node isn't the leader (`Start` refuses), the reply is a gRPC
`FailedPrecondition` carrying `leader_id`/`leader_addr` — the client parses
the hint, re-targets, and retries (`client/client.go: do()`), with backoff
through elections. Timeouts (default 5s) cover the no-quorum case.

### Read path (`Get`)

Reads don't go through the log (that would cost an fsync each). Instead,
`readBarrier()` runs on the leader:

```
1  am I the leader? no → redirect
2  raft.ReadIndex: note the commit index, wait for a majority to acknowledge
   a message sent after this point (doc 03 §4)
3  wait until the FSM has applied through that index
4  read from the local engine
```

Any write acknowledged before the read began has an index ≤ the one from step 2,
and the majority's answer proves no other leader could have committed anything
newer by then. A leader on the wrong side of a partition never gets that answer,
so it fails the read instead of returning old data. `Get` with `allow_stale`
(CLI: `get-stale`) skips all of it and reads one node's local view.

`Scan` uses the same barrier, then iterates the engine (which is itself a
consistent MVCC snapshot — doc 02 §5.5) skipping reserved keys. Responses stop at
10,000 pairs or 8MB; the client library asks for the rest.

## 5. Batching — where the throughput comes from

First benchmark of the naive path: **169 writes/s**, p50 93ms. Each command
paid its own Raft entry: leader log fsync + replication round + follower
fsync, serially. The fix is one idea applied at two layers:

**Proposal batching (`server/server.go: proposer()`).** Client commands go
into a channel; a single goroutine takes one, then drains whatever else is
queued (up to 512 commands or 1MB), encodes them all into **one** Raft entry, and registers
one waiter group for all of them. 64 concurrent clients → a handful of
entries per round instead of 64. Amortization: one append, one fsync, one
AppendEntries round for the lot. This is the same group-commit shape as the
engine's WAL (doc 02 §4.1) and Raft's own storage — the pattern shows up at
every layer of a storage system.

**Append-only Raft log** (doc 03 §7) so each of those entries costs an
append, not a full-state rewrite.

Result: **~71,000 writes/s, p50 0.8ms** with 64 clients, and ~106,000 linearizable
reads/s. The 169 was with `F_FULLFSYNC` and about 16 clients (169/s × 93ms). With that
same sync, today's code does about 600 writes/s with 16 clients and 2,500 with 64.

The batching is easy to break by accident. Checking `raft.GetState()` for every
incoming proposal looks harmless, but it waits for Raft's lock, which is held
during the fsync, so nothing can queue up meanwhile. That alone cut throughput
almost in half, which is why `IsLeader()` reads an atomic instead.

 The FSM applies a batched entry as one atomic
engine `WriteBatch`, so batching also *reduces* engine work.

`Command` encoding (`server/command.go`) is deliberately trivial:
`[1B op][4B klen][key][4B vlen][value]`, concatenated for batches, big-
endian lengths. A zero-length entry payload is a Raft leader no-op (doc 03
§4) — the FSM just advances its marker so read barriers can pass it.

## 6. Snapshots: keeping the Raft log finite

Every `SnapshotThreshold` (default 8192) applied entries, `maybeSnapshot`:

1. `FSM.BeginSnapshot()` — open an iterator, which is a stable MVCC snapshot, and
   note the applied index. This is quick, and entries keep being applied while a
   goroutine serializes the pairs.
2. `raft.Snapshot(index, bytes)` — Raft persists it and drops the log prefix
   (doc 03 §5).

When a follower is behind the compaction horizon, Raft ships that blob via
InstallSnapshot, streamed in 1MB chunks, and it arrives on the follower's
applyCh as a snapshot message, always before the entries that come after it.
`FSM.Restore` then **replaces** its state: close the engine, wipe its directory,
reopen fresh, write all pairs, and the marker last. Wiping matters — a key
deleted since the follower went dark must not survive the restore. Reads wait
for the swap (`FSM.mu`); otherwise they'd be using an engine that was just freed.

Honest limitation: the snapshot is one blob in memory on both ends.

## 7. Failure scenarios, end to end

| Scenario | What happens |
|---|---|
| **Follower dies** | Nothing visible. Leader commits with the remaining majority; the dead node's replicator just fails quietly. On restart it reloads engine + raft state and the leader streams the missing entries (or a snapshot). Verified: `TestClusterNodeRestartCatchesUp`, `TestClusterSnapshotCatchUp`. |
| **Leader dies** | Clients see errors for ~½ second; a follower wins the election, appends its no-op, and the client library re-discovers the leader and retries. No acknowledged write is lost. Verified: `TestClusterLeaderFailover`. |
| **In-flight write during leader death** | If it committed → it survives (new leader must have it, doc 03 §3). If not → the waiter gets a term mismatch or timeout → client retries against the new leader. |
| **Whole cluster restarts** | Each node: engine recovers (doc 02 §5.4), raft reloads meta+log+snapshot, FSM re-applies any log suffix beyond its marker, election, business as usual. Verified: `TestClusterFullRestartDurability`. |
| **Network partition** | Minority side (even with the old leader on it): commits nothing. Within a second the old leader steps down and refuses requests, and it never answers a consistent read in the meantime (`TestReadsStayLinearizableThroughPartitions`). Majority side elects, continues. On heal: doc 03 §8, divergent entries truncated. |
| **Node crashes mid-apply** | Raft log has the entry (it committed); the engine batch either fully landed (marker says applied → skipped on replay) or didn't (marker unchanged → re-applied). The atomic marker is the linchpin. |

## 8. The server binary, client, and CLI

- **`cmd/lakestored`** — flags: `--id`, `--listen`, `--data-dir`,
  `--peers 1=host:port,2=...` (static membership; must include itself),
  `--snapshot-threshold`. One gRPC listener serves both the client KV
  service and the inter-node Raft transport.
- **`client/`** — leader-following: caches the leader address, parses
  redirect hints, falls back to random nodes, retries with backoff through
  elections. `Put/Get/GetStale/Delete/Scan/Status`.
- **`cmd/lakectl`** — thin CLI over the client: `put get get-stale del scan
  status bench`; cluster from `--cluster` or `LAKESTORE_CLUSTER`. `bench`
  runs a concurrent load generator and reports throughput + p50/p95/p99.
- **`scripts/run-cluster.sh` / `stop-cluster.sh`** — local 3-node cluster
  (ports 7101–7103, data + logs + pidfiles under `./data`); wrapped by
  `make cluster-up` / `cluster-down`. Both take node IDs to act on single nodes, and
  `run-cluster.sh --demo` (`make demo`) adds the inspector.
- **Data page** (`server/web.go`, `server/ui/data.*`) — a page and an HTTP API to
  read and write keys, on `--http-listen`. The handlers use the client library
  rather than calling into the node, so a follower's page works like the leader's
  and nothing is special about writes made there.
- **Inspector** (`server/debug.go`, `server/history.go`, `server/ui/`) — the
  demo mode described in the README, on `--debug-listen`. Only then does the node
  have a `history`, observe Raft events, and tell the engine to count
  (`Options::tracking`). In a normal run those hooks are nil checks. Notable
  events go to a timeline. Per-entry progress goes to a ring buffer on each node,
  and the UI puts the path of a single request together from all of them, with
  what the engine says about every place the key is stored (`DebugKeyJSON`) or
  looked for (`DebugGetJSON`). The code it shows comes from `source.go`, which
  embeds the source files. `server/source.go` names the functions and lines, and
  a test fails if one of them no longer exists. Faults
  are injected in the transport (`faults`), below Raft, so Raft can't tell them
  from a real partition. Requests from other origins are refused, since any
  website could otherwise reach a server on localhost.

## 9. Testing this layer (`server/integration_test.go`)

These are *real* clusters — three `Node`s in one process, each with its own
C++ engine and gRPC listener on a random port, talking over actual sockets:
CRUD + ordered scans, replication convergence on all three engines, leader
failover with data-survival checks, follower restart catch-up, full-cluster
restart durability, snapshot-based catch-up (threshold lowered to 64 to
force it), and stale reads from every node. `regression_test.go` adds partitions,
reads during a snapshot install, a node booting with an engine older than its
snapshot, and more. Plus unit tests for the cgo
binding (`engine/engine_test.go`): CRUD, batches+reopen durability,
iterators, empty values.

## 10. If you extend this — the natural next steps

1. **Client sessions + request IDs** — exactly-once semantics for client
   retries. Today a write that timed out but did commit is applied again when the
   client retries it, which can overwrite another client's write in between.
2. **Membership changes** — so nodes can be added and removed live instead of
   through the static `--peers` list.
3. **Snapshots from SSTables** — ship the engine's files instead of a serialized
   copy of all pairs, so that nothing has to fit in memory.
4. **Leader leases** — consistent reads without a round trip, at the price of
   trusting clocks.
