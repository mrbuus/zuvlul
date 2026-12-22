# zuvlul

A distributed, strongly consistent key-value store in Go. The Raft consensus
algorithm is written from scratch from the paper and Ongaro's thesis. There are
no dependencies outside the standard library.

*Zuvlul* (зөвлөл) is Mongolian for "council": a few servers that must agree
before anything is decided.

![The live page after cutting off the leader](docs/page.png)

*The leader, server 1, was cut off. Servers 2 and 3 elected a new one in term 2.
The dashed entries on server 1 were never committed and will be overwritten.*

## Quick start

You need Go 1.25 or newer.

```bash
scripts/cluster.sh      # 3 servers and the live page on http://127.0.0.1:8001/
scripts/failover.sh     # kill -9 the leader five times, check nothing is lost
scripts/bench.sh        # throughput and latency on your machine
```

With a cluster running:

```bash
bin/zuvlul put city Ulaanbaatar
bin/zuvlul get city
bin/zuvlul cas city Ulaanbaatar Darkhan
bin/zuvlul status
curl -L -X PUT --data hello http://127.0.0.1:8002/v1/kv/greeting
```

`bin/zuvlul help` lists everything, including adding and removing servers.

## What it does

- **Raft**: elections with pre-vote, log replication with pipelining and fast
  backtracking, the current-term commit rule, snapshots, leader step-down
  without a majority, and membership changes one server at a time.
- **Storage**: a checksummed write-ahead log, fsync before every promise,
  recovery from torn writes, atomic checkpoints.
- **Store**: get, put, delete and compare-and-swap, all linearizable. Reads do
  not go through the log; the leader confirms with a majority that it still
  leads (ReadIndex) and does not rely on clocks. Retried writes take effect once,
  through client sessions.

## How it is built

```mermaid
flowchart TB
  subgraph pure["Deterministic: no goroutines, clocks or I/O"]
    replica --> raft["raft<br/>consensus"]
    replica --> wal["wal<br/>storage, over a small FS interface"]
    replica --> kv["kv<br/>state machine and sessions"]
  end
  server["server<br/>TCP, HTTP, timers, real files"] --> replica
  sim["sim<br/>virtual time, network and disks"] --> replica
  sim --> linear["linear<br/>linearizability checker"]
  client --> server
```

The important decision is the middle layer. `replica.Replica` is a complete
server that takes ticks, messages and requests, and returns what to send. The
real server and the simulator both drive this same type, so what is tested
under simulated faults is what runs.

Other decisions:

- **Persist, then speak.** `raft.Ready` lists state to store and messages to
  send, and the messages may leave only after the fsync. A leader therefore
  does not write its disk in parallel with its followers. That costs one disk
  write of latency and removes a class of bugs.
- **One fsync per batch.** The server's main loop takes all waiting input, up to
  1024 items, before it processes, so load turns into larger batches.
- **Torn or corrupt?** Every batch is one frame, synced before the next one is
  written. So only the last frame can be torn by a crash, and it is cut off. A
  bad frame *followed by a good one* means that acknowledged data was damaged,
  and the server refuses to start.
- **A failed fsync is final.** The server stops, because after an error the
  kernel may have dropped the data and a retry could falsely succeed.

## How it is tested

**Simulation.** `sim` runs up to five servers, their network, disks and clients in one
goroutine under virtual time. A seed decides everything: loss, delay,
reordering, duplication, partitions (also one-way), pauses, disagreeing clocks,
membership changes, and crashes, including in the middle of a disk write and
during recovery. A crash loses unsynced data, tears it, or leaves holes in it.

After every step it checks election safety, append-only leaders, log matching,
leader completeness, state machine safety, durability of promises and equal
replica state. Then all faults end, and every client must make progress and all
replicas must converge. Finally the history that the clients saw is checked for
linearizability.

The last full run, seeds 0 to 19999: no violation, 10 histories too hard to check
within the step limit. It included 477,252 crashes (148,329 of them inside a disk
write), 587,822 partitions, 266,879 elections, 25,328 membership changes and
5,107,277 completed client operations.

A failure prints its seed. The same seed gives the same run, event by event:

```bash
go run ./cmd/zuvlul sim -start 42 -seeds 1 -trace
```

**The linearizability checker** is a Wing-Gong search with Lowe's memoisation.
It agrees with an independent brute-force checker on 60,000 small random
histories. It also checks a real cluster in the tests: real sockets and files,
while leaders are stopped and cut off.

**Testing the tests.** A clean run means little unless a broken system fails. So
seven rules can be switched off, one at a time. This is how many of 1000 seeds
notice, judged by the invariants, and judged only by what clients could see:

| Rule removed | Invariants | Clients only |
|---|---:|---:|
| nothing | 0 | 0 |
| only current-term entries commit by counting (Figure 8) | 11 | 0 |
| one vote per term | 214 | 0 |
| vote only for an up-to-date log | 822 | 377 |
| confirm leadership before a read | 28 | 28 |
| read only through the leader | 786 | 786 |
| apply each client command once | 540 | 540 |
| fsync before answering | 966 | 285 |

In the client view a stuck or unrecoverable cluster also counts as noticed. The
test suite is stricter there and demands a non-linearizable history. Two of
the defects were never visible to clients in these runs, which is why the
invariants exist.

Breaking the rules on purpose changed the simulator. At first, removing the
Figure 8 commit rule went unnoticed in thousands of seeds, so there is now a
profile in which leaders keep dying just as they commit, and another one that
isolates leaders whose clocks are slow.

```bash
go vet ./... && go test -race ./...
go run ./cmd/zuvlul sim -seeds 20000
go run ./cmd/zuvlul sim -defect all
```

## Performance

`scripts/bench.sh`: three servers and the load generator share one
machine, 100-byte values, 5 seconds per row. Every write is synced to disk on a
majority before it is acknowledged.

```
cpu:     Intel(R) Xeon(R) Processor @ 2.30GHz x 4
kernel:  Linux 6.18.44-fc-v4990
go:      go1.27.5
disk:    ext4
load:    5.75 6.24 5.68 (1, 5, 15 min, before the test)
clients   reads      ops/s    p50 ms    p95 ms    p99 ms    max ms  errors
      1      0%        996      0.82      2.21      4.70      8.43       0
      8      0%       3647      1.89      4.42      6.59     14.73       0
     64      0%      11069      4.96     11.53     16.13     30.08       0
      1    100%       3495      0.23      0.59      1.25     16.94       0
      8    100%       6586      0.80      3.87      7.26     40.53       0
     64    100%      10255      4.95     15.86     22.17     49.47       0
```

This was a shared virtual machine with other work running, so treat the numbers
as an order of magnitude. An fsync on its virtual disk takes well under a
millisecond, which many real disks do not match. With all servers on one disk and no network between
them, they say nothing about a real deployment.

`scripts/failover.sh` on the same machine: after `kill -9` of the leader, the
next write was committed after 0.9 to 1.3 seconds (five kills). The election timeout is 0.5 to 1 second.

## Limitations

**Security: there is none.** No TLS, no authentication, no authorisation, on
either port. Anyone who can connect can read and change all data, and anyone who
can reach the peer port can forge Raft messages. Raft also does not tolerate
malicious servers. For this reason `serve` accepts only loopback addresses
unless you pass `-insecure-expose`. Against web pages there are two basic guards:
a check of the `Host` header, and no cross-origin permission for writes.

Not built, or known to be weak:

- The whole state lives in memory, and a snapshot is written in one piece while
  the server waits. This suits small data sets, not gigabytes.
- Snapshots are sent as one message of at most 1 GiB, not in chunks.
- A new server counts towards the majority at once. There is no learner stage,
  so adding an empty server to a small cluster lowers its fault tolerance until
  the server catches up.
- No leadership transfer, no reads from followers, no joint consensus.
- If a majority of the disks is lost for good, there is no tool to recover.
- A server that lost its disk must not return under its old ID; it could vote
  twice. Remove it and add a new ID.
- Damage to the very last frame of a log looks the same as a torn write and is
  cut off, even if that frame had been acknowledged.
- The session table holds 4096 sessions. If a session is dropped during a retry,
  the client reports "outcome unknown" instead of guessing.
- Writes through `PUT` and `DELETE` on `/v1/kv/` have no session, so repeating
  one by hand may apply it twice.
- Simulation finds bugs, it does not prove their absence. Histories that need
  too many steps to check are counted and reported, not hidden.
- Tested on Linux only.

## Sources and credit

- D. Ongaro, J. Ousterhout, *In Search of an Understandable Consensus Algorithm*;
  D. Ongaro, *Consensus: Bridging Theory and Practice*.
- J. Wing, C. Gong, *Testing and Verifying Concurrent Objects*; G. Lowe, *Testing
  for Linearizability*.
- [etcd-io/raft](https://github.com/etcd-io/raft): the shape of the core, a state
  machine that returns a `Ready`, and the probe, replicate and snapshot states of a
  follower are its ideas. Comparing the two also exposed a gap here: the
  uncommitted log was limited in entries but not in bytes.
- [hashicorp/raft](https://github.com/hashicorp/raft): its test list, like
  etcd's, suggested the tests for servers with diverged terms. One difference is
  deliberate: it refuses votes to servers outside the configuration, while zuvlul
  grants them, as the thesis advises, and relies on pre-vote against disruption.
- [Porcupine](https://github.com/anishathalye/porcupine), a well-known checker of
  the same family.

No code was copied from these projects.

MIT licence.
