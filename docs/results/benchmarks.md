# Benchmarks

Machine: [README.md](README.md) (i5-11260H, NVMe SSD, Windows 11, Go 1.27.4, Node 24; everything on one laptop). Measured 2026-12-12. fsync on unless a row says otherwise. Each benchmark ran several times; tables show every run and the low to high range. This laptop swings 2 to 3 times between runs minutes apart: treat these as rough, and as this machine's.

## Summary

| What | Result (low to high) | PRD target |
|---|---|---|
| Single-node submit over HTTP, 1 client | 1,460 to 2,520 jobs/s | |
| Single-node submit over HTTP, 8 clients | 8,580 to 12,150 jobs/s | 5,000+ jobs/s: met |
| Single-node submit over HTTP, 64 clients | 23,000 to 40,900 jobs/s | |
| 3-node submit over HTTP (Raft), 1 client | 740 to 920 jobs/s | |
| 3-node submit over HTTP (Raft), 8 clients | 1,410 to 1,610 jobs/s | |
| 3-node submit over HTTP (Raft), 64 clients | 1,450 to 1,670 jobs/s | |
| End-to-end order workflows, 3 nodes, no faults | 162 to 224 orders/s | |
| Replay of a 1,000,000-record log (136 MB) | 2.46 to 2.64 s | under 5 s: met |
| Leader killed until a new leader acknowledged a write | 468 to 815 ms, median 604.5 ms (20 runs) | under 2 s: met |

## Submit throughput: `keellab bench`

`POST /v1/jobs` over HTTP with keep-alive, each job with its own idempotency key and a ~40-byte payload; every job acknowledged only after its sync (one node) or after a majority synced it (three nodes). 20,000 jobs per measurement (5,000 with one client).

### One node (no Raft: the stage 1 to 4 path)

```sh
bin/keellab bench -nodes 1 -runs 3
```

| Set | Run | 1 client | 8 clients | 64 clients | p50 / p99 at 64 (ms) |
|---|---|---|---|---|---|
| 10:05 | 1 | 1,712 | 9,810 | 27,016 | 2.1 / 6.6 |
| 10:05 | 2 | 1,821 | 9,358 | 26,775 | 2.1 / 6.8 |
| 10:05 | 3 | 1,462 | 8,579 | 23,016 | 2.2 / 16.7 |
| 10:19 | 1 | 1,739 | 11,880 | 36,429 | 1.6 / 4.1 |
| 10:19 | 2 | 2,515 | 12,127 | 40,893 | 1.4 / 4.2 |
| 10:19 | 3 | 2,499 | 12,148 | 40,774 | 1.5 / 3.4 |

jobs/s. One client is one sync per job (p50 0.5 ms); more clients share each sync (group commit). Same build both sets; the difference is the laptop.

### Three nodes (Raft)

```sh
bin/keellab bench -nodes 3 -runs 3
```

| Build | Run | 1 client | 8 clients | 64 clients | p50 / p99 at 1 (ms) | p50 / p99 at 64 (ms) |
|---|---|---|---|---|---|---|
| before 7d66425 | 1 | 105 | 176 | 179 | 8.9 / 22.6 | 330 / 1,074 |
| after 7d66425 | 1 | 919 | 1,607 | 1,673 | 1.0 / 2.7 | 37.8 / 71.2 |
| after 7d66425 | 2 | 737 | 1,434 | 1,546 | 1.0 / 11.7 | 40.5 / 77.7 |
| after 7d66425 | 3 | 772 | 1,413 | 1,454 | 1.0 / 6.0 | 41.1 / 87.3 |

**What the first run found.** The first three-node run gave about 9 ms per write and a ceiling near 180 writes/s whatever the number of clients, with fsync on or off (`keeld -nosync` gave the same). An in-process test with three hosts over real HTTP showed 0.2 ms per write on memory storage and 11 ms on the wal storage: every `Entries` call (the leader reads each new entry to send it, every node reads it again to apply it) opened the segment file, and an open cost milliseconds on this Windows machine. Commit 7d66425 keeps the newest 4,096 entries in memory (test first: `TestWALStorageServesRecentEntriesFromMemory`). The before row is that one run, stopped once the cause was clear.

**What is still slow.** Three nodes take about 1,500 writes/s at 8 or 64 clients: more clients only add latency. Each proposal batch becomes one append message per follower, and each follower's messages go one POST at a time, so the cluster is limited by message round trips, not by the disk; when a follower's queue of 64 messages fills, messages are dropped and resent on the next heartbeat. Not fixed: batching several queued appends into one message (or a pipelining window, as etcd does) is the next step. The three nodes also share one SSD, so each write costs at least two syncs on the same device.

## End-to-end order workflows: `keellab chaos -faults=false`

```sh
bin/keellab chaos -faults=false -orders 3000 -rate 500 -work-ms 0 -out-of-stock-every 0
```

The whole stack: the order app places orders as fast as it can (asked for 500/s), each order is a workflow start plus four steps, each step a lease and an ack (about 10 log entries per order), workers in Node with no simulated work, three nodes, fsync on. orders/s = orders / time until every workflow finished.

| Run | Orders | Placing (s) | All finished (s) | orders/s | Lost | Duplicated |
|---|---|---|---|---|---|---|
| 1 | 3,000 | 6.3 | 13.8 | 217 | 0 | 0 |
| 2 | 3,000 | 6.1 | 13.4 | 224 | 0 | 0 |
| 3 | 3,000 | 6.2 | 13.9 | 215 | 0 | 0 |
| 4 | 10,000 | 28.4 | 61.8 | 162 | 0 | 0 |

The longer run is slower: picking a job to lease scans every open job in its queue, and stats scan every job (LIMITS.md, stage 2), so cost per order grows with the backlog. About 2,000 committed entries per second at 220 orders/s, in line with the three-node submit ceiling above.

## Recovery of a 1,000,000-record log: `keelctl recover`

```sh
bin/keelctl bench data/rec -n 1000000 -writers 64 -nosync     # builds the log in 18.9 s
bin/keelctl recover data/rec
```

| Run | Records | Log | Seconds | Records/s |
|---|---|---|---|---|
| 1 | 1,000,000 | 136.4 MB | 2.644 | 378,239 |
| 2 | 1,000,000 | 136.4 MB | 2.636 | 379,425 |
| 3 | 1,000,000 | 136.4 MB | 2.460 | 406,444 |

`recover` does what `keeld` does at start: read every record, check its CRC, apply it to fresh state. All three runs followed building the log, so the files were likely in the operating system's cache; a cold read from the SSD was not measured (Windows offers no simple way to drop the cache). The log is single-node (`keelctl bench` writes jobs only); a cluster node replays the same way. No snapshots, so this grows linearly with the log.

## Failover: `keellab failover`

```sh
bin/keellab failover -runs 20         # uses ports 7070-7072: stop npm run demo first
```

Kill the leader (process kill), then time until another node serves and until a write is acknowledged. keeld defaults: 50 ms tick, election timeout 500 to 1000 ms, heartbeat 100 ms, fsync on.

| | min | median | max |
|---|---|---|---|
| new leader seen serving | 470 ms | 600 ms | 817 ms |
| first write acknowledged | 468 ms | 604.5 ms | 815 ms |

Every run: 815, 650, 649, 622, 488, 518, 554, 468, 625, 588, 502, 542, 640, 682, 537, 518, 657, 615, 594, 619 ms (first write acknowledged). Stage 5's 30 runs gave 0.48 to 1.14 s, median about 0.65 s. Most of it is the election timeout. A time just under 500 ms is possible because a follower's timer may already have been running when the leader died.

**Medians.** `keellab failover` printed 605 and 615 ms: for an even number of runs it took the upper of the two middle values. The medians above are the mean of the middle two (600 and 604.5 ms), and the tool now computes them that way. Stage 5's "about 0.65 s" over 30 runs was taken the same way, so it reads slightly high.

**Why "serving" can come after the first write.** The first write's time is measured directly: from the kill until the client's write is acknowledged. "Serving" is when keellab's own poll (every 10 ms, one HTTP status request to each node, times kept in whole milliseconds) first saw the new leader serving, so it trails the real moment by up to a poll and a request. In 12 of the 20 runs the write was acknowledged before the poll noticed; the largest gap was 8 ms. Treat the write column as the failover time; the tool now labels the other one "seen serving".

## The log alone: `keelctl bench`

The stage 1 benchmark (no HTTP, no service layer: jobs straight into the store), re-measured with today's build:

```sh
bin/keelctl bench data/bench -n 20000 -writers 1      # and -writers 8; -n 200000 -writers 64
```

| Writers | Jobs | Run 1 | Run 2 | Stage 1 (2026-12-11) |
|---|---|---|---|---|
| 1 | 20,000 | 3,618 | 3,599 | 1,000 to 3,750 |
| 8 | 20,000 | 14,259 | 14,448 | 3,600 to 15,500 |
| 64 | 200,000 | 87,181 | 85,337 | 17,600 to 97,000 |

jobs/s. Within stage 1's range.
