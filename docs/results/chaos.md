# Chaos runs

Every run here is `keellab chaos` on the machine in [README.md](README.md): three keeld nodes (fsync on), the order app, two worker processes (`WORK_MS=50`, `LEASE_MS=5000`, `CONCURRENCY=8`), all on one laptop. How the run works and what each counter means: [docs/design/06-proof.md](../design/06-proof.md). All runs are after the two Raft review fixes (3eeabf1: a damaged log is refused; bc6949d: queued proposals resolve at close) and the shop's unknown-outcome fix (5fdba3c).

## Summary

| Run | Date | Seed | Orders | Rate | Faults every | Leader kills | Lost | Duplicated |
|---|---|---|---|---|---|---|---|---|---|
| 1 | 2026-12-12 04:23 | 101 | 10,000 | 50/s | ~4 s | 11 (+3 majority) | **0** | **0** |
| 2 | 2026-12-12 04:27 | 202 | 10,000 | 50/s | ~4 s | 6 (+4 majority) | **0** | **0** |
| 3 | 2026-12-12 09:52 | 303 | 10,000 | 50/s | ~4 s | 10 | **0** | **0** |
| 4 | 2026-12-12 09:56 | 404 | 20,000 | 80/s | ~3 s | 9 (+2 majority) | **0** | **0** |
| 5 | 2026-12-12 10:14 | 505 | 10,000 | 50/s | ~4 s | 8 | **0** | **0** |
| 6 | 2026-12-12 10:55 | 606 | 10,000 | 50/s | ~4 s | 10 (+1 majority) | **0** | **0** |

In all: **70,000 orders, 54 leader kills, 10 lose-majority faults, 33 leader cuts, 198 worker kills, 138 elections observed; lost 0, duplicated 0, stray effects 0.** One in-stock order was refunded (run 4, below).

"+N majority" counts the lose-majority fault, which kills the leader and a follower together.

## Every counter

| Counter | 101 | 202 | 303 | 404 | 505 | 606 |
|---|---|---|---|---|---|---|
| placed | 10,000 | 10,000 | 10,000 | 20,000 | 10,000 | 10,000 |
| submitted | 10,000 | 10,000 | 10,000 | 20,000 | 10,000 | 10,000 |
| failed submits | 0 | 0 | 0 | 0 | 0 | 0 |
| placement failures (no answer in 15 s) | 0 | 0 | 0 | 0 | 0 | 0 |
| completed | 10,000 | 9,500 | 9,500 | 18,999 | 9,500 | 9,500 |
| compensated (refunded) | 0 | 500 | 500 | 1,001 | 500 | 500 |
| unexpected refunds (refunded, not out of stock) | 0* | 0* | 0* | 1* | 0* | 0 |
| **lost** | **0** | **0** | **0** | **0** | **0** | **0** |
| **duplicated** | **0** | **0** | **0** | **0** | **0** | **0** |
| stray effects | 0 | 0 | 0 | 0 | 0 | 0 |
| bad lines | 0 | 0 | 0 | 0 | 0 | 0 |
| redeliveries | 572 | 632 | 645 | 996 | 260 | 241 |
| kill leader | 11 | 6 | 10 | 9 | 8 | 10 |
| kill follower | 3 | 2 | 1 | 4 | 0 | 6 |
| cut leader | 3 | 5 | 4 | 10 | 9 | 2 |
| cut follower | 2 | 5 | 5 | 6 | 3 | 2 |
| lose majority | 3 | 4 | 0 | 2 | 0 | 1 |
| kill worker | 28 | 30 | 27 | 54 | 31 | 28 |
| elections observed | 20 | 23 | 21 | 33 | 24 | 17 |
| placing (s) | 200.4 | 200.4 | 200.6 | 250.1 | 200.3 | 200.3 |
| all finished (s) | 201.2 | 221.8 | 245.9 | 530.8 | 204.1 | 207.5 |
| end-to-end orders/s | 49.7 | 45.1 | 40.7 | 37.7 | 49.0 | 48.2 |

\* Runs 1 to 5 predate the unexpected-refunds counter (bb8ef62); their value is compensated minus the orders placed out of stock (every 20th, none in run 1). Run 6 is the checker's own count.

Notes:

- Run 1 predates the out-of-stock option, so it has no refunds. Runs 2 to 6 place every 20th order out of stock (`-out-of-stock-every 20`, the default since 9bf7474), so refunds run under faults too.
- **Run 4 refunded one order that was in stock.** It placed exactly 1,000 orders out of stock (every 20th of 20,000), yet 1,001 orders were compensated. The checker at the time did not compare an order's outcome with whether it was placed out of stock, so this went unreported, and it is not an out-of-stock refund. The likely cause: the reserve step allows 3 attempts, and with 54 worker kills in that run, one order's reserve job lost its lease three times (each kill expires the lease of every job that worker held), went dead, and the workflow refunded the charge, as designed. The run's data directory was temporary and is gone, so the step cannot be confirmed now. It counts as compensated, not lost: the charge and the refund each happened once. Since bb8ef62 the checker counts such orders as **unexpected refunds**, and since a12a2cd `keellab chaos` fails a run that has any.
- Run 4 asked for 80 orders/s with a fault every ~3 s; the cluster did not keep up (it finished at 37.7 orders/s), so a backlog of running workflows built up and drained for about 280 s after the last order was placed. Nothing was lost while it drained.
- Runs 1 to 4 ran before 7d66425 (recent Raft entries kept in memory, found by the benchmarks: [benchmarks.md](benchmarks.md)). Runs 5 and 6 are after it (run 6 also after the wal, checker and keellab review fixes ccf4207, bb8ef62, a12a2cd), as the rule "re-run the chaos run after any Raft change" asks.
- Failed submits and placement failures are 0 in every run: no order waited more than 15 s for a leader, so every order the shop recorded was started.

## Reproduce

```sh
bin/keellab chaos -seed 101 -orders 10000 -rate 50 -fault-every 4s -json runs.jsonl
bin/keellab chaos -seed 202 -orders 10000 -rate 50 -fault-every 4s -json runs.jsonl
bin/keellab chaos -seed 303 -orders 10000 -rate 50 -fault-every 4s -json runs.jsonl
bin/keellab chaos -seed 404 -orders 20000 -rate 80 -fault-every 3s -json runs.jsonl
bin/keellab chaos -seed 505 -orders 10000 -rate 50 -fault-every 4s -json runs.jsonl
bin/keellab chaos -seed 606 -orders 10000 -rate 50 -fault-every 4s -json runs.jsonl
```

The seed fixes the fault plan (gaps, kinds, hold times, which candidate), not the timing, so a rerun gives the same kind of run with different counts. Each run writes child output to `chaos.log` in its temporary directory (the path is printed at the start).

## What this does not show

One machine, one disk; process kills and full network cuts only; minutes, not hours. See [LIMITS.md](../LIMITS.md), stage 6.
