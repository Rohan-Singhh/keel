# Results

Everything Keel claims about safety and speed, measured, with the command to measure it again. How each tool works and what each number does and does not prove: [docs/design/06-proof.md](../design/06-proof.md).

| File | Holds |
|---|---|
| [chaos.md](chaos.md) | every 10,000-order chaos run: date, seed, faults injected, every checker counter |
| [benchmarks.md](benchmarks.md) | submit throughput (1 node and 3), end-to-end orders per second, recovery of a 1,000,000-record log, failover; every run and the range |

## The machine

One laptop: Intel Core i5-11260H (6 cores, 12 threads), NVMe SSD, Windows 11, Go 1.27.4, Node 24. Every process of a run (three nodes, the order app, the workers, the measuring tool) shares that one machine and one disk. fsync is on unless a row says otherwise.

This laptop swings 2 to 3 times between runs minutes apart, so every benchmark is run several times and reported as low to high. Treat the numbers as this machine's, not Keel's: a slower disk or three separate machines give different ones.

## Reproduce

Build once from the repository root:

```sh
npm install
npm run build -w @keel/order-flow                     # SDK and order app
cd engine
go build -o ../bin/keeld.exe   ./cmd/keeld            # drop .exe off Windows
go build -o ../bin/keellab.exe ./cmd/keellab
go build -o ../bin/keelctl.exe ./cmd/keelctl
cd ..
```

Then, from the repository root (each uses its own ports; stop `npm run demo` first only for `failover`, which uses 7070-7072):

```sh
bin/keellab chaos -seed 101 -orders 10000 -rate 50                     # one chaos run (about 4 minutes)
bin/keellab bench -nodes 1 -runs 3                                     # single-node submit throughput
bin/keellab bench -nodes 3 -runs 3                                     # 3-node submit throughput
bin/keellab chaos -faults=false -orders 3000 -rate 500 -work-ms 0      # end-to-end orders per second
bin/keelctl bench data/rec -n 1000000 -writers 64 -nosync              # build a 1,000,000-record log
bin/keelctl recover data/rec                                           # time its replay
bin/keellab failover -runs 20                                          # leader kill to next acknowledged write
```

Add `-json FILE` to `keellab chaos` to append each report as one JSON line.
