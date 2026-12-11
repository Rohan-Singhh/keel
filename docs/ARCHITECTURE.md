# Architecture

This page grows one stage at a time. It shows what exists today.

## Today (stage 1): one node, no network

```
          caller
            │  store.Commit(event)
            ▼
 ┌────────────────────────┐
 │ store                  │   State.Apply(event)  ← pure: no disk, no clock
 │  in-memory jobs        │   applied strictly in log order
 └───────────┬────────────┘
             │  wal.Append(bytes)        wal.Replay(fn)  on startup
             ▼
 ┌────────────────────────┐
 │ wal                    │   one writer goroutine
 │  batches → write → sync│   one sync per batch (group commit)
 └───────────┬────────────┘
             ▼
   data/wal/00000000000000000001.wal
            00000000000000014381.wal  ...
```

## Where each guarantee comes from

| Guarantee | Where |
|---|---|
| Acknowledged means on disk | `wal.Append` returns only after `commit` synced its batch (`internal/wal/writer.go`) |
| Crash mid-write is harmless | length + CRC-32C per record; `wal.Open` cuts a torn tail (`internal/wal/log.go`) |
| Restart gives the same state | `State.Apply` is pure; `Store.Commit` applies in log order; `Store.Open` replays (`internal/store/`) |
| Real corruption is not hidden | a bad record before the last segment stops `wal.Open` with `ErrCorrupt` |

## Coming next

- Stage 2: `queue` package and HTTP `api` on top of `store`; TypeScript SDK.
- Stage 5: `raft` sits between `store` and `wal`: `Commit` goes through the leader and is applied once two of three nodes hold it.
