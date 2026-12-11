// Package wal is Keel's write-ahead log: an append-only sequence of byte
// records stored in segment files on disk.
//
// What it does:
//   - Append a record and return only after it is synced to disk.
//   - Give every record back, in order, on Replay.
//   - On Open, detect a half-written record at the very end of the log (a
//     torn tail, left by a crash mid-write) and cut it off. A bad record
//     with more data after it is damage, not a crash: Open returns
//     ErrCorrupt and leaves the file alone.
//   - Read records by index (stage 5, for Raft): Open and every append
//     note where each record is, so a read is one positioned read.
//   - AppendBatch: several records, contiguous, one sync.
//   - TruncateAfter(n): delete every record after n (Raft's conflict
//     truncation), in an order that is safe to crash in at any step.
//
// Many callers can Append at once. A single writer goroutine collects
// whatever requests are waiting, writes them together and syncs the file
// once for the whole batch. This is group commit: durability costs one disk
// sync per batch, not one per record.
//
// What it must never do:
//   - Know what a record means. Records are opaque bytes; jobs and events
//     belong to package store.
//   - Tell a caller "ok" before that caller's record is synced.
//   - Cut records that may have been acknowledged. Only a file that ends
//     inside a bad record (or has only zeros after it) is cut.
//   - Retry a failed sync. After a sync error the operating system may have
//     dropped the data, so the log refuses all further appends. A failed
//     truncation is treated the same way.
//   - Touch a segment file from any goroutine but the writer's. Reads open
//     their own handles; truncation runs inside the writer goroutine.
package wal
