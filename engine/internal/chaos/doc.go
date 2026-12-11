// Package chaos holds the fault switches the lab turns on: drop all
// traffic to and from given peers (a network cut), and slow every disk
// write (a slow fsync). All switches are off by default.
//
// Who checks them:
//   - the Raft HTTP transport, before sending a message to a peer and when
//     one arrives from a peer (both directions are dropped);
//   - GET /v1/cluster's peer queries, so a cut node really sees nobody;
//   - raft.WALStorage, which sleeps DiskDelay before each write.
//
// The switches are reachable over HTTP (Handler, mounted under /lab/) only
// when keeld starts with -lab.
//
// What it must never do:
//   - Change what a node decides. A switch only loses messages or delays
//     writes, which Raft must survive anyway; nothing here edits state.
//   - Cut client traffic. A cut node still answers clients (421 or 503).
package chaos
