// Package queue is the service layer for jobs: it turns a request into an
// event, commits it to the store, and turns the store's Result into an
// answer.
//
// What it does:
//   - Validate input (queue names, sizes, ranges) and fill in defaults.
//   - Add everything Apply is not allowed to make: the time (from an
//     injected clock), new ids, and retry times with random jitter.
//   - Long-poll: a lease request that finds nothing waits for a job to
//     become ready instead of returning at once, without writing to the log
//     while it waits.
//
// What it must never do:
//   - Hold job state. Every fact lives in the store; the only thing kept
//     here is a set of wake-up channels for waiting lease requests, and
//     losing those loses nothing.
//   - Decide what Apply decides: which jobs a worker gets, whether a lease
//     is still valid, retry or dead. A read before the commit is only a
//     hint for when to try.
package queue
