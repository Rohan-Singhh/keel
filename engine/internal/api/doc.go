// Package api is Keel's HTTP interface: JSON in and out, plus a
// Server-Sent Events stream of every applied event.
//
// What it does:
//   - Decode and size-check request bodies, call the queue or workflow
//     service, encode the answer.
//   - Map errors to HTTP: {"error": "...", "code": "..."} with a fitting
//     status (see errors.go).
//   - Stream applied events from the store's subscribe hook.
//
// What it must never do:
//   - Make queue or workflow decisions. Validation of meaning (ranges,
//     names) is the services'; what happens to a job or a workflow is
//     State.Apply's.
//   - Hold a request open without watching its context: long polls and
//     event streams end when the client leaves or the server shuts down.
package api
