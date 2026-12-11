// Package workflow is the service layer for workflows: it validates a start
// request, adds an id and the time, commits a workflow_started event, and
// runs the ticker that fires durable timers.
//
// What it does:
//   - Validate step lists, names, input and keys (Start).
//   - Read workflows (Get).
//   - Tick: read the store's earliest timer; if it is due, commit
//     timers_fire with the current time (FireDue). A tick with nothing due
//     writes nothing.
//
// What it must never do:
//   - Advance a workflow. Entering the next step, failing, compensating and
//     firing timers all happen inside State.Apply (store/state_workflow.go,
//     store/state_timer.go), at one position in the log.
//   - Hold workflow state. The ticker's read of the next timer is a hint
//     for when to commit, never a decision about which timers fire.
package workflow
