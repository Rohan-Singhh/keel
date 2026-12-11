# Keel

A durable job queue and workflow engine, written from scratch in Go, with a TypeScript SDK and a live control room.

Keel writes every step of your work to its own log on disk before doing it, so a crash never loses a job and a workflow resumes from the exact step where it stopped.

**Status:** early. Stage 1 (write-ahead log and crash recovery) is being built. See [docs/PRD.md](docs/PRD.md) for the full plan.

Keel is a learning project. It is not meant for production use.
