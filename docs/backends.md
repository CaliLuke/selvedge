# Persistence backends

[Documentation](README.md) · [Operations](operations.md)

Use `WithDatabase` for the built-in SQLite and PostgreSQL stores.
Use `WithBackend` to supply a [backend.Open](../backend/store.go) function to
`NewApp` or `OpenProducer`. The last of those options wins. For example, an
application can run [embedded SurrealDB 4](../surrealdb/README.md) with

```go
open := surrealdb.New("surrealkv://./workflows")
app := selvedge.NewApp(selvedge.WithBackend(open))
```

The factory runs once per start, including after a completed shutdown. Each
successful call must return a ready store with its own lifetime. Its context
only controls opening. Release resources on an open error. After a successful
open the app or producer owns one call to `Close`. A factory can share an
embedded engine across handles if closing one leaves the others usable.

`app.Backend()` returns the current [backend.Store](../backend/store.go) for
inspection. The existing `app.Storage()` exposes SQL facilities and returns
nil for non-SQL backends. SQL options such as `WithAutoMigrate`,
`WithMigrationsFS` and `WithListenNotify` apply to the built-in stores.
A custom backend manages its own schema and must tolerate concurrent startup
within its supported deployment model.

## Implement a backend

The contract groups operations by workflow behavior. The runtime never needs
a driver, SQL connection or open transaction. Keep these guarantees when
implementing it.

* **Ownership.** Grant a fresh epoch on each acquisition, including reacquisition
  by the same worker. Use one store clock for grants and expiry. Renew only
  unexpired leases. Recovery must find expired leases even when runnable is false.
  Releasing a lease must preserve input that arrived during execution.
* **Guarded writes.** Call [CheckCommit](../backend/fence.go) before a workflow
  mutation. Verify the stored instance ID, owner and epoch in the same atomic
  operation as the changes. Use `ContextFence` for methods carrying the token
  through the context. Report rejected workflow writes through `RejectFence`.
  Activity attempts use an independent claim epoch and expiry. Reject stale
  attempts with `ErrFenced` without invalidating the workflow lease.
* **History.** Enforce uniqueness of command key and sequence within an instance.
  Repeating a matching command preserves the first stored result. Conflicting
  commands return `ErrHistoryKeyConflict`. Distinguish a pending nil byte slice
  from the bytes of JSON `null`. Return pages in increasing event ID order.
* **Delivery.** Commit each observation, delivery positions, signal consumption,
  timer retirement and scope cancellation together. Preserve the original result
  if the caller retries after losing the acknowledgement.
* **Wakeups.** Persist the runnable flag atomically with new input, timer
  results and activity completion. Closing a child can fill a parent result and
  wake it in the same commit. Closing a parent requests cancellation of its
  running children. Polling must recover all work even if notifications are lost.
* **Snapshots.** Bind instance state, command results and delivered signals
  to the same revision. Reads cannot change ownership. Release database
  resources before calling workflow code, query handlers or writers.

## How replay reads history

Live attempts, queries, stored replay checks and streaming exports use the
[ReplayReader contract](../backend/replay.go). A reader needs no open
transaction between requests.

1. `OpenReplay` reads one instance, its cancellation flag, revision and
   event and command counts. Maintain those counts on writes so opening a
   view never scans the log. `Describe` stops here.
2. `ReplayPage` returns up to 32 headers after an exclusive cursor. Commands
   use increasing positive sequence numbers, preserving gaps. Lifecycle
   entries have sequence zero and sort bytewise by key. Diagnostic pages
   use insertion ID. A short page ends the stream. Include creation time,
   encoding, delivery position, value presence and combined payload size.
3. `HistoryBatch` loads immutable values by key within the instance. A
   pending command with reservation data uses `HistoryReservations` so even
   a large concurrent completion stays unread. A pending command without
   reservation data needs no payload read. Preserve the difference between
   a missing result and recorded JSON `null`.
4. `ReplayKey` checks a particular command or its delivery position.
   `ReplaySignalStats` returns the count and first ID of signals visible on a
   channel at the current command position. `ReplaySignals` pages delivered
   positions by increasing ID for export. Live attempts see their own
   committed deliveries. Await candidates are visible only while evaluating
   their predicate.

Replay checks each issued command against the next header and detects
leftover commands by looking ahead. It discards consumed pages. Payload
reads stop at 32 events or 256 KiB, whichever comes first. An oversized
event is fetched alone. These limits cover replay buffers. Instance input
and output, a single event, driver buffers, encoded output, live delivery
batches, cancellation targets and values retained by workflow code or a
destination have their own sizes.

## Query, export and verification snapshots

A workflow can advance between any two reads. An upper bound on event IDs
alone cannot freeze an existing reservation or a signal that is later
consumed. Track when each command was issued, filled and delivered, and
when each signal was delivered and consumed. Preserve the original pending
header on fill. For example, a timer filled at revision 12 must still look
pending when a reader at revision 11 first reaches its page.

SQLite and PostgreSQL maintain revisions and counts with transactional
triggers. SurrealDB commits the counters, headers and ordered record keys
together. Each backend releases its connection or mutex after each read.
A backend must keep immutable values available while a view is in use.
A missing required page or value fails the read.

Queries and `ReplayInstance` follow issue order. Verification reads the
failure envelope separately when needed. A storage failure propagates to
the caller and a failed live read releases the attempt for retry.
`ExportHistoryTo` writes lifecycle rows first, then commands, then signal
positions. APIs that explicitly return complete collections, including
`ReadSnapshot`, `ReadSnapshotIndex`, `HistoryIndex` and `DeliveredSignals`,
materialize those results. The streaming paths do not call them.

## Run the conformance tests

Use the [shared suite](../backend/backendtest/suite.go) from a backend's own
test package. Supply an empty durable database that the factory can reopen.
Run without workers or pollers.

```go
func TestContract(t *testing.T) {
    backendtest.Run(t, surrealdb.New(t.TempDir()))
}
```

The suite covers lease contention and expiry, history conflicts, bounded reads,
late completion, signal consumption between pages, observation rollback,
activity retries and timeouts, child results, timers,
cancellation, filtering, leadership and reopening. Add backend-specific tests
for crash recovery, migration and failure modes. The [formal model](formal/Selvedge.md)
describes the concurrency and replay properties behind the tests.

## Measure history reads

`backendtest.BenchmarkHistory` seeds 1,024 commands with 16 KiB results.
It measures opening a view and reading the first command or all commands.
Run these commands from the repository root after building the native library.

```sh
go test -run '^$' -bench BenchmarkSQLiteHistory -benchtime=1x .
go test -tags=integration -run '^$' -bench BenchmarkPostgresHistory -benchtime=1x .
(cd surrealdb && go test -run '^$' -bench BenchmarkSurrealHistory -benchtime=1x .)
```

`header-pages/op` counts metadata pages and `batches/op` counts payload reads.
`max-batch-B` measures the largest batch of raw payloads. `B/op` counts
cumulative Go allocations and excludes native allocations. To compare
latency, run multiple iterations under the same build and database settings.
