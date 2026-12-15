# Embedded SurrealDB 4

This optional Go module links the SurrealDB **4.1.0** Rust SDK with the
SurrealKV storage engine through a small [native bridge](native/src/lib.rs).
The engine runs inside the Go process. Startup checks its major version.
SQLite and PostgreSQL users can build the parent module without Rust.

## Install in an application

Use Go 1.27.3 or newer, cgo, a C/C++ toolchain and a recent stable Rust
toolchain with Cargo. The first build compiles the database and needs several
GB of disk space. From your application module, install the Go adapter
and build its matching native archive outside the Go module cache.

```sh
go get github.com/CaliLuke/selvedge@v0.9.0 github.com/CaliLuke/selvedge/surrealdb@v0.9.0
adapter=$(go list -m -f '{{.Dir}}' github.com/CaliLuke/selvedge/surrealdb)
export CARGO_TARGET_DIR="$PWD/.cache/selvedge-surreal"
cargo build --locked --manifest-path "$adapter/native/Cargo.toml"
export CGO_LDFLAGS="-L$CARGO_TARGET_DIR/debug ${CGO_LDFLAGS:-}"
go build ./...
```

Keep the library search path in your build environment when testing or
linking the application. Rebuild the archive when updating the adapter.

## Build from this checkout

From the repository root, run

```sh
make -C surrealdb build
```

The default Go build links the development archive in `native/target/debug`.
For an optimized build, run `cargo build --locked --release` inside
`surrealdb/native` and pass `-tags=surrealdb_release` to the Go build.
Rebuild the archive after changing Rust code. Go's build cache does not track
external archive contents, so use a fresh Go build or force relinking after
native changes.

The adapter has its own `go.mod`. Its local replacement selects the parent
checkout during development. Applications using the published adapter
resolve the released parent module through Go's normal module selection.

## Use it

```go
import (
    "github.com/CaliLuke/selvedge"
    "github.com/CaliLuke/selvedge/surrealdb"
)

func newApp() *selvedge.App {
    return selvedge.NewApp(
        selvedge.WithBackend(surrealdb.New("surrealkv://./workflows")),
    )
}
```

Register workflows and activities, start the app and call `Shutdown` as in
[Getting started](../docs/getting-started.md). A plain directory path also
works. Use a dedicated local directory. URL query parameters, remote servers
and in-memory stores are unsupported. The adapter creates its own schema in
namespace `selvedge`, database `runtime`. It has no importer for SQL stores.

## Operating limits

* **One process per directory.** Apps and producers in the same process share
  a serialized writer and reference-counted handles. The final close shuts
  down the engine. Use PostgreSQL when workers run in separate processes.
* **On-demand reads.** Opening the database leaves workflow histories on disk.
  Each workflow, history entry, result, activity task, signal, timer and lock
  has its own record. Dispatch and polling use indexed fields. A mutation
  commits its affected records together. The adapter releases its working
  set after the operation. SurrealKV manages its own caches.
* **Replay memory.** Live replay uses a workflow revision and
  [bounded header and payload pages](../docs/backends.md#how-replay-reads-history).
  Queries, `ReplayInstance` and `ExportHistoryTo` use the same window. The
  adapter releases its mutex before calling workflow code or an output writer.
  Ordered record ranges let the reader seek to the next command or signal.
  Separate reservation records let an older snapshot read a pending timer or
  child without fetching a newly completed result. Delivery updates existing
  headers without loading the activity results or signal bodies being tagged.
* **Earlier directories.** Back up the closed directory before upgrading.
  On first open, the adapter converts the earlier `sv_document` format one
  workflow at a time. Each conversion removes the original document in the
  same transaction. An interrupted conversion resumes on reopen. Allow enough
  memory for the largest legacy document during migration. Earlier per-event
  stores get a one-time upgrade that builds ordered keys, records command
  counts, indexes reservations and separates signal values from positions.
  It reads one event or signal body at a time and skips upgraded records
  after interruption. The conversion is one-way. Restore the backup to use the earlier adapter.
* **Polling.** Other handles discover committed work by polling. The standard
  polling options control latency. SQL migration and listener settings have
  no effect here.
* **Failure handling.** Once a native commit starts, the caller waits for its
  outcome even if its context is cancelled. A native write error stops further
  operations on that engine. Close all handles and reopen before
  retrying. Back up the directory with the engine closed.

## Verify

From the repository root, run `make install-tools` and `make check-surrealdb`.
The latter checks Rust formatting and Clippy, Go module hygiene, vet, lint,
maintainability and race tests with an 80% Go statement coverage floor.
It runs the [shared contract](../docs/backends.md), a workflow across restarts,
and a subprocess that exits after committing a parent and child without
closing the database. Rust requires the rustfmt and Clippy components.
