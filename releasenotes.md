## Unreleased

- **Breaking change for SQL Server consumers ([#91](https://github.com/nstoredev/NStore/issues/91)).** NStore.Persistence.MsSql now uses `Microsoft.Data.SqlClient` 6.1.8 on `netstandard2.0`, `net8.0`, and `net10.0`. Migrate both the connection and transaction passed to `IMsSqlAsyncContext.Join` or `MsSqlContext`, update `SqlException` handlers to the new namespace, and recompile your application. The driver enables encryption by default. Configure a trusted server certificate whose name matches the connection string.
- A reused lambda subscription clears `Failed` after a successful completion or consumer-requested stop. `LastError` and `FailedPosition` retain the most recent error for diagnostics.
- A multipartition subscription starts once and completes after the whole read, including empty requests. InMemory also reports completion for a missing partition. `OnNextAsync` callbacks are awaited serially within each read, including reads across partitions.
- SQL Server global reads report SQL Server errors encountered while opening the database through the subscription after retries, allowing the poller to try again. A voluntary stop during a partition read reports the partition index to `StoppedAsync` across providers.
- Global reads complete at zero for empty ranges or non-positive limits, and at the last delivered position otherwise. Cancellation reports the last delivered position, or zero before delivery. Empty polls preserve the poller's acknowledged checkpoint when notifying the subscription.
- MongoDB global reads report the offending chunk position when payload deserialization fails, allowing polling to retry the failed chunk without replaying earlier successful deliveries. Each subscription logs the first failure immediately and repeats the log every five minutes while the same error persists at that position. Set `MongoPersistenceOptions.RepeatedGlobalReadErrorLogInterval` to change the interval, or to zero to log every attempt. `OnErrorAsync` still receives every failure.
- A duplicate stream index now raises `DuplicateStreamIndexException` during a batch append. Duplicate operation IDs still return `null`. The decorator faults writes left unresolved when a batch finishes.
- Synchronous disposal of `PersistenceBatchAppendDecorator` waits for accepted writes to drain and propagates shutdown errors. A stalled provider can block disposal indefinitely. To limit the wait, pass a cancellation token to `ShutdownAsync`. Cancellation ends that caller's wait while the shared shutdown continues.
- SQLite now rolls back failed batch appends and reports the error to callers. An invalid stream index submitted through the batch decorator fails only that append. MongoDB batch retries preserve results for writes that already committed.
- Repository loads now preserve tracked aggregates and their uncommitted changes. Overlapping reads of an aggregate return the fully loaded instance. Failed or cancelled reads no longer leave partial aggregates in the cache. Batch saves capture and validate the batch size and writer limit at entry, and reconcile tracked state after failures. Later changes to the options apply to subsequent calls.
- Parallel batch appends on `netstandard2.0` now match modern targets when cancellation overlaps a writer failure. Caller cancellation takes precedence. If a writer fails and cancels its siblings, the caller receives the original failure. Snapshot reads receive the loop token and wait for active reads to finish before propagating cancellation.
- A snapshot creation failure after events commit is logged and no longer interrupts reconciliation of the remaining aggregates in a batch save.
- `DefaultSnapshotBatchStore.AddManyAsync` completes when snapshots are queued. Writes may still be pending. Await `DisposeAsync` to drain accepted snapshot writes. Concurrent disposal calls now await the same drain operation. Snapshot writes remain best effort.
- In-memory persistence now releases locks correctly when simulated I/O fails or switches threads. Looking up a null operation ID returns no chunk.
- Stopping the poller before its worker starts now signals shutdown completion. The new `PollingClient.Start(Action<Exception>)` overload reports a terminal worker error once. Voluntary shutdown and recoverable subscription errors leave the callback silent. The parameterless `Start()` remains available.
- MongoDB extension benchmarks cap jobs per call with the configurable `MaxJobsPerExtensionCall` limit (default `1000`), validating measured and warm-up counts before allocation. CSV output distinguishes append-call throughput from overall throughput. Both MongoDB batch benchmarks now have a four-minute timeout per test.
- Docker and CI tests now use the Azure SQL Database container. CI also exercises the `netstandard2.0` parallel-operation fallback. NuGet publishing uses trusted publishing.

## 1.4.0

- **Breaking change for custom providers.** `IPersistence` now extends `IPartitionPersistenceSync`. Implement the four synchronous partition reads when upgrading a custom provider. Custom SQL persistence options must also implement `GetContext()` to create a synchronous SQL context.
- Added synchronous partition reads to the in-memory and SQL providers and forwarded them through the persistence decorators.
- Fixed MongoDB and SQL forward and backward partition reads with a non-positive limit. They now return no chunks.
- Updated dependencies, including the MongoDB driver to 3.9.0.

## 1.3.0

- **Breaking (delivery semantics):** `PollingClient` now advances its position only **after** `ISubscription.OnNextAsync` completes successfully. A faulted or cancelled `OnNextAsync` no longer advances the checkpoint, so the chunk is retained and redelivered on the next poll (and after a restart from the last acknowledged position). Previously the position was advanced *before* dispatch, which permanently skipped any chunk whose consumer threw.
- **Behavioral change to be aware of when upgrading:** consumers that previously threw from `OnNextAsync` had that chunk silently skipped and processing continued; they will now see the chunk retried instead. Delivery is **at least once** — make side effects idempotent using a stable chunk identity. A chunk that always fails will be retried indefinitely (there is no dead-letter/max-retry for consumer failures, unlike the existing five-attempt hole-skip policy), so a permanently failing chunk blocks the projection and re-invokes `OnErrorAsync` each poll.
- `Subscription.Stop` semantics are unchanged: the current chunk is acknowledged, then polling stops before the next chunk.
- `ISubscription` documentation updated to describe the acknowledgement contract; `OnErrorAsync` now explicitly states the failed chunk is not acknowledged and durable checkpoints must not be advanced from that callback.
- Added a Docker harness that runs provider tests against real backends on .NET 6 and .NET 10 and saves per-suite test results.

## 1.2.0

- Added `IPartitionPersistenceSync` and implemented it for MongoDB. Callers can read a partition forward or backward, find the last chunk at or below an index, or look up a chunk by operation ID synchronously.

## 1.1.0

- Added synchronous Mongo persistence initialization support with `Init()`, plus safer Mongo cleanup via `DropAsync()` when collection drop permissions are limited.
- Improved cancellation handling across persistence implementations so cancelled subscriptions stop cleanly instead of surfacing errors.
- Removed LiteDB persistence and related tests/build packaging from the solution.

## 1.0.0

- Improved aggregate validation and failure reporting in `BatchRepository`. Parallel operations preserve cancellation information, and batch appends report failures consistently across target frameworks.
- Batch snapshot writes are best effort. Snapshot failures are logged and do not fail the aggregate save. Fixed a race during snapshot store disposal.
- Expanded MongoDB performance tests with configurable write scenarios.

### Migrating custom snapshot stores from 0.21.0 to 1.0.0

`ISnapshotBatchStore` now extends `IAsyncDisposable`. If you implemented the 0.21.0 interface, add `DisposeAsync()` and recompile your store against 1.0.0.

- **Store with a write queue.** Use the same synchronization for enqueue and shutdown. In `DisposeAsync()`, stop accepting new batches, signal the worker to drain all previously accepted batches, and `await` the worker. Release the queue's synchronization resources after the worker exits. Snapshot writes are best effort: draining waits for the write attempts to finish.
- **Store without a write queue.** If `AddManyAsync` already awaits the writes and the store owns no resources that need disposal, return a completed `ValueTask` with `public ValueTask DisposeAsync() => default;`. If the store owns resources, release them in `DisposeAsync()` and await any asynchronous cleanup.

The component that owns the store should use `await using` or await `DisposeAsync()` at shutdown. `BatchRepository` receives the store from its caller and leaves its lifetime to that owner.

## 0.21.0

- Introduced BatchRepository for batch operations.
- Improved the interface for IPersistence to support batch operations.

## 0.20.2

- Fixed a potential memory Leak for missing dispose in CancellationTokenSource and ReaderWriterLockSlim.
- Fix usage of ReadWriteLockSlim to avoid potential deadlocks.


## 0.20.1

- Upgraded MongoDb Driver to 3.4.2.

## 0.20.0

- Upgraded MongoDb Driver to 3.1.0.

## 0.19.0

- Upgraded MongoDb Driver to 2.30 to easy transition to V3 https://github.com/mongodb/mongo-csharp-driver/releases/tag/v2.30.0

## 0.18.3

- Updated workflow for CI (uses v2 of the upload artifacts that was deprecated.)

## 0.18.2

- Updated mongodb driver to 2.28 (first version that is signed)

## 0.18.1

- Better error message when race position happens.

## 0.18.0

- Updated Testing libraries.
- Updated System.Data.SqlClient
- Updated MongodbDrivers
- Centralized package management for nuget.
- Fixed build and symbol indexing.

## 0.17.0

- Updated Mongodb Drivers to 2.23.1
- Updated some basic dependencies.

## 0.16.1

- Updated Mongodb driver to 2.21
- Updated libraries for test (xunit, test runner)

## 0.16.0

- Externalized creation of Mongodb client to allow the creation of a single MongoClient

## 0.15.1

- Forced Mongodb drivers to use LINQ 2 provider due to excessive number of bugs for LINQ 3
- Added support for symbol server outside of azure devops with internal builds.

## 0.14-0.15

- Mostly driver updates.

## 0.13.0

- Added multi partition read.

## 0.12.1

- Fixed github action CI.

## 0.12.0

- Updated references
- Bumped full framework to 4.8

## 0.11.x

- Added ability to use a readonly connection on MongoDb persistence layer.

### Breaking Changes

- IPersistence does not support anymore the AppendAsync method, you should use a Stream class to have this behavior. This is part of removing the support of IPersistence for generation of Index value.

## 0.10.4

- Disabled parallelism on tests.

## 0.10.3

- Updated mongodb driver to latest version

## 0.10.2

- Updated mongodb driver to latest version

## 0.10.1

- Updated mongodb driver to latest version
- Fixed cake build.

## 0.9.0

- Minor fixes

## 0.8.2

- Fix wrong merge.

## 0.8.1

- Updated mongodb Driver 
- Updated to latest version of Newtonsoft.Json

## 0.8.0

- Minor modification to Sql Persistence.

## ...
