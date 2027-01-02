## Unreleased

### Upgrade checklist

- **Breaking change in SQL Server ([#91](https://github.com/nstoredev/NStore/issues/91)).** Replace `System.Data.SqlClient` with `Microsoft.Data.SqlClient` 6.1.8 on `netstandard2.0`, `net8.0` and `net10.0`. Update `SqlConnection`, `SqlTransaction` and `SqlException` references, then recompile. Pass the new driver’s connection and transaction to `IMsSqlAsyncContext.Join` and `MsSqlContext`. The connection parameter still accepts `DbConnection`, so a legacy connection can compile but cause `InvalidCastException` in `CreateCommand`. Encryption is on by default. Check that the server certificate is trusted and matches the server name.
- **Repository lifetime.** Use one `Repository` or `BatchRepository` per unit of work. Await each load or save before the next operation, including `Clear()`. Overlapping calls throw `InvalidOperationException`. Saving a different instance with an already tracked ID throws `RepositoryMismatchException`.
- **Parallel batch options.** Recompile consumers and replace object initializers with `new ParallelBatchAppendOptions(batchSize: 1000, maxWriters: 4)`. Both limits must be positive. The constructor validates them immediately. Create a new instance to change the limits.
- **Batched writes.** Set `flushTimeout` to a positive value or `Timeout.Infinite`. Zero and other negative values now throw `ArgumentOutOfRangeException`. Handle `DuplicateStreamIndexException` when awaiting an `AsyncWriteJob` or a decorated append with a duplicate index. A duplicate operation ID still returns `null`.
- An ordinary `WriteJob` records `DuplicatedIndex` for a duplicate stream index and `DuplicatedOperation` for a duplicate operation ID.
- **Shutdown.** Prefer `await using` for `PersistenceBatchAppendDecorator`. Synchronous `Dispose()` now waits for all accepted writes and propagates errors. The five-second timeout is gone. A stalled provider can block disposal indefinitely, and blocking a thread needed by a provider continuation can deadlock. Cancelling `ShutdownAsync(token)` ends only that wait. Later disposal still waits for the writes. New appends after shutdown starts throw `ObjectDisposedException`.

### Polling and subscriptions

- A failed delivery leaves the checkpoint at the last acknowledged chunk. Empty polls preserve that checkpoint. After skipping a gap, a failed delivery is retried on the next poll. Keep consumer side effects idempotent.
- Use `PollingClient.Start(Action<Exception>)` to receive one notification if the worker terminates with an error. Normal shutdown and recoverable subscription errors do not trigger it. The poller logs callback exceptions. Parameterless `Start()` remains available. Calling `Stop()` immediately after `Start()` now completes. Calling it before the first start can still wait indefinitely.
- Update structured log queries for gaps to use `FirstMissingPosition` and `LastMissingPosition` for the inclusive range. The old `Position` field referred to the first chunk after the gap. Detection logs still include `Retries`.
- Within one read, providers await each `OnNextAsync` before delivering the next chunk. A multipartition read starts once and completes once on success, even for an empty request. A voluntary stop reports the partition index. Cancelling a partition read with its token signals `StoppedAsync`. InMemory also completes missing-partition reads and propagates terminal callback exceptions without invoking another terminal callback.
- A reused `LambdaSubscription` clears `Failed` after successful completion or a successful consumer-requested stop. Failed or cancelled terminal callbacks preserve the prior failure state. `LastError` and `FailedPosition` retain the most recent error.

### Persistence and recovery

- Global reads complete at the last delivered position, or zero for an empty range or non-positive limit. Cancellation reports the last acknowledged position in that read, or zero before acknowledgement.
- MongoDB checks cancellation between buffered documents and reports the position of a payload it cannot deserialize. `OnErrorAsync` receives each deserialization failure. Polling can retry that chunk without replaying earlier acknowledgements. SQL Server reports database opening errors through the subscription after retries. InMemory reports the attempted position on simulated I/O failure and releases locks even when I/O fails or switches threads.
- With a valid partition ID, looking up a null operation ID returns no chunk. SQL and MongoDB skip the query. InMemory returns `null` from `ReadOneAsync` for non-positive positions and rejects them in `ReplaceOneAsync` with `InvalidOperationException`.
- SQLite publishes batch outcomes only after commit and returns the original payload object. A non-duplicate SQLite error rolls back the batch. MongoDB retries position conflicts while preserving confirmed writes. An invalid stream index passed through the decorator fails only that append. The decorator faults unresolved jobs when a batch finishes.
- When MongoDB exhausts its retries, conflicting jobs keep `DuplicatedPosition` even if refreshing the local sequence fails. The refresh error is available through `BatchRetryLimitExceededException.InnerException`. Caller cancellation still propagates.
- On `netstandard2.0`, caller cancellation takes precedence over a concurrent writer failure. Otherwise a writer that cancels its peers propagates its original failure.

### Tracking and snapshots

- Loads preserve tracked instances and their pending changes. Failed or cancelled loads leave no partially hydrated aggregates in the cache.
- After a partial batch failure, `BatchRepository` reconciles confirmed writes and evicts unconfirmed aggregates, including duplicate operations and positions. Reload affected aggregates before retrying. Snapshot creation errors are logged and do not interrupt reconciliation.
- If a snapshot read is cancelled, `DefaultSnapshotBatchStore.GetManyAsync` signals cancellation to the other partitions and waits for active reads to finish.
- `DefaultSnapshotBatchStore.AddManyAsync` completes when the snapshots are queued. Await `DisposeAsync()` to drain accepted writes. Concurrent disposal calls wait for the same drain. Snapshot writes remain best effort. A timeout in one partition no longer cancels other writes.

**Known limitation ([#193](https://github.com/nstoredev/NStore/issues/193)).** The default queue retains payloads by reference. Reusing an aggregate after `SaveManyAsync` can put unsaved changes in a snapshot of the previous version. For mutable state, implement `ISnapshottable.GetSnapshot()` on the derived aggregate and copy all mutable objects before queueing. With `InMemoryPersistence`, also use `CloneFunc` to isolate stored snapshots from restored aggregates. This release adds no automatic copying.

### Build and tests

Docker and CI tests use the Azure SQL Database container. The test suite also exercises the `netstandard2.0` parallel fallback. The upstream release workflow uses NuGet trusted publishing.

- MongoDB extension benchmarks cap jobs per call with the configurable `MaxJobsPerExtensionCall` limit (default `1000`), validating measured and warm-up counts before allocation. CSV output distinguishes append-call throughput from overall throughput. Both MongoDB batch benchmarks now have a four-minute timeout per test.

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

- Improved aggregate validation and failure reporting in `BatchRepository`. The parallel batch append extension validates the batch size and writer limit. Its fallback waits for scheduled workers and rethrows the first recorded worker failure before any recorded cancellation.
- After committing events, `BatchRepository` logs failures from `ISnapshotBatchStore.AddManyAsync` and returns the save results. Exceptions from creating the snapshot with `GetSnapshot()` can still escape. The default batch store queues snapshot writes and drains them on the first `DisposeAsync()` call. A concurrent disposal can return before that drain finishes.
- Expanded MongoDB performance tests with configurable write scenarios.

### Migrating custom snapshot stores from 0.21.0 to 1.0.0

`ISnapshotBatchStore` now extends `IAsyncDisposable`. If you implemented the 0.21.0 interface, add `DisposeAsync()` and recompile your store against 1.0.0.

- **Store with a write queue.** Use the same synchronization for enqueue and shutdown. In `DisposeAsync()`, stop accepting new batches, signal the worker to drain all previously accepted batches, and `await` the worker. Release the queue's synchronization resources after the worker exits. Snapshot writes are best effort: draining waits for the write attempts to finish.
- **Store without a write queue.** If `AddManyAsync` already awaits the writes and the store owns no resources that need disposal, return a completed `ValueTask` with `public ValueTask DisposeAsync() => default;`. If the store owns resources, release them in `DisposeAsync()` and await any asynchronous cleanup.

The component that owns the store should use `await using` or await `DisposeAsync()` at shutdown. `BatchRepository` receives the store from its caller and leaves its lifetime to that owner.

## 0.21.0

- Introduced BatchRepository for batch operations.
- The batch append interface `IEnhancedPersistence` now extends `IPersistence`. Batch jobs can report a generic `WriteResult.Failed`.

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

- Updated CI from `actions/upload-artifact@v2` to `@v4`.

## 0.18.2

- Updated MongoDB.Driver to 2.28.0.

## 0.18.1

- Better error message when race position happens.

## 0.18.0

- Updated Testing libraries.
- Updated System.Data.SqlClient
- Updated MongodbDrivers
- Centralized package management for nuget.
- Removed explicit full-debug-symbol settings from project files.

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

## 0.15.0

- Updated MongoDB.Driver to 2.19.2.

## 0.14.0

- Added multipartition reads.

## 0.13.0

- Updated dependencies and enabled manual runs of the CodeQL workflow.

## 0.12.1

- Moved test projects from .NET 5 to .NET 6.

## 0.12.0

- Updated references
- Bumped full framework to 4.8

## 0.11.0

- Added ability to use a readonly connection on MongoDb persistence layer.

### Breaking Changes

- Removed the `AppendAsync(partitionId, payload)` extension that requested an automatically generated stream index. Supply an explicit index when appending through `IPersistence`, or use a stream to manage the index.

## 0.10.4

- Disabled xUnit test parallelism in the MongoDB test assembly.

## 0.10.3

- Updated MongoDB.Driver to 2.11.0.

## 0.10.2

- Added the GitHub Actions badge to the README.

## 0.10.1

- Fixed MongoDB sequence initialization when another process creates the counter concurrently.

## 0.10.0

- Updated MongoDB.Driver to 2.10.4 and enabled TLS 1.2 in the Cake build bootstrap script.

## 0.9.0

- Added stream truncation with `IStream.DeleteBeforeAsync`.

## 0.8.2

- Fix wrong merge.

## 0.8.1

- Updated MongoDB.Driver to 2.8.0.
- Updated Newtonsoft.Json references to 12.0.2.

## 0.8.0

- Added SQL Server transaction support.

## ...
