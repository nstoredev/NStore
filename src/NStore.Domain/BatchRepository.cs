using NStore.Core.Persistence;
using NStore.Core.Snapshots;
using NStore.Core.Logging;
using System;
using System.Collections.Generic;
using System.Collections.ObjectModel;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

namespace NStore.Domain
{
    /// <summary>
    /// Batch repository implementation for efficient multi-aggregate operations.
    /// Uses ISnapshotBatchStore, IMultiPartitionPersistenceReader, and IEnhancedPersistence
    /// to perform batch reads and writes with optimistic concurrency control.
    /// </summary>
    /// <remarks>
    /// <see cref="BatchRepository"/> is a stateful, scoped Unit of Work and is <strong>not</strong> thread-safe.
    /// Do not share an instance across threads or invoke overlapping operations on the same instance.
    /// </remarks>
    public class BatchRepository : IBatchRepository
    {
        private readonly IAggregateFactory _factory;
        private readonly IEnhancedPersistence _persistence;
        private readonly ISnapshotBatchStore _snapshotBatchStore;
        private readonly INStoreLogger _logger;

        private readonly Dictionary<string, IAggregate> _trackingAggregates = new Dictionary<string, IAggregate>();
        private readonly RepositoryOperation _operation = new RepositoryOperation();

        /// <summary>Whether to append a changeset even when the aggregate has no pending events.</summary>
        public bool PersistEmptyChangeset { get; set; } = false;

        /// <summary>Creates a batch unit of work with optional snapshot storage and logging.</summary>
        public BatchRepository(
            IAggregateFactory factory,
            IEnhancedPersistence persistence,
            ISnapshotBatchStore snapshotStore,
            INStoreLoggerFactory loggerFactory = null)
        {
            _factory = factory ?? throw new ArgumentNullException(nameof(factory));
            _persistence = persistence ?? throw new ArgumentNullException(nameof(persistence));
            _snapshotBatchStore = snapshotStore;
            _logger = (loggerFactory ?? NStoreNullLoggerFactory.Instance).CreateLogger(nameof(BatchRepository));
        }

        /// <inheritdoc/>
        public async Task<IReadOnlyDictionary<string, T>> GetManyByIdAsync<T>(
            IReadOnlyCollection<string> ids,
            CancellationToken cancellationToken = default) where T : IAggregate, IEventSourcedAggregate
        {
            using (_operation.Enter())
            {
                if (ids.Count == 0)
                {
#if NET8_0_OR_GREATER
                    return System.Collections.ObjectModel.ReadOnlyDictionary<string, T>.Empty;
#else
                    return new ReadOnlyDictionary<string, T>(new Dictionary<string, T>());
#endif
                }

                var aggregates = new Dictionary<string, T>();
                var idsToLoad = CollectUncachedIds(ids, aggregates);

                if (idsToLoad.Count == 0)
                {
                    return aggregates;
                }

                var aggregatesToLoad = new Dictionary<string, T>();
                CreateAggregates(aggregatesToLoad, idsToLoad);

                await LoadSnapshotsAsync(aggregatesToLoad, idsToLoad, cancellationToken).ConfigureAwait(false);

                foreach (var entry in aggregatesToLoad)
                {
                    if (!entry.Value.IsInitialized)
                        entry.Value.Init(entry.Key);
                }

                var partitionRequests = new List<PartitionReadRequest>();
                var snapshotVersions = new Dictionary<string, long>();
                BuildPartitionRequests(aggregatesToLoad, partitionRequests, snapshotVersions);

                // Replay events as they arrive to avoid buffering the entire batch.
                var partitionsRead = new HashSet<string>();
                var subscription = new LambdaSubscription(chunk =>
                {
                    var partitionId = chunk.PartitionId;
                    if (aggregatesToLoad.TryGetValue(partitionId, out var aggregate))
                    {
                        aggregate.ApplyChanges((Changeset)chunk.Payload);
                        partitionsRead.Add(partitionId);
                    }

                    return Task.FromResult(true);
                });

                await _persistence.ReadForwardMultiplePartitionsWithRangesAsync(
                    partitionRequests,
                    subscription,
                    cancellationToken
                ).ConfigureAwait(false);

                cancellationToken.ThrowIfCancellationRequested();

                if (subscription.Failed)
                {
                    var aggregateIds = string.Join(", ", aggregatesToLoad.Keys);
                    throw new RepositoryReadException(
                        $"Error reading aggregates in batch. Aggregate IDs: [{aggregateIds}]",
                        subscription.LastError);
                }

                foreach (var kvp in aggregatesToLoad)
                {
                    kvp.Value.Loaded();

                    var snapshotVersion = snapshotVersions[kvp.Key];

                    if (snapshotVersion > 0 && !partitionsRead.Contains(kvp.Key))
                        throw new StaleSnapshotException(kvp.Value.Id, snapshotVersion);
                }

                // Publish new instances only after every stream and snapshot has been validated.
                foreach (var kvp in aggregatesToLoad)
                {
                    _trackingAggregates[kvp.Key] = kvp.Value;
                    aggregates[kvp.Key] = kvp.Value;
                }

                return aggregates;
            }
        }

        private static void BuildPartitionRequests<T>(
            Dictionary<string, T> aggregates,
            List<PartitionReadRequest> requests,
            Dictionary<string, long> snapshotVersions) where T : IAggregate
        {
            foreach (var entry in aggregates)
            {
                var version = entry.Value.Version;
                snapshotVersions[entry.Key] = version;
                // The inclusive read validates the snapshot even when no newer event exists.
                requests.Add(new PartitionReadRequest(entry.Key, version, long.MaxValue));
            }
        }

        private async Task LoadSnapshotsAsync<T>(
            Dictionary<string, T> aggregates, List<string> idsToLoad, CancellationToken cancellationToken) where T : IAggregate
        {
            if (_snapshotBatchStore == null)
                return;

            var snapshots = await _snapshotBatchStore.GetManyAsync(idsToLoad, cancellationToken).ConfigureAwait(false);
            foreach (var entry in snapshots)
            {
                if (aggregates.TryGetValue(entry.Key, out var aggregate) &&
                    aggregate is ISnapshottable snapshottable &&
                    !snapshottable.TryRestore(entry.Value))
                {
                    // A rejected snapshot may have partially initialized the instance.
                    aggregates[entry.Key] = _factory.Create<T>();
                }
            }
        }

        private void CreateAggregates<T>(Dictionary<string, T> aggregates, List<string> idsToLoad) where T : IAggregate
        {
            foreach (var id in idsToLoad)
            {
                aggregates[id] = _factory.Create<T>();
            }
        }

        private List<string> CollectUncachedIds<T>(IEnumerable<string> ids, Dictionary<string, T> aggregates) where T : IAggregate
        {
            var seenIds = new HashSet<string>();
            var idsToLoad = new List<string>();
            foreach (var id in ids)
            {
                if (!seenIds.Add(id))
                {
                    continue;
                }

                if (_trackingAggregates.TryGetValue(id, out var cachedAggregate))
                {
                    aggregates[id] = (T)cachedAggregate;
                }
                else
                {
                    idsToLoad.Add(id);
                }
            }

            return idsToLoad;
        }

        /// <inheritdoc/>
        public async Task<BatchSaveResult> SaveManyAsync(
            IReadOnlyList<IAggregate> aggregates,
            string operationId,
            Action<IHeadersAccessor> headers = null,
            ParallelBatchAppendOptions parallelBatchAppendOptions = null,
            CancellationToken cancellationToken = default)
        {
            using (_operation.Enter())
            {
                if (!aggregates.Any())
                    return BatchSaveResult.Empty;

                var results = new List<AggregateSaveResult>();
                var aggregatesById = new Dictionary<string, IAggregate>();
                var jobs = PrepareWriteJobs(aggregates, operationId, headers, aggregatesById, results);
                if (jobs.Length == 0)
                    return new BatchSaveResult { Results = results };

                try
                {
                    await AppendWriteJobsAsync(jobs, parallelBatchAppendOptions, cancellationToken).ConfigureAwait(false);
                }
                catch
                {
                    // A parallel writer may have committed before another writer failed.
                    foreach (var job in jobs)
                        ApplyWriteResult(aggregatesById[job.PartitionId], job);

                    throw;
                }

                var snapshots = new Dictionary<string, SnapshotInfo>();
                foreach (var job in jobs)
                {
                    var aggregate = aggregatesById[job.PartitionId];
                    results.Add(MapJobResult(job, aggregate.Id));
                    if (ApplyWriteResult(aggregate, job))
                        TryCollectSnapshot(aggregate, snapshots);
                }

                await SaveSnapshotsAsync(snapshots, cancellationToken).ConfigureAwait(false);
                return new BatchSaveResult { Results = results };
            }
        }

        private WriteJob[] PrepareWriteJobs(
            IEnumerable<IAggregate> aggregates,
            string operationId,
            Action<IHeadersAccessor> headers,
            Dictionary<string, IAggregate> aggregatesById,
            List<AggregateSaveResult> results)
        {
            var jobs = new List<WriteJob>();
            var seen = new HashSet<string>();
            foreach (var aggregate in aggregates)
            {
                if (!seen.Add(aggregate.Id))
                    throw new ArgumentException($"Duplicate aggregate id '{aggregate.Id}' passed to SaveManyAsync");

                ValidateIdentity(aggregate);
                var changeSet = GetEventSourcedAggregateOrThrow(aggregate).GetChangeSet();
                if (changeSet.IsEmpty() && !PersistEmptyChangeset)
                {
                    results.Add(AggregateSaveResult.Unchanged(aggregate.Id));
                    continue;
                }

                if (aggregate is IInvariantsChecker checker && checker.CheckInvariants().IsInvalid)
                {
                    _trackingAggregates.Remove(aggregate.Id);
                    results.Add(AggregateSaveResult.InvariantFailure(aggregate.Id));
                    continue;
                }

                headers?.Invoke(changeSet);
                jobs.Add(new WriteJob(aggregate.Id, changeSet.AggregateVersion, changeSet,
                    operationId ?? Guid.NewGuid().ToString()));
                aggregatesById[aggregate.Id] = aggregate;
            }

            return jobs.ToArray();
        }

        private void ValidateIdentity(IAggregate aggregate)
        {
            if (_trackingAggregates.TryGetValue(aggregate.Id, out var tracked))
            {
                if (!ReferenceEquals(tracked, aggregate))
                    throw new RepositoryMismatchException($"Aggregate {aggregate.Id} is already tracked by this batch repository");
            }
            else if (!aggregate.IsNew)
            {
                throw new RepositoryMismatchException($"Aggregate {aggregate.Id} was not loaded by this batch repository");
            }
        }

        private Task AppendWriteJobsAsync(
            WriteJob[] writeJobs,
            ParallelBatchAppendOptions options,
            CancellationToken cancellationToken)
        {
            if (options != null && options.MaxWriters > 1 && writeJobs.Length > options.BatchSize)
            {
                return _persistence.AppendBatchAsync(writeJobs, options, cancellationToken);
            }

            return _persistence.AppendBatchAsync(writeJobs, cancellationToken);
        }

        private bool ApplyWriteResult(IAggregate aggregate, WriteJob job)
        {
            if (job.Result != WriteJob.WriteResult.Committed)
            {
                // Reload unconfirmed writes from storage on the next read.
                _trackingAggregates.Remove(aggregate.Id);
                return false;
            }

            GetEventSourcedAggregateOrThrow(aggregate).Persisted((Changeset)job.Payload);
            _trackingAggregates[aggregate.Id] = aggregate;
            return true;
        }

        private void TryCollectSnapshot(IAggregate aggregate, Dictionary<string, SnapshotInfo> snapshots)
        {
            if (_snapshotBatchStore == null || !(aggregate is ISnapshottable snapshottable))
                return;

            SnapshotInfo snapshot;
            try
            {
                snapshot = snapshottable.GetSnapshot();
            }
            catch (Exception ex)
            {
                // A failed snapshot must not interrupt reconciliation of the remaining writes.
                if (_logger.IsWarningEnabled)
                {
                    _logger.LogWarning(
                        "Snapshot creation failed for aggregate {AggregateId} after commit. Error: {ErrorType}: {ErrorMessage}",
                        aggregate.Id, ex.GetType().Name, ex.Message);
                }
                return;
            }

            snapshots[aggregate.Id] = snapshot;
        }

        private async Task SaveSnapshotsAsync(Dictionary<string, SnapshotInfo> snapshots, CancellationToken cancellationToken)
        {
            if (snapshots.Count == 0)
                return;

            try
            {
                await _snapshotBatchStore.AddManyAsync(snapshots, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                // Even cancellation at this point cannot undo the event commits.
                if (_logger.IsWarningEnabled)
                {
                    _logger.LogWarning(
                        "Snapshot persistence failed for {SnapshotCount} aggregate(s) after successful event commits. Aggregate IDs: [{AggregateIds}]. Error: {ErrorType}: {ErrorMessage}",
                        snapshots.Count, string.Join(", ", snapshots.Keys), ex.GetType().Name, ex.Message);
                }
            }
        }

        /// <inheritdoc/>
        public void Clear()
        {
            using (_operation.Enter())
            {
                _trackingAggregates.Clear();
            }
        }

        private static IEventSourcedAggregate GetEventSourcedAggregateOrThrow(IAggregate aggregate)
        {
            if (aggregate is IEventSourcedAggregate persister)
            {
                return persister;
            }

            throw new ArgumentException(
                $"Aggregate '{aggregate?.Id}' of type '{aggregate?.GetType().FullName ?? "<null>"}' must implement {nameof(IEventSourcedAggregate)}.");
        }

        private static AggregateSaveResult MapJobResult(WriteJob job, string aggregateId)
        {
            switch (job.Result)
            {
                case WriteJob.WriteResult.Committed: return AggregateSaveResult.Committed(aggregateId, job.Chunk);
                case WriteJob.WriteResult.DuplicatedIndex: return AggregateSaveResult.Concurrency(aggregateId);
                case WriteJob.WriteResult.DuplicatedOperation: return AggregateSaveResult.DuplicatedOperation(aggregateId, job.Chunk);
                case WriteJob.WriteResult.DuplicatedPosition: return AggregateSaveResult.DuplicatedPosition(aggregateId);

                case WriteJob.WriteResult.None:
                case WriteJob.WriteResult.Failed:
                default: return AggregateSaveResult.GenericFailure(aggregateId);
            }
        }
    }
}
