using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using NStore.Core.Persistence;
using NStore.Core.Snapshots;
using NStore.Core.Streams;

namespace NStore.Domain
{
    public class Repository : IRepository
    {
        private readonly IAggregateFactory _factory;
        private readonly IStreamsFactory _streams;
        private sealed class TrackingEntry
        {
            public readonly SemaphoreSlim Gate = new SemaphoreSlim(1, 1);
            public IStream BaseStream;
            public IStream Stream;
            public volatile IAggregate Aggregate;
        }

        private volatile ConcurrentDictionary<string, TrackingEntry> _tracking = new ConcurrentDictionary<string, TrackingEntry>();
        // Clear preserves entries whose first append is still deciding which instance owns the stream.
        // This lock protects the reservation and the map swap, never user callbacks or I/O.
        private readonly Dictionary<string, TrackingEntry> _firstSaves = new Dictionary<string, TrackingEntry>();
        private readonly ISnapshotStore _snapshots;
        public bool PersistEmptyChangeset { get; set; } = false;

        public Repository(IAggregateFactory factory, IStreamsFactory streams)
            : this(factory, streams, (ISnapshotStore) null)
        {
        }

        public Repository(IAggregateFactory factory, IStreamsFactory streams, ISnapshotStore snapshots)
        {
            _factory = factory;
            _streams = streams;
            _snapshots = snapshots;
        }

        public Task<IAggregate> GetByIdAsync(Type aggregateType, string id)
        {
            return GetByIdAsync(aggregateType, id, CancellationToken.None);
        }

        public Task<T> GetByIdAsync<T>(string id) where T : IAggregate
        {
            return this.GetByIdAsync<T>(id, CancellationToken.None);
        }

        public async Task<IAggregate> GetByIdAsync(Type aggregateType, string id, CancellationToken cancellationToken)
        {
            while (true)
            {
                var generation = _tracking;
                var entry = generation.GetOrAdd(id, _ => new TrackingEntry());
                var aggregate = entry.Aggregate;
                if (aggregate != null && IsCurrent(id, entry))
                {
                    return aggregate;
                }

                await entry.Gate.WaitAsync(cancellationToken).ConfigureAwait(false);
                try
                {
                    if (!IsCurrent(id, entry)) continue;
                    if (entry.Aggregate == null)
                    {
                        var stream = OpenStream(id);
                        if (!IsCurrent(id, entry)) continue;
                        aggregate = await LoadAsync(aggregateType, id, stream, cancellationToken).ConfigureAwait(false);
                        if (!IsCurrent(id, entry)) continue;
                        entry.Stream = stream;
                        entry.Aggregate = aggregate;
                    }

                    return entry.Aggregate;
                }
                finally
                {
                    entry.Gate.Release();
                }
            }
        }

        private async Task<IAggregate> LoadAsync(Type aggregateType, string id, IStream stream, CancellationToken cancellationToken)
        {
            var aggregate = _factory.Create(aggregateType);
            var persister = (IEventSourcedAggregate) aggregate;

            SnapshotInfo snapshot = null;

            if (_snapshots != null && aggregate is ISnapshottable snapshottable)
            {
                snapshot = await _snapshots.GetLastAsync(id, cancellationToken).ConfigureAwait(false);
                if (snapshot != null)
                {
                    //@@REVIEW: invalidate snapshot on false?
                    snapshottable.TryRestore(snapshot);
                }
            }

            if (!aggregate.IsInitialized)
            {
                aggregate.Init(id);
            }
            else
            {
                // factory gave us already initialized aggregate?, it is strange, lets check the id.
                if (aggregate.Id != id)
                {
                    throw new AggregateAlreadyInitializedException(aggregateType, id);
                }
            }

            int readCount = 0;
            var subscription = new LambdaSubscription(data =>
            {
                readCount++;
                persister.ApplyChanges((Changeset) data.Payload);
                return Task.FromResult(true);
            });
            var consumer = ConfigureConsumer(subscription, cancellationToken);

            // we use aggregate.Version because snapshot could be rejected
            // Starting point is inclusive, so almost one changeset should be loaded
            // aggregate will ignore because ApplyChanges is idempotent
            await stream.ReadAsync(consumer, aggregate.Version, long.MaxValue, cancellationToken).ConfigureAwait(false);

            cancellationToken.ThrowIfCancellationRequested();

            //Check lambda subscription for errors.
            if (subscription.Failed)
            {
                throw new RepositoryReadException($"Error reading aggregate {id}", subscription.LastError);
            }

            persister.Loaded();

            // no data from stream, we cannot validate the aggregate
            if (snapshot != null && readCount == 0)
            {
                throw new StaleSnapshotException(snapshot.SourceId, snapshot.SourceVersion);
            }

            return aggregate;
        }

        public async Task<T> GetByIdAsync<T>(
            string id,
            CancellationToken cancellationToken
        ) where T : IAggregate
        {
            return (T) await GetByIdAsync(typeof(T), id, cancellationToken).ConfigureAwait(false);
        }

        protected virtual ISubscription ConfigureConsumer(ISubscription consumer, CancellationToken token)
        {
            return consumer;
        }

        public Task SaveAsync(IAggregate aggregate, string operationId)
        {
            return this.SaveAsync(aggregate, operationId, null, default(CancellationToken));
        }

        public Task SaveAsync(IAggregate aggregate, string operationId, Action<IHeadersAccessor> headers)
        {
            return this.SaveAsync(aggregate, operationId, headers, default(CancellationToken));
        }

        public async Task SaveAsync(
            IAggregate aggregate,
            string operationId,
            Action<IHeadersAccessor> headers,
            CancellationToken cancellationToken
        )
        {
            var persister = (IEventSourcedAggregate) aggregate;
            var changeSet = persister.GetChangeSet();
            if (changeSet.IsEmpty() && !PersistEmptyChangeset)
            {
                return;
            }

            if (aggregate.IsNew)
            {
                await SaveFirstAsync(aggregate, changeSet, operationId, headers, cancellationToken).ConfigureAwait(false);
                return;
            }

            if (!_tracking.TryGetValue(aggregate.Id, out var entry) || !ReferenceEquals(entry.Aggregate, aggregate))
            {
                throw new RepositoryMismatchException($"Aggregate {aggregate.Id} was not loaded by this repository");
            }
            if (!await AppendChangesAsync(aggregate, entry.Stream, changeSet, operationId, headers, cancellationToken).ConfigureAwait(false))
            {
                Clear();
            }
        }

        // A duplicate append invalidates repository tracking.
        private async Task<bool> AppendChangesAsync(IAggregate aggregate, IStream stream, Changeset changeSet,
            string operationId, Action<IHeadersAccessor> headers, CancellationToken cancellationToken)
        {
            if (!stream.IsWritable)
            {
                throw new AggregateReadOnlyException();
            }

            if (aggregate is IInvariantsChecker checker)
            {
                var check = checker.CheckInvariants();

                // checks for idempotency 
                if (check.IsInvalid && await stream.ContainsOperationAsync(operationId).ConfigureAwait(false))
                {
                    return true;
                }

                check.ThrowIfInvalid();
            }

            headers?.Invoke(changeSet);

            var chunk = await stream.AppendAsync(changeSet, operationId, cancellationToken).ConfigureAwait(false);
            //remember to check if the chunk was really persisted or skipped because of operationId idempotency.
            if (chunk != null)
            {
                ((IEventSourcedAggregate)aggregate).Persisted(changeSet);

                if (_snapshots != null && aggregate is ISnapshottable snapshottable)
                {
                    //we need to await, it's responsibility of the snapshot provider to clone & store state (sync or async)
                    await _snapshots.AddAsync(aggregate.Id, snapshottable.GetSnapshot(), cancellationToken)
                        .ConfigureAwait(false);
                }
            }
            return chunk != null;
        }

        protected virtual IStream OpenStream(string streamId)
        {
            var entry = _tracking.GetOrAdd(streamId, _ => new TrackingEntry());
            var cached = Volatile.Read(ref entry.BaseStream);
            if (cached != null) return cached;

            var opened = _streams.OpenOptimisticConcurrency(streamId);
            return Interlocked.CompareExchange(ref entry.BaseStream, opened, null) ?? opened;
        }

        private bool IsCurrent(string id, TrackingEntry entry)
        {
            return _tracking.TryGetValue(id, out var current) && ReferenceEquals(current, entry);
        }

        private async Task SaveFirstAsync(IAggregate aggregate, Changeset changeSet, string operationId,
            Action<IHeadersAccessor> headers, CancellationToken cancellationToken)
        {
            var id = aggregate.Id;
            while (true)
            {
                var entry = _tracking.GetOrAdd(id, _ => new TrackingEntry());
                await entry.Gate.WaitAsync(cancellationToken).ConfigureAwait(false);
                try
                {
                    // Another first save may have committed the captured changeset while we waited.
                    if (!aggregate.IsNew) break;
                    ConcurrentDictionary<string, TrackingEntry> generation;
                    lock (_firstSaves)
                    {
                        if (!IsCurrent(id, entry)) continue;
                        if (entry.Aggregate != null && !ReferenceEquals(entry.Aggregate, aggregate))
                        {
                            throw new RepositoryMismatchException($"Aggregate {id} is already tracked by this repository");
                        }
                        generation = _tracking;
                        _firstSaves.Add(id, entry);
                    }

                    bool duplicate = false;
                    try
                    {
                        if (entry.Aggregate == null)
                        {
                            entry.Stream = OpenStream(id);
                            if (entry.Stream is OptimisticConcurrencyStream stream)
                            {
                                stream.MarkAsNew();
                            }
                            entry.Aggregate = aggregate;
                        }

                        duplicate = !await AppendChangesAsync(aggregate, entry.Stream, changeSet, operationId, headers, cancellationToken).ConfigureAwait(false);
                        return;
                    }
                    finally
                    {
                        lock (_firstSaves)
                        {
                            _firstSaves.Remove(id);
                            if (duplicate)
                            {
                                ResetTracking();
                            }
                            else if (generation != _tracking && aggregate.IsNew)
                            {
                                // A Clear during an unsuccessful first save still invalidates that entry.
                                _tracking.TryRemove(id, out _);
                            }
                        }
                    }
                }
                finally
                {
                    entry.Gate.Release();
                }
            }

            // Re-evaluate the pending changes and the current tracking entry after the first commit.
            await SaveAsync(aggregate, operationId, headers, cancellationToken).ConfigureAwait(false);
        }

        private void ResetTracking()
        {
            _tracking = new ConcurrentDictionary<string, TrackingEntry>(_firstSaves);
        }

        public void Clear()
        {
            lock (_firstSaves)
            {
                ResetTracking();
            }
        }
    }
}