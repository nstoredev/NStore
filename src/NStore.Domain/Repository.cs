using System;
using System.Collections.Concurrent;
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
            public IStream Stream;
            public volatile IAggregate Aggregate;
        }

        private volatile ConcurrentDictionary<string, TrackingEntry> _tracking = new ConcurrentDictionary<string, TrackingEntry>();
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
                if (aggregate != null)
                {
                    return aggregate;
                }

                await entry.Gate.WaitAsync(cancellationToken).ConfigureAwait(false);
                try
                {
                    if (generation == _tracking && entry.Aggregate == null)
                    {
                        entry.Stream = OpenStream(id);
                        entry.Aggregate = await LoadAsync(aggregateType, id, entry.Stream, cancellationToken).ConfigureAwait(false);
                    }

                    // Clear may have replaced the identity map during replay.
                    if (generation == _tracking)
                    {
                        return entry.Aggregate;
                    }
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

            var stream = await GetStreamAsync(aggregate, cancellationToken).ConfigureAwait(false);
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
                    return;
                }

                check.ThrowIfInvalid();
            }

            headers?.Invoke(changeSet);

            var chunk = await stream.AppendAsync(changeSet, operationId, cancellationToken).ConfigureAwait(false);
            //remember to check if the chunk was really persisted or skipped because of operationId idempotency.
            if (chunk != null)
            {
                persister.Persisted(changeSet);

                if (_snapshots != null && aggregate is ISnapshottable snapshottable)
                {
                    //we need to await, it's responsibility of the snapshot provider to clone & store state (sync or async)
                    await _snapshots.AddAsync(aggregate.Id, snapshottable.GetSnapshot(), cancellationToken)
                        .ConfigureAwait(false);
                }
            }
            else
            {
                Clear();
            }
        }

        protected virtual IStream OpenStream(string streamId)
        {
            return _streams.OpenOptimisticConcurrency(streamId);
        }

        private async Task<IStream> GetStreamAsync(IAggregate aggregate, CancellationToken cancellationToken)
        {
            var generation = _tracking;
            if (generation.TryGetValue(aggregate.Id, out var entry) && ReferenceEquals(entry.Aggregate, aggregate))
            {
                return entry.Stream;
            }

            if (!aggregate.IsNew)
            {
                throw new RepositoryMismatchException($"Aggregate {aggregate.Id} was not loaded by this repository");
            }

            entry = generation.GetOrAdd(aggregate.Id, _ => new TrackingEntry());
            await entry.Gate.WaitAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                if (entry.Aggregate == null)
                {
                    entry.Stream = OpenStream(aggregate.Id);
                    if (entry.Stream is OptimisticConcurrencyStream stream)
                    {
                        stream.MarkAsNew();
                    }
                    entry.Aggregate = aggregate;
                }
                else if (!ReferenceEquals(entry.Aggregate, aggregate))
                {
                    throw new RepositoryMismatchException($"Aggregate {aggregate.Id} is already tracked by this repository");
                }

                return entry.Stream;
            }
            finally
            {
                entry.Gate.Release();
            }
        }

        public void Clear()
        {
            _tracking = new ConcurrentDictionary<string, TrackingEntry>();
        }
    }
}