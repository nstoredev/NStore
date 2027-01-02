using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using NStore.Core.Persistence;
using NStore.Core.Snapshots;
using NStore.Core.Streams;

namespace NStore.Domain
{
    /// <summary>
    /// Stateful, scoped Unit-of-Work repository with identity-map tracking over mutable aggregates.
    /// </summary>
    /// <remarks>
    /// <see cref="Repository"/> is <strong>not</strong> thread-safe and does not support concurrent or
    /// overlapping asynchronous operations on the same instance. Concurrent or overlapping calls to
    /// <see cref="GetByIdAsync(Type, string, CancellationToken)"/>, <see cref="SaveAsync(IAggregate, string, Action{IHeadersAccessor}, CancellationToken)"/>,
    /// or <see cref="Clear"/> throw <see cref="InvalidOperationException"/>.
    /// </remarks>
    public class Repository : IRepository
    {
        private readonly IAggregateFactory _factory;
        private readonly IStreamsFactory _streams;
        private readonly IDictionary<string, IStream> _openedStreams = new Dictionary<string, IStream>();
        private readonly IDictionary<string, IAggregate> _trackingAggregates = new Dictionary<string, IAggregate>();
        private readonly ISnapshotStore _snapshots;
        private readonly RepositoryOperation _operation = new RepositoryOperation();

        /// <summary>Whether to append a changeset even when the aggregate has no pending events.</summary>
        public bool PersistEmptyChangeset { get; set; } = false;

        /// <summary>Creates a unit of work that replays events without a snapshot store.</summary>
        public Repository(IAggregateFactory factory, IStreamsFactory streams)
            : this(factory, streams, (ISnapshotStore) null)
        {
        }

        /// <summary>Creates a unit of work with an optional snapshot store.</summary>
        public Repository(IAggregateFactory factory, IStreamsFactory streams, ISnapshotStore snapshots)
        {
            _factory = factory;
            _streams = streams;
            _snapshots = snapshots;
        }

        /// <inheritdoc/>
        public Task<IAggregate> GetByIdAsync(Type aggregateType, string id)
        {
            return GetByIdAsync(aggregateType, id, CancellationToken.None);
        }

        /// <inheritdoc/>
        public Task<T> GetByIdAsync<T>(string id) where T : IAggregate
        {
            return this.GetByIdAsync<T>(id, CancellationToken.None);
        }

        /// <inheritdoc/>
        public async Task<IAggregate> GetByIdAsync(Type aggregateType, string id, CancellationToken cancellationToken)
        {
            using (_operation.Enter())
            {
                if (_trackingAggregates.TryGetValue(id, out IAggregate aggregate))
                {
                    return aggregate;
                }

                aggregate = _factory.Create(aggregateType);
                var persister = (IEventSourcedAggregate) aggregate;

                SnapshotInfo snapshot = null;

                if (_snapshots != null && aggregate is ISnapshottable snapshottable)
                {
                    snapshot = await _snapshots.GetLastAsync(id, cancellationToken).ConfigureAwait(false);
                    if (snapshot != null)
                    {
                        snapshottable.TryRestore(snapshot);
                    }
                }

                if (!aggregate.IsInitialized)
                {
                    aggregate.Init(id);
                }
                else if (aggregate.Id != id)
                {
                    throw new AggregateAlreadyInitializedException(aggregateType, id);
                }

                var stream = OpenStream(id);

                int readCount = 0;
                var subscription = new LambdaSubscription(data =>
                {
                    readCount++;
                    persister.ApplyChanges((Changeset) data.Payload);
                    return Task.FromResult(true);
                });
                var consumer = ConfigureConsumer(subscription, cancellationToken);

                // Read inclusively from the version the aggregate accepted. Replaying that version is idempotent.
                await stream.ReadAsync(consumer, aggregate.Version, long.MaxValue, cancellationToken).ConfigureAwait(false);

                cancellationToken.ThrowIfCancellationRequested();

                if (subscription.Failed)
                {
                    throw new RepositoryReadException($"Error reading aggregate {id}", subscription.LastError);
                }

                persister.Loaded();

                if (snapshot != null && readCount == 0)
                {
                    throw new StaleSnapshotException(snapshot.SourceId, snapshot.SourceVersion);
                }

                _trackingAggregates[id] = aggregate;
                return aggregate;
            }
        }

        /// <inheritdoc/>
        public async Task<T> GetByIdAsync<T>(
            string id,
            CancellationToken cancellationToken
        ) where T : IAggregate
        {
            return (T) await GetByIdAsync(typeof(T), id, cancellationToken).ConfigureAwait(false);
        }

        /// <summary>Allows a derived repository to wrap the subscription used for event replay.</summary>
        protected virtual ISubscription ConfigureConsumer(ISubscription consumer, CancellationToken token)
        {
            return consumer;
        }

        /// <inheritdoc/>
        public Task SaveAsync(IAggregate aggregate, string operationId)
        {
            return this.SaveAsync(aggregate, operationId, null, default(CancellationToken));
        }

        /// <inheritdoc/>
        public Task SaveAsync(IAggregate aggregate, string operationId, Action<IHeadersAccessor> headers)
        {
            return this.SaveAsync(aggregate, operationId, headers, default(CancellationToken));
        }

        /// <inheritdoc/>
        public async Task SaveAsync(
            IAggregate aggregate,
            string operationId,
            Action<IHeadersAccessor> headers,
            CancellationToken cancellationToken
        )
        {
            using (_operation.Enter())
            {
                var tracked = _trackingAggregates.TryGetValue(aggregate.Id, out var current);
                if (tracked && !ReferenceEquals(current, aggregate))
                    throw new RepositoryMismatchException($"Aggregate {aggregate.Id} is already tracked by this repository");

                var persister = (IEventSourcedAggregate) aggregate;
                var changeSet = persister.GetChangeSet();
                if (changeSet.IsEmpty() && !PersistEmptyChangeset)
                {
                    return;
                }

                var stream = tracked ? _openedStreams[aggregate.Id] : OpenNewStream(aggregate);
                if (!stream.IsWritable)
                {
                    throw new AggregateReadOnlyException();
                }

                if (aggregate is IInvariantsChecker checker)
                {
                    var check = checker.CheckInvariants();

                    // A retry can violate an invariant because the original operation already succeeded.
                    if (check.IsInvalid && await stream.ContainsOperationAsync(operationId).ConfigureAwait(false))
                    {
                        return;
                    }

                    check.ThrowIfInvalid();
                }

                headers?.Invoke(changeSet);

                var chunk = await stream.AppendAsync(changeSet, operationId, cancellationToken).ConfigureAwait(false);
                if (chunk == null)
                {
                    // A duplicate operation can leave the local state out of sync with the stream.
                    ClearInternal();
                    return;
                }

                persister.Persisted(changeSet);

                // A failed first append must allow a retry with a fresh instance.
                if (!tracked)
                    _trackingAggregates.Add(aggregate.Id, aggregate);

                if (_snapshots != null && aggregate is ISnapshottable snapshottable)
                {
                    await _snapshots.AddAsync(aggregate.Id, snapshottable.GetSnapshot(), cancellationToken)
                        .ConfigureAwait(false);
                }
            }
        }

        /// <summary>Opens a stream and reuses its concurrency version until the repository is cleared.</summary>
        protected virtual IStream OpenStream(string streamId)
        {
            if (_openedStreams.TryGetValue(streamId, out IStream stream))
            {
                return stream;
            }

            stream = _streams.OpenOptimisticConcurrency(streamId);
            _openedStreams.Add(streamId, stream);
            return stream;
        }

        private IStream OpenNewStream(IAggregate aggregate)
        {
            if (aggregate.IsNew)
            {
                var newStream = OpenStream(aggregate.Id);
                if (newStream is OptimisticConcurrencyStream os)
                {
                    os.MarkAsNew();
                }

                return newStream;
            }

            throw new RepositoryMismatchException($"Aggregate {aggregate.Id} was not loaded by this repository");
        }

        /// <inheritdoc/>
        public void Clear()
        {
            using (_operation.Enter())
            {
                ClearInternal();
            }
        }

        private void ClearInternal()
        {
            _trackingAggregates.Clear();
            _openedStreams.Clear();
        }
    }
}
