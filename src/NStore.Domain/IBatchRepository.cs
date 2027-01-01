using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using NStore.Core.Persistence;

namespace NStore.Domain
{
    /// <summary>Loads and saves batches of aggregates within a scoped unit of work.</summary>
    /// <remarks>
    /// Each instance tracks one aggregate per ID. The repository is not thread-safe.
    /// Overlapping reads, saves and calls to <see cref="Clear"/> on the same instance
    /// throw <see cref="InvalidOperationException"/>.
    /// </remarks>
    public interface IBatchRepository
    {
        /// <summary>Returns tracked instances and loads only the missing IDs.</summary>
        /// <remarks>New instances enter tracking only after the entire read succeeds.</remarks>
        Task<IReadOnlyDictionary<string, T>> GetManyByIdAsync<T>(
            IReadOnlyCollection<string> ids,
            CancellationToken cancellationToken = default
        ) where T : IAggregate, IEventSourcedAggregate;

        /// <summary>Saves a batch and reports the outcome of each aggregate, including concurrency conflicts.</summary>
        /// <remarks>
        /// <para>
        /// A batch can commit partially. If the provider throws, the repository applies confirmed writes
        /// and evicts unconfirmed ones before propagating the exception. Reload failed aggregates with
        /// <see cref="GetManyByIdAsync{T}"/> before retrying. Other tracked instances can be reused.
        /// </para>
        /// <para>Snapshot creation and storage failures do not change the result of committed writes.</para>
        /// </remarks>
        /// <param name="aggregates">Aggregates with distinct IDs.</param>
        /// <param name="operationId">Reuse the same ID when retrying a batch. Passing null generates a new ID per write.</param>
        /// <param name="headers">Optional callback that sets headers on each changeset to be written.</param>
        /// <param name="parallelBatchAppendOptions">Split writes only when multiple writers and batches are needed.</param>
        /// <param name="cancellationToken">Token for cancelling outstanding work.</param>
        /// <exception cref="ArgumentException">The input contains duplicate aggregate IDs.</exception>
        /// <exception cref="RepositoryMismatchException">
        /// Another instance with the same ID is tracked, or an existing aggregate was loaded elsewhere.
        /// </exception>
        Task<BatchSaveResult> SaveManyAsync(
            IReadOnlyList<IAggregate> aggregates,
            string operationId,
            Action<IHeadersAccessor> headers = null,
            ParallelBatchAppendOptions parallelBatchAppendOptions = null,
            CancellationToken cancellationToken = default);

        /// <summary>Discards all tracked instances so the next read reloads them from storage.</summary>
        void Clear();
    }
}
