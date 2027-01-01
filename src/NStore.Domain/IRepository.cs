using System;
using System.Threading;
using System.Threading.Tasks;

namespace NStore.Domain
{
    /// <summary>
    /// Loads and saves aggregates within a scoped unit of work.
    /// </summary>
    /// <remarks>
    /// Each instance tracks one aggregate per ID. The repository is not thread-safe.
    /// Overlapping reads, saves and calls to <see cref="Clear"/> on the same instance
    /// throw <see cref="InvalidOperationException"/>.
    /// </remarks>
    public interface IRepository
    {
        /// <summary>Returns the tracked aggregate or loads it from its event stream.</summary>
        Task<T> GetByIdAsync<T>(string id) where T : IAggregate;
        /// <inheritdoc cref="GetByIdAsync{T}(string)"/>
        Task<T> GetByIdAsync<T>(string id, CancellationToken cancellationToken) where T : IAggregate;

        /// <summary>Returns the tracked aggregate or loads it from its event stream.</summary>
        Task<IAggregate> GetByIdAsync(Type aggregateType, string id);
        /// <inheritdoc cref="GetByIdAsync(Type, string)"/>
        Task<IAggregate> GetByIdAsync(Type aggregateType, string id, CancellationToken cancellationToken);

        /// <inheritdoc cref="SaveAsync(IAggregate, string, Action{IHeadersAccessor}, CancellationToken)"/>
        Task SaveAsync(IAggregate aggregate, string operationId);
        /// <inheritdoc cref="SaveAsync(IAggregate, string, Action{IHeadersAccessor}, CancellationToken)"/>
        Task SaveAsync(IAggregate aggregate, string operationId, Action<IHeadersAccessor> headers);
        /// <summary>Appends pending changes for a new or tracked aggregate.</summary>
        /// <remarks>
        /// A new instance enters tracking after its first confirmed append. If the response is lost,
        /// reuse the same operation ID when retrying. Snapshot errors propagate after the events have
        /// committed, so a failed save does not always mean that the events were rejected.
        /// </remarks>
        /// <exception cref="RepositoryMismatchException">
        /// Another instance with this ID is tracked, or an existing aggregate to be written was loaded elsewhere.
        /// </exception>
        Task SaveAsync(IAggregate aggregate, string operationId, Action<IHeadersAccessor> headers, CancellationToken cancellationToken);

        /// <summary>
        /// Discards all tracked instances and streams. After a concurrency conflict, clear the repository
        /// and reload the aggregate before reapplying changes.
        /// </summary>
        void Clear();
    }
}