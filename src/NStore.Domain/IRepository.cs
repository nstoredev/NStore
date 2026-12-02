using System;
using System.Threading;
using System.Threading.Tasks;

namespace NStore.Domain
{
    /// <summary>
    /// Stateful (thread unsafe) repository
    /// </summary>
    public interface IRepository
    {
        Task<T> GetByIdAsync<T>(string id) where T : IAggregate;
        Task<T> GetByIdAsync<T>(string id, CancellationToken cancellationToken) where T : IAggregate;

        Task<IAggregate> GetByIdAsync(Type aggregateType, string id);
        Task<IAggregate> GetByIdAsync(Type aggregateType, string id, CancellationToken cancellationToken);

        Task SaveAsync(IAggregate aggregate, string operationId);
        Task SaveAsync(IAggregate aggregate, string operationId, Action<IHeadersAccessor> headers);
        Task SaveAsync(IAggregate aggregate, string operationId, Action<IHeadersAccessor> headers, CancellationToken cancellationToken);

        /// <summary>
        /// Clears tracked aggregates. Reload them before saving again.
        /// An aggregate whose first save is in progress remains tracked if that save commits. <br />
        /// Useful if you got a concurrency exception and you need to reload
        /// the aggregate to retry.
        /// </summary>
        /// <returns></returns>
        void Clear();
    }
}