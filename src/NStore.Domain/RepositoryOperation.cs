using System;
using System.Threading;

namespace NStore.Domain
{
    // One guard per scoped repository. Reject overlap without waiting for the active call.
    internal sealed class RepositoryOperation : IDisposable
    {
        private int _inUse;

        internal RepositoryOperation Enter()
        {
            if (Interlocked.CompareExchange(ref _inUse, 1, 0) != 0)
                throw new InvalidOperationException("This repository already has an operation in progress.");

            return this;
        }

        void IDisposable.Dispose() => Volatile.Write(ref _inUse, 0);
    }
}
