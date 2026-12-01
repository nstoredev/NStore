using System;
using System.Threading.Tasks;
using NStore.Core.Persistence;

namespace NStore.Tpl
{
    public class AsyncWriteJob : WriteJob
    {
        private readonly TaskCompletionSource<IChunk> _completionSource =
            new TaskCompletionSource<IChunk>(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task<IChunk> Task => _completionSource.Task;

        public AsyncWriteJob(string partitionId, long index, object payload, string operationId) :
            base(partitionId, index, payload, operationId)
        {
        }

        public override void Succeeded()
        {
            base.Succeeded();
            this._completionSource.SetResult(this.Chunk);
        }

        public override void Failed(WriteResult result)
        {
            base.Failed(result);
            this._completionSource.SetResult(null);
        }

        internal void Fault(Exception exception)
        {
            _completionSource.TrySetException(exception);
        }
    }
}