using System;
using System.Threading.Tasks;
using NStore.Core.Persistence;

namespace NStore.Tpl
{
    public class AsyncWriteJob : WriteJob
    {
        private readonly TaskCompletionSource<IChunk> _completionSource =
            new TaskCompletionSource<IChunk>(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly bool _deferPositionConflict;

        public Task<IChunk> Task => _completionSource.Task;

        public AsyncWriteJob(string partitionId, long index, object payload, string operationId) :
            this(partitionId, index, payload, operationId, deferPositionConflict: false)
        {
        }

        internal AsyncWriteJob(string partitionId, long index, object payload, string operationId, bool deferPositionConflict) :
            base(partitionId, index, payload, operationId)
        {
            _deferPositionConflict = deferPositionConflict;
        }

        public override void Succeeded()
        {
            base.Succeeded();
            _completionSource.TrySetResult(Chunk);
        }

        public override void Failed(WriteResult result)
        {
            base.Failed(result);
            // A batch may still throw its retry-limit exception after reporting a position conflict.
            if (result != WriteResult.DuplicatedPosition || !_deferPositionConflict)
            {
                _completionSource.TrySetResult(null);
            }
        }

        internal void CompletePositionConflict()
        {
            if (Result == WriteResult.DuplicatedPosition)
            {
                _completionSource.TrySetResult(null);
            }
        }

        internal void Fault(Exception exception)
        {
            _completionSource.TrySetException(exception);
        }
    }
}
