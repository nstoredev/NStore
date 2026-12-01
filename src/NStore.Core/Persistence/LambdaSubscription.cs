using System;
using System.Threading.Tasks;

namespace NStore.Core.Persistence
{
    public class LambdaSubscription : ISubscription
    {
        public delegate Task OnErrorDelegate(long position, Exception ex);
        public delegate Task OnStartDelegate(long position);
        public delegate Task OnCompleteDelegate(long position);
        public delegate Task OnStopDelegate(long position);

        private readonly ChunkProcessor _fn;
        private bool _stoppedVoluntarily;

        public bool ReadCompleted { get; private set; }
        /// <summary>True after an error until a subsequent read completes or voluntarily stops successfully.</summary>
        public bool Failed { get; private set; }
        /// <summary>Position reported with the most recent error, including after recovery.</summary>
        public long FailedPosition { get; private set; }
        /// <summary>The most recent error, retained after recovery for diagnostics.</summary>
        public Exception LastError { get; private set; }

        public OnErrorDelegate OnError { get; set; }
        public OnStartDelegate OnStart { get; set; }
        public OnCompleteDelegate OnComplete { get; set; }
        public OnStopDelegate OnStop { get; set; }

        public LambdaSubscription(ChunkProcessor fn)
        {
            _fn = fn;
        }

        public Task<bool> OnNextAsync(IChunk chunk)
        {
            _stoppedVoluntarily = false;
            var processing = this._fn(chunk);
            if (!Failed)
                return processing;

            if (processing.Status == TaskStatus.RanToCompletion)
            {
                _stoppedVoluntarily = !processing.Result;
                return processing;
            }

            return TrackVoluntaryStopAsync(processing);
        }

        public Task OnStartAsync(long indexOrPosition)
        {
            _stoppedVoluntarily = false;
            return OnStart != null
                ? OnStart(indexOrPosition)
                : Task.CompletedTask;
        }

        public Task CompletedAsync(long indexOrPosition)
        {
            ReadCompleted = true;
            _stoppedVoluntarily = false;
            var completed = OnComplete != null
                ? OnComplete(indexOrPosition)
                : Task.CompletedTask;
            return FinishRead(completed, true);
        }

        public Task StoppedAsync(long indexOrPosition)
        {
            ReadCompleted = true;
            var clearFailure = _stoppedVoluntarily;
            _stoppedVoluntarily = false;
            var stopped = OnStop != null
                ? OnStop(indexOrPosition)
                : Task.CompletedTask;
            return FinishRead(stopped, clearFailure);
        }

        private async Task<bool> TrackVoluntaryStopAsync(Task<bool> processing)
        {
            var keepReading = await processing.ConfigureAwait(false);
            _stoppedVoluntarily = !keepReading;
            return keepReading;
        }

        private Task FinishRead(Task callback, bool clearFailure)
        {
            if (!clearFailure || !Failed)
                return callback;

            if (callback.Status != TaskStatus.RanToCompletion)
                return ClearFailureAfterAsync(callback);

            Failed = false;
            return callback;
        }

        private async Task ClearFailureAfterAsync(Task callback)
        {
            await callback.ConfigureAwait(false);
            Failed = false;
        }

        public Task OnErrorAsync(long indexOrPosition, Exception ex)
        {
            _stoppedVoluntarily = false;
            LastError = ex;
            FailedPosition = indexOrPosition;
            Failed = ex != null;

            return OnError != null
                ? OnError(indexOrPosition, ex)
                : Task.CompletedTask;
        }
    }
}