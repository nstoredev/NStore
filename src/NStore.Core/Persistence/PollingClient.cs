using System;
using System.Threading;
using System.Threading.Tasks;
using NStore.Core.Logging;

namespace NStore.Core.Persistence
{
    public class PollingClient
    {
        private sealed class Sequencer : ISubscription
        {
            private readonly ISubscription _subscription;
            private readonly INStoreLogger _logger;
            public long Position { get; private set; } = 0;

            public long Processed { get; private set; }
            public int RetriesOnHole { get; private set; }
            public bool RetryHole { get; private set; }
            public Sequencer(long lastPosition, ISubscription subscription, INStoreLogger logger)
            {
                Position = lastPosition;
                _subscription = subscription;
                _logger = logger;
            }

            public async Task<bool> OnNextAsync(IChunk chunk)
            {
                _logger.LogDebug("OnNext {Position}", chunk.Position);

                var expectedPosition = Position + 1;
                if (chunk.Position != expectedPosition)
                {
                    var lastMissingPosition = chunk.Position - 1;
                    if (RetriesOnHole < 5)
                    {
                        RetryHole = true;
                        RetriesOnHole++;
                        _logger.LogDebug("Hole detected from {FirstMissingPosition} through {LastMissingPosition} - {Retries}",
                            expectedPosition, lastMissingPosition, RetriesOnHole);
                        return false;
                    }
                    _logger.LogWarning("Skipping hole from {FirstMissingPosition} through {LastMissingPosition}",
                        expectedPosition, lastMissingPosition);
                }

                // Advance only after successful delivery, including a consumer-requested stop.
                var shouldContinue = await _subscription.OnNextAsync(chunk).ConfigureAwait(false);
                RetriesOnHole = 0;
                Position = chunk.Position;
                Processed++;
                return shouldContinue;
            }

            public Task OnStartAsync(long indexOrPosition)
            {
                _logger.LogDebug("OnStart({Position})", indexOrPosition);

                Position = indexOrPosition - 1;
                Processed = 0;
                // A failed delivery after skipping a hole waits for the next poll.
                RetryHole = false;
                return _subscription.OnStartAsync(indexOrPosition);
            }

            public Task CompletedAsync(long indexOrPosition)
            {
                // An empty read can complete at zero even when the poller has a saved checkpoint.
                _logger.LogDebug("Completed({Position})", Position);
                return _subscription.CompletedAsync(Position);
            }

            public Task StoppedAsync(long indexOrPosition)
            {
                _logger.LogDebug("Stopped({Position})", Position);
                return _subscription.StoppedAsync(Position);
            }

            public Task OnErrorAsync(long indexOrPosition, Exception ex)
            {
                return _subscription.OnErrorAsync(indexOrPosition, ex);
            }
        }

        private CancellationTokenSource _source;
        private readonly IPersistence _store;
        public int PollingIntervalMilliseconds { get; set; }
        public int HoleDetectionTimeout { get; set; }
        public long Position => _sequencer.Position;

        private readonly Sequencer _sequencer;
        private readonly INStoreLogger _logger;
        private int _isPolling = 0;
        private volatile bool _stopped = false;
        
        public bool IsActive => !_stopped;

        public PollingClient(IPersistence store, long lastPosition, ISubscription subscription, INStoreLoggerFactory inStoreLoggerFactory)
        {
            this._logger = inStoreLoggerFactory.CreateLogger(GetType().FullName);

            _sequencer = new Sequencer(lastPosition, subscription, _logger);
            _store = store;
            PollingIntervalMilliseconds = 200;
            HoleDetectionTimeout = 2000;
        }

        public async Task Stop()
        {
            if (_source != null)
            {
#if NET8_0_OR_GREATER
                await _source.CancelAsync();
#else
                _source.Cancel();       
#endif
                _source.Dispose();
                _source = null;
            }

            while (!_stopped)
            {
                await Task.Delay(100, CancellationToken.None).ConfigureAwait(false);
            }
        }

        /// <summary>Starts polling in the background.</summary>
        public void Start() => Start(null);

        /// <summary>
        /// Starts polling. If an exception terminates the worker, the callback receives it
        /// once on a background thread after the poller has been marked inactive.
        /// Stopping the poller and errors handled by the subscription do not invoke the callback.
        /// </summary>
        public void Start(Action<Exception> onWorkerFaulted)
        {
            _source = new CancellationTokenSource();
            var token = _source.Token;
            _stopped = false;
            _ = Task.Run(async () =>
            {
                Exception failure = null;
                try
                {
                    while (!token.IsCancellationRequested)
                    {
                        await Poll(token).ConfigureAwait(false);
                        if (!token.IsCancellationRequested)
                        {
                            await Task.Delay(PollingIntervalMilliseconds, token).ConfigureAwait(false);
                        }
                    }
                }
                catch (OperationCanceledException) when (token.IsCancellationRequested)
                {
                    // Stop cancels both the active read and the delay between polls.
                }
                catch (Exception ex)
                {
                    failure = ex;
                }
                finally
                {
                    _stopped = true;
                }

                if (failure == null)
                    return;

                try
                {
                    onWorkerFaulted?.Invoke(failure);
                }
                catch (Exception callbackError)
                {
                    _logger.LogError("Error in polling worker failure callback: {Error}", callbackError);
                }

                _logger.LogError("Polling worker failed: {Error}", failure);
            }, CancellationToken.None); // The worker must run its finally even if Stop has already cancelled the token.
        }

        public async Task Poll(int timeoutInMilliseconds)
        {
            using var timeout = new CancellationTokenSource(timeoutInMilliseconds);
            await Poll(timeout.Token).ConfigureAwait(false);
        }

        public Task Poll()
        {
            return Poll(CancellationToken.None);
        }

        public async Task Poll(CancellationToken token)
        {
            if (Interlocked.CompareExchange(ref _isPolling, 1, 0) == 0)
            {
                try
                {
                    await InnerPolling(token).ConfigureAwait(false);
                }
                finally
                {
                    Interlocked.Exchange(ref _isPolling, 0);
                }
            }
#if NSTORE_CHECKED_POLLER
            else
            {
                throw new PollingException("Already polling");
            }
#endif
        }

        private async Task InnerPolling(CancellationToken token)
        {
            do
            {
                using (_logger.BeginScope("Poll"))
                {
                    var start = Position + 1;
                    await _store.ReadAllAsync(
                        start,
                        _sequencer,
                        int.MaxValue,
                        token
                    ).ConfigureAwait(false);

                    if (_sequencer.RetryHole)
                    {
                        await Task.Delay(HoleDetectionTimeout, token).ConfigureAwait(false);
                    }

                    if (_logger.IsDebugEnabled)
                    {
                        _logger.LogDebug($"HoleDetected : {_sequencer.RetriesOnHole}");
                        _logger.LogDebug(
                            $"Polled from {start} to {_sequencer.Position}, processed {_sequencer.Processed} chunks");
                    }
                }
            } while (_sequencer.RetryHole);
        }
    }
}
