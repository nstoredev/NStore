using System.Threading;
using System.Threading.Tasks;
using NStore.Core.InMemory;

namespace NStore.Domain.Tests
{
    internal sealed class PausedReadSimulator : INetworkSimulator
    {
        private readonly TaskCompletionSource<long> _resume = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _readStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        public Task ReadStarted => _readStarted.Task;
        public void Resume() => _resume.TrySetResult(0L);

        public Task<long> WaitFast()
        {
            _readStarted.TrySetResult();
            return _resume.Task;
        }

        public Task<long> Wait() => Task.FromResult(0L);
    }

    internal sealed class CancellingNetworkSimulator : INetworkSimulator
    {
        private readonly CancellationTokenSource _cts;
        private readonly int _cancelOnWaitFastCall;
        private int _armed;
        private int _waitFastCalls;

        public CancellingNetworkSimulator(CancellationTokenSource cts, int cancelOnWaitFastCall)
        {
            _cts = cts;
            _cancelOnWaitFastCall = cancelOnWaitFastCall;
        }

        public void Arm() => Volatile.Write(ref _armed, 1);

        public Task<long> WaitFast()
        {
            if (Volatile.Read(ref _armed) == 1 && Interlocked.Increment(ref _waitFastCalls) == _cancelOnWaitFastCall)
            {
                _cts.Cancel();
            }

            return Task.FromResult(0L);
        }

        public Task<long> Wait() => Task.FromResult(0L);
    }
}
