using System;
using System.Threading;
using System.Threading.Tasks;
using NStore.Core.InMemory;
using Xunit;

namespace NStore.Core.Tests.InMemory
{
    public class InMemoryLockSafetyTests
    {
        private sealed class ThreadSwitchingNetworkSimulator : INetworkSimulator
        {
            public Task<long> WaitFast() => Task.Run(() => 0L);

            public async Task<long> Wait()
            {
                await Task.Run(() => Thread.Sleep(1)).ConfigureAwait(false);
                return 0L;
            }
        }

        private sealed class CustomSimulatorException : Exception
        {
            public CustomSimulatorException() : base("Simulated network failure")
            {
            }
        }

        private sealed class ToggleThrowingNetworkSimulator : INetworkSimulator
        {
            public bool ShouldThrow { get; set; }

            public Task<long> WaitFast()
            {
                if (ShouldThrow)
                {
                    throw new CustomSimulatorException();
                }

                return Task.FromResult(0L);
            }

            public Task<long> Wait()
            {
                if (ShouldThrow)
                {
                    throw new CustomSimulatorException();
                }

                return Task.FromResult(0L);
            }
        }

        [Fact]
        public async Task ReplaceOneAsync_WithThreadSwitchingSimulator_ReleasesWriteLockCleanly()
        {
            var persistence = new InMemoryPersistence(new ThreadSwitchingNetworkSimulator());
            var appended = await persistence.AppendAsync("p1", 1, "v1", "op1", CancellationToken.None);

            Exception threadException = null;
            var thread = new Thread(() =>
            {
                try
                {
                    persistence.ReplaceOneAsync(appended.Position, "p2", 1, "v2", "op2", CancellationToken.None)
                        .GetAwaiter()
                        .GetResult();
                }
                catch (Exception ex)
                {
                    threadException = ex;
                }
            });
            thread.Start();
            Assert.True(thread.Join(TimeSpan.FromSeconds(10)));
            Assert.Null(threadException);

            var second = await persistence.AppendAsync("p1", 2, "v3", "op3", CancellationToken.None);
            Assert.NotNull(second);

            var replaced = await persistence.ReadOneAsync(appended.Position, CancellationToken.None);
            Assert.NotNull(replaced);
            Assert.Equal("v2", replaced.Payload);
        }

        [Fact]
        public async Task ReadOneAsync_WhenSimulatorThrows_PropagatesOriginalExceptionAndAllowsSubsequentWrites()
        {
            var simulator = new ToggleThrowingNetworkSimulator();
            var persistence = new InMemoryPersistence(simulator);
            var first = await persistence.AppendAsync("p1", 1, "v1", "op1", CancellationToken.None);

            simulator.ShouldThrow = true;
            await Assert.ThrowsAsync<CustomSimulatorException>(
                () => persistence.ReadOneAsync(first.Position, CancellationToken.None));

            simulator.ShouldThrow = false;
            var second = await persistence.AppendAsync("p1", 2, "v2", "op2", CancellationToken.None);
            Assert.NotNull(second);
        }

        [Fact]
        public async Task ReadByOperationIdAsync_WithNullOperationId_ReturnsNullWithoutLeakingReadLock()
        {
            var persistence = new InMemoryPersistence();
            await persistence.AppendAsync("p1", 1, "v1", "op1", CancellationToken.None);

            var found = await persistence.ReadByOperationIdAsync("p1", null, CancellationToken.None);
            Assert.Null(found);

            var appendTask = persistence.AppendAsync("p1", 2, "v2", "op2", CancellationToken.None);
            var completed = await Task.WhenAny(appendTask, Task.Delay(TimeSpan.FromSeconds(5)));
            Assert.Same(appendTask, completed);
            Assert.NotNull(await appendTask);
        }

        [Theory]
        [InlineData(0)]
        [InlineData(-1)]
        public async Task ReadOneAsync_WithNonPositivePosition_ReturnsNull(long position)
        {
            var persistence = new InMemoryPersistence();
            await persistence.AppendAsync("p1", 1, "v1", "op1", CancellationToken.None);

            var chunk = await persistence.ReadOneAsync(position, CancellationToken.None);
            Assert.Null(chunk);
        }
    }
}
