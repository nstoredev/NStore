using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Xunit;

namespace NStore.Core.Tests
{
    public class AsyncParallelExtensionsTests
    {
        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task foreach_async_should_cancel_and_drain_workers_when_enumeration_fails(bool throwOnCancellation)
        {
            var failure = new InvalidOperationException("enumeration failed");
            var timeout = TimeSpan.FromSeconds(5);
            using var started = new ManualResetEventSlim();
            using var caller = new CancellationTokenSource();
            var cancelling = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            IEnumerable<int> Items()
            {
                yield return 1;
                Assert.True(started.Wait(timeout));
                throw failure;
            }

            var execution = AsyncParallelExtensions.ForEachAsync(Items(), 2, async (_, token) =>
            {
                using var registration = throwOnCancellation
                    ? token.Register(() => throw new InvalidOperationException("cancellation callback failed"))
                    : default;
                started.Set();
                try
                {
                    await Task.Delay(Timeout.Infinite, token);
                }
                finally
                {
                    cancelling.SetResult();
                    await release.Task;
                }
            }, caller.Token);

            try
            {
                await cancelling.Task.WaitAsync(timeout);
                Assert.False(execution.IsCompleted);
                release.SetResult();
                Assert.Same(failure, await Assert.ThrowsAsync<InvalidOperationException>(
                    () => execution.WaitAsync(timeout)));
            }
            finally
            {
                caller.Cancel();
                release.TrySetResult();
            }
        }

        [Fact]
        public async Task foreach_async_should_wait_for_running_tasks_before_throwing_cancellation()
        {
            var source = new[] { 1, 2, 3 };
            var firstItemStarted = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseFirstItem = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var firstItemExited = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            using var cts = new CancellationTokenSource();

            var execution = AsyncParallelExtensions.ForEachAsync(
                source,
                maxDegreeOfParallelism: 1,
                async (item, _) =>
                {
                    if (item == 1)
                    {
                        firstItemStarted.TrySetResult(true);
                        await releaseFirstItem.Task.ConfigureAwait(false);
                        firstItemExited.TrySetResult(true);
                    }
                },
                cts.Token);

            await firstItemStarted.Task.ConfigureAwait(false);
            cts.Cancel();

            Assert.False(firstItemExited.Task.IsCompleted);
            Assert.False(execution.IsCompleted);

            releaseFirstItem.TrySetResult(true);

            await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
                await execution.ConfigureAwait(false));
        }

        [Fact]
        public async Task foreach_async_should_fail_fast_on_first_exception()
        {
            var source = new[] { 1, 2, 3 };

            var error = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                await AsyncParallelExtensions.ForEachAsync(
                        source,
                        maxDegreeOfParallelism: 3,
                        (item, _) =>
                        {
                            if (item % 2 == 0)
                            {
                                throw new InvalidOperationException($"boom-{item}");
                            }

                            return Task.CompletedTask;
                        },
                        CancellationToken.None)
                    .ConfigureAwait(false))
                .ConfigureAwait(false);

            Assert.Equal("boom-2", error.Message);
        }

        [Fact]
        public async Task foreach_async_should_preserve_the_failure_that_cancelled_running_work()
        {
            var source = new[] { 1, 2 };
            var firstItemStarted = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

            var error = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                await AsyncParallelExtensions.ForEachAsync(
                        source,
                        maxDegreeOfParallelism: 2,
                        async (item, ct) =>
                        {
                            if (item == 1)
                            {
                                firstItemStarted.TrySetResult(true);
                                await Task.Delay(Timeout.Infinite, ct).ConfigureAwait(false);
                                return;
                            }

                            await firstItemStarted.Task.ConfigureAwait(false);
                            throw new InvalidOperationException("boom");
                        },
                        CancellationToken.None)
                    .ConfigureAwait(false))
                .ConfigureAwait(false);

            Assert.Equal("boom", error.Message);
        }
    }
}
