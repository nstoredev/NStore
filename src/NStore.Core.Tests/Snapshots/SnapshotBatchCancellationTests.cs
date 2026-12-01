using System;
using System.Threading;
using System.Threading.Tasks;
using Moq;
using NStore.Core.Snapshots;
using Xunit;

namespace NStore.Core.Tests.Snapshots
{
    public class SnapshotBatchCancellationTests
    {
        [Fact]
        public async Task get_many_should_cancel_the_other_partition_token_when_a_read_cancels()
        {
            using var caller = new CancellationTokenSource();
            var otherPartitionToken = new TaskCompletionSource<CancellationToken>(
                TaskCreationOptions.RunContinuationsAsynchronously);
            var store = new Mock<ISnapshotStore>();
            store.Setup(s => s.GetLastAsync("first", It.IsAny<CancellationToken>()))
                .Returns((string _, CancellationToken token) =>
                {
                    otherPartitionToken.SetResult(token);
                    return Task.FromResult<SnapshotInfo>(null);
                });
            store.Setup(s => s.GetLastAsync("second", It.IsAny<CancellationToken>()))
                .Returns(async () =>
                {
                    await otherPartitionToken.Task;
                    throw new OperationCanceledException("Partition read cancelled");
                });
            await using var batch = new DefaultSnapshotBatchStore(store.Object);

            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                batch.GetManyAsync(new[] { "first", "second" }, caller.Token));

            Assert.True((await otherPartitionToken.Task).IsCancellationRequested);
            Assert.False(caller.IsCancellationRequested);
        }
    }
}
