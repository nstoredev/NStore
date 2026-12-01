using System.Collections.Generic;
using System.Threading.Tasks;
using NStore.Core.Persistence;
using NStore.Persistence.Tests;
using Xunit;

namespace NStore.Persistence.MsSql.Tests
{
    public class PollingCompletionTests : BasePersistenceTest
    {
        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task empty_poll_should_complete_at_the_last_checkpoint(bool resumeFromCheckpoint)
        {
            var first = await Store.AppendAsync("a", 1, "first");
            var completions = new List<long>();
            var deliveries = new List<long>();
            var subscription = new LambdaSubscription(chunk =>
            {
                deliveries.Add(chunk.Position);
                return Subscription.Continue;
            })
            {
                OnComplete = position =>
                {
                    completions.Add(position);
                    return Task.CompletedTask;
                }
            };
            var poller = new PollingClient(Store, resumeFromCheckpoint ? first.Position : 0, subscription, LoggerFactory);

            await poller.Poll(5000);
            await poller.Poll(5000);
            Assert.Equal(new[] { first.Position, first.Position }, completions);
            Assert.Equal(first.Position, poller.Position);

            var next = await Store.AppendAsync("a", 2, "next");
            await poller.Poll(5000);
            Assert.Equal(new[] { first.Position, first.Position, next.Position }, completions);
            Assert.Equal(resumeFromCheckpoint ? new[] { next.Position } : new[] { first.Position, next.Position }, deliveries);
        }
    }
}
