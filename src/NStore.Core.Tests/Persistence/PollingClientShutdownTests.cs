using System;
using System.Threading.Tasks;
using NStore.Core.InMemory;
using NStore.Core.Logging;
using NStore.Core.Persistence;
using Xunit;

namespace NStore.Core.Tests.Persistence
{
    public class PollingClientShutdownTests
    {
        [Fact]
        public async Task Stop_completes_when_called_immediately_after_Start()
        {
            using var store = new InMemoryPersistence();
            var poller = new PollingClient(store, 0,
                new LambdaSubscription(_ => Subscription.Continue), NStoreNullLoggerFactory.Instance);

            // Repeat to exercise cancellation before the queued worker starts.
            for (var i = 0; i < 5; i++)
            {
                poller.Start();
                await poller.Stop().WaitAsync(TimeSpan.FromSeconds(5));
                Assert.False(poller.IsActive);
            }
        }
    }
}
