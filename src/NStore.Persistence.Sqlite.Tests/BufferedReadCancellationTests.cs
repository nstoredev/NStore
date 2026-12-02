using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using NStore.Core.Persistence;
using NStore.Persistence.Tests;
using Xunit;

namespace NStore.Persistence.Sqlite.Tests
{
    public class BufferedReadCancellationTests : BasePersistenceTest
    {
        [Theory]
        [InlineData(2)]
        [InlineData(1)]
        public async Task cancelling_after_acknowledgement_stops_at_that_chunk(int limit)
        {
            await Store.AppendAsync("a", 1, "before range");
            var first = await Store.AppendAsync("a", 2, "first in range");
            await Store.AppendAsync("a", 3, "next in buffer");

            using var cancellation = new CancellationTokenSource();
            var events = new List<string>();
            Task Record(string value)
            {
                events.Add(value);
                return Task.CompletedTask;
            }
            var subscription = new LambdaSubscription(chunk =>
            {
                events.Add($"next {chunk.Position}");
                cancellation.Cancel();
                return Task.FromResult(true);
            })
            {
                OnStart = p => Record($"start {p}"),
                OnStop = p => Record($"stop {p}"),
                OnComplete = p => Record($"complete {p}"),
                OnError = (p, ex) => Record($"error {p} {ex.Message}")
            };

            await Store.ReadAllAsync(first.Position, subscription, limit, cancellation.Token);

            Assert.Equal(new[] { $"start {first.Position}", $"next {first.Position}", $"stop {first.Position}" }, events);
        }
    }
}
