using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.Sqlite;
using NStore.BaseSqlPersistence;
using NStore.Core.Logging;
using NStore.Core.Persistence;
using Xunit;

namespace NStore.Persistence.Sqlite.Tests
{
    public class BufferedReadCancellationTests
    {
        private sealed class CountingOptions : SqlitePersistenceOptions
        {
            public int OpenCount { get; private set; }

            public CountingOptions() : base(NStoreNullLoggerFactory.Instance)
            {
                ConnectionString = $"Data Source={Guid.NewGuid():N};Mode=Memory;Cache=Shared;Pooling=False";
                Serializer = new JsonSqliteSerializer();
            }

            public override Task<AbstractSqlContext> GetContextAsync(CancellationToken cancellationToken)
            {
                OpenCount++;
                return base.GetContextAsync(cancellationToken);
            }
        }

        [Theory]
        [InlineData("continue")]
        [InlineData("stop")]
        [InlineData("cancel")]
        public async Task buffered_decode_failure_respects_delivery_of_the_valid_prefix(string action)
        {
            var options = new CountingOptions();
            using var keepAlive = new SqliteConnection(options.ConnectionString);
            await keepAlive.OpenAsync();
            using var store = new SqlitePersistence(options);
            await store.InitAsync(CancellationToken.None);
            var valid = await store.AppendAsync("a", 1, "valid");
            var invalid = await store.AppendAsync("a", 2, "invalid");
            using var corrupt = keepAlive.CreateCommand();
            corrupt.CommandText = $"UPDATE [{options.StreamsTableName}] SET Payload = @payload WHERE Position = @position";
            corrupt.Parameters.AddWithValue("@payload", new byte[] { 0x7B });
            corrupt.Parameters.AddWithValue("@position", invalid.Position);
            Assert.Equal(1, await corrupt.ExecuteNonQueryAsync());
            using var cancellation = new CancellationTokenSource();
            var delivered = new List<long>();
            var stopped = new List<long>();
            var subscription = new LambdaSubscription(chunk =>
            {
                delivered.Add(chunk.Position);
                if (action == "cancel")
                    cancellation.Cancel();
                return Task.FromResult(action != "stop");
            })
            {
                OnStop = position => { stopped.Add(position); return Task.CompletedTask; }
            };

            await store.ReadAllAsync(1, subscription, 2, cancellation.Token);

            Assert.Equal(new[] { valid.Position }, delivered);
            if (action == "continue")
            {
                Assert.Empty(stopped);
                Assert.True(subscription.Failed);
                Assert.Equal(invalid.Position, subscription.FailedPosition);
            }
            else
            {
                Assert.False(subscription.Failed);
                Assert.Equal(new[] { valid.Position }, stopped);
            }
        }

        [Theory]
        [InlineData(2, true)]
        [InlineData(1, true)]
        [InlineData(2, false)]
        public async Task cancelling_after_acknowledgement_stops_at_that_chunk(int limit, bool hasAnotherChunk)
        {
            var options = new CountingOptions();
            using var keepAlive = new SqliteConnection(options.ConnectionString);
            await keepAlive.OpenAsync();
            using var store = new SqlitePersistence(options);
            await store.InitAsync(CancellationToken.None);
            await store.AppendAsync("a", 1, "before range");
            var first = await store.AppendAsync("a", 2, "first in range");
            if (hasAnotherChunk)
                await store.AppendAsync("a", 3, "next in buffer");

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

            var opensBeforeRead = options.OpenCount;
            await store.ReadAllAsync(first.Position, subscription, limit, cancellation.Token);

            Assert.Equal(opensBeforeRead + 1, options.OpenCount);
            Assert.Equal(new[] { $"start {first.Position}", $"next {first.Position}", $"stop {first.Position}" }, events);
        }
    }
}
