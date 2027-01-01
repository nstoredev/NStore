using System;
using System.Threading;
using System.Threading.Tasks;
using NStore.Core.Persistence;
using NStore.Persistence.Mongo;
using NStore.Tpl;
using Xunit;

namespace NStore.Persistence.Tests
{
    public class MongoDuplicateKeyTests : BasePersistenceTest
    {
        private string _collectionPrefix = "events";

        public MongoDuplicateKeyTests() : base(autoCreateStore: false)
        {
        }

        protected internal override MongoPersistenceOptions GetMongoPersistenceOptions()
        {
            var options = base.GetMongoPersistenceOptions();
            options.PartitionsCollectionName = _collectionPrefix;
            return options;
        }

        [Theory]
        [InlineData("events", false)]
        [InlineData("events", true)]
        [InlineData("partition_operation_events", false)]
        [InlineData("partition_operation_events", true)]
        public async Task Append_retries_a_duplicate_position(string collectionPrefix, bool useBatch)
        {
            _collectionPrefix = collectionPrefix;
            var store = Create(true);
            try
            {
                // Both local sequences start at zero. The other writer takes position 1 first.
                var otherWriter = Create(false);
                var first = await otherWriter.AppendAsync("other", 1, "first", "seed", CancellationToken.None);
                Assert.Equal(1, first.Position);

                var retried = await AppendAsync(store, useBatch, 1, "incoming", "fresh");

                Assert.NotNull(retried);
                Assert.Equal(2, retried.Position);
                var persisted = store.ReadByOperationId("stream", "fresh");
                Assert.NotNull(persisted);
                Assert.Equal(retried.Position, persisted.Position);
                Assert.Equal(1, persisted.Index);
                Assert.Equal("incoming", persisted.Payload);
            }
            finally
            {
                Clear(store, drop: true);
            }
        }

        [Theory]
        [InlineData("regular_operation", false)]
        [InlineData("regular_operation", true)]
        [InlineData("my_partition_index", false)]
        [InlineData("my_partition_index", true)]
        public async Task Append_returns_null_for_a_repeated_operation(string operationId, bool useBatch)
        {
            var store = Create(true);
            try
            {
                var original = await store.AppendAsync("stream", 1, "original", operationId, CancellationToken.None);

                var duplicate = await AppendAsync(store, useBatch, 2, "duplicate", operationId);

                Assert.Null(duplicate);
                var persisted = Assert.Single(store.ReadForward("stream", 0, long.MaxValue, int.MaxValue));
                Assert.Equal(original.Position, persisted.Position);
                Assert.Equal(1, persisted.Index);
                Assert.Equal(operationId, persisted.OperationId);
                Assert.Equal("original", persisted.Payload);
            }
            finally
            {
                Clear(store, drop: true);
            }
        }

        [Fact]
        public async Task Replace_does_not_confuse_the_operation_value_with_the_index_name()
        {
            var store = Create(true);
            try
            {
                var original = await store.AppendAsync("first", 1, "original", "op", CancellationToken.None);
                await store.AppendAsync("second", 1, "other", "my_partition_index", CancellationToken.None);

                var replaced = await store.ReplaceOneAsync(original.Position, "second", 2, "replacement",
                    "my_partition_index", CancellationToken.None);

                Assert.Null(replaced);
                Assert.Equal("original", (await store.ReadOneAsync(original.Position, CancellationToken.None)).Payload);
            }
            finally
            {
                Clear(store, drop: true);
            }
        }

        private async Task<IChunk> AppendAsync(IPersistence store, bool useBatch, long index, string payload, string operationId)
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            if (!useBatch)
                return await store.AppendAsync("stream", index, payload, operationId, timeout.Token);

            await using var decorator = new PersistenceBatchAppendDecorator(store, _logger, 1, Timeout.Infinite);
            return await decorator.AppendAsync("stream", index, payload, operationId, CancellationToken.None)
                .WaitAsync(timeout.Token);
        }
    }
}
