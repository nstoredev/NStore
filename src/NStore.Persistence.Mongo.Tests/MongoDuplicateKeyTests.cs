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
        protected internal override MongoPersistenceOptions GetMongoPersistenceOptions()
        {
            var options = base.GetMongoPersistenceOptions();
            options.PartitionsCollectionName = "partition_operation_events";
            return options;
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task Append_retries_a_duplicate_position(bool useBatch)
        {
            // Both local sequences start at zero. The other writer takes position 1 first.
            var otherWriter = Create(false);
            var first = await otherWriter.AppendAsync("other", 1, "first", "seed", CancellationToken.None);
            Assert.Equal(1, first.Position);

            var retried = await AppendAsync(useBatch, 1, "incoming", "fresh");

            Assert.NotNull(retried);
            Assert.Equal(2, retried.Position);
            var persisted = _persistence.ReadByOperationId("stream", "fresh");
            Assert.NotNull(persisted);
            Assert.Equal(retried.Position, persisted.Position);
            Assert.Equal(1, persisted.Index);
            Assert.Equal("incoming", persisted.Payload);
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task Append_returns_null_for_a_repeated_operation(bool useBatch)
        {
            const string operationId = "my_partition_index";
            var original = await _persistence.AppendAsync("stream", 1, "original", operationId, CancellationToken.None);

            var duplicate = await AppendAsync(useBatch, 2, "duplicate", operationId);

            Assert.Null(duplicate);
            var persisted = Assert.Single(_persistence.ReadForward("stream", 0, long.MaxValue, int.MaxValue));
            Assert.Equal(original.Position, persisted.Position);
            Assert.Equal(1, persisted.Index);
            Assert.Equal(operationId, persisted.OperationId);
            Assert.Equal("original", persisted.Payload);
        }

        [Fact]
        public async Task Replace_does_not_confuse_the_operation_value_with_the_index_name()
        {
            var original = await _persistence.AppendAsync("first", 1, "original", "op", CancellationToken.None);
            await _persistence.AppendAsync("second", 1, "other", "my_partition_index", CancellationToken.None);

            var replaced = await _persistence.ReplaceOneAsync(original.Position, "second", 2, "replacement",
                "my_partition_index", CancellationToken.None);

            Assert.Null(replaced);
            Assert.Equal("original", (await _persistence.ReadOneAsync(original.Position, CancellationToken.None)).Payload);
        }

        private async Task<IChunk> AppendAsync(bool useBatch, long index, string payload, string operationId)
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            if (!useBatch)
                return await _persistence.AppendAsync("stream", index, payload, operationId, timeout.Token);

            await using var decorator = new PersistenceBatchAppendDecorator(_persistence, _logger, 1, Timeout.Infinite);
            return await decorator.AppendAsync("stream", index, payload, operationId, CancellationToken.None)
                .WaitAsync(timeout.Token);
        }
    }
}
