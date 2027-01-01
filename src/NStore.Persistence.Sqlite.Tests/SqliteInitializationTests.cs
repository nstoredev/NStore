using System.Threading;
using System.Threading.Tasks;
using NStore.Core.Persistence;
using NStore.Persistence.Tests;
using Xunit;

namespace NStore.Persistence.Sqlite.Tests
{
    public class SqliteInitializationTests : BasePersistenceTest
    {
        [Fact]
        public async Task reopening_an_existing_database_preserves_events_and_unique_constraints()
        {
            var token = CancellationToken.None;
            var first = await Store.AppendAsync("orders", 1, "first", "op-1", token);

            using var reopened = Create(dropOnInit: false);

            Assert.Equal("first", (await reopened.ReadOneAsync(first.Position, token)).Payload);
            await Assert.ThrowsAsync<DuplicateStreamIndexException>(
                () => reopened.AppendAsync("orders", 1, "conflict", "op-2", token));
            Assert.Null(await reopened.AppendAsync("orders", 2, "retry", "op-1", token));

            var next = await reopened.AppendAsync("orders", 2, "second", "op-2", token);
            Assert.Equal(first.Position + 1, next.Position);
        }
    }
}
