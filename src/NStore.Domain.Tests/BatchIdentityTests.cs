using System;
using System.Threading.Tasks;
using Xunit;

namespace NStore.Domain.Tests
{
    public class BatchIdentityTests : BaseBatchRepositoryTest
    {
        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task Failed_preparation_allows_retry_with_a_new_instance(bool duplicateId)
        {
            var ticket = Ticket.CreateNew("Ticket_1");
            ticket.Sale();

            if (duplicateId)
            {
                await Assert.ThrowsAsync<ArgumentException>(() =>
                    BatchRepository.SaveManyAsync(new[] { ticket, ticket }, "invalid"));
            }
            else
            {
                await Assert.ThrowsAsync<InvalidOperationException>(() =>
                    BatchRepository.SaveManyAsync(new[] { ticket }, "invalid",
                        _ => throw new InvalidOperationException("Header failure")));
            }

            var replacement = Ticket.CreateNew(ticket.Id);
            replacement.Sale();
            var retry = await BatchRepository.SaveManyAsync(new[] { replacement }, "retry");

            Assert.True(retry.Success);
            Assert.Equal(1L, replacement.Version);
            var reloaded = await BatchRepository.GetManyByIdAsync<Ticket>(new[] { ticket.Id });
            Assert.Same(replacement, reloaded[ticket.Id]);
        }

        [Fact]
        public async Task Unchanged_new_instance_does_not_hide_a_persisted_aggregate()
        {
            var stored = Ticket.CreateNew("Ticket_1");
            stored.Sale();
            var saved = await CreateBatchRepository().SaveManyAsync(new[] { stored }, "sale");
            Assert.True(saved.Success);

            var empty = Ticket.CreateNew(stored.Id);
            var result = await BatchRepository.SaveManyAsync(new[] { empty }, "noop");

            Assert.Equal(AggregateSaveOutcome.Unchanged, Assert.Single(result.Results).Outcome);
            var loaded = await BatchRepository.GetManyByIdAsync<Ticket>(new[] { stored.Id });
            Assert.Equal(1L, loaded[stored.Id].Version);
            Assert.True(loaded[stored.Id].ExposedStateForTest.HasBeenSold);
        }

        [Fact]
        public async Task SaveManyAsync_rejects_another_instance_of_an_already_tracked_aggregate()
        {
            var ids = new[] { "Counter_1" };
            async Task<CounterAggregate> Load(IBatchRepository repo) =>
                (await repo.GetManyByIdAsync<CounterAggregate>(ids))[ids[0]];
            var a = CreateBatchRepository();
            var first = await Load(a);
            first.Increment();
            Assert.True((await a.SaveManyAsync(new[] { first }, "op1")).Success);
            var b = CreateBatchRepository();
            var second = await Load(b);
            Assert.NotSame(first, second);
            Assert.Equal(1L, second.Version);
            second.Increment();
            await Assert.ThrowsAsync<RepositoryMismatchException>(
                () => a.SaveManyAsync(new[] { second }, "op2"));
            Assert.Equal(1L, (await Load(CreateBatchRepository())).Version);
            Assert.Same(first, await Load(a));
        }
    }
}
