using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using NStore.Core.InMemory;
using NStore.Core.Snapshots;
using Xunit;

namespace NStore.Domain.Tests
{
    public class QueuedSnapshotTests
    {
        private sealed record ItemAdded(string Sku);

        private sealed class Line
        {
            public int Quantity { get; set; }
        }

        private sealed class CartState
        {
            public Dictionary<string, Line> Lines { get; } = new();

            private void On(ItemAdded item)
            {
                if (!Lines.TryGetValue(item.Sku, out var line))
                {
                    line = new Line();
                    Lines.Add(item.Sku, line);
                }

                line.Quantity++;
            }

            public CartState Copy()
            {
                var copy = new CartState();
                foreach (var pair in Lines)
                    copy.Lines.Add(pair.Key, new Line { Quantity = pair.Value.Quantity });

                return copy;
            }
        }

        private sealed class Cart : Aggregate<CartState>, ISnapshottable
        {
            protected override string StateSignature => "cart-v1";
            public void Add(string sku) => Emit(new ItemAdded(sku));
            public int Quantity(string sku) => State.Lines[sku].Quantity;

            SnapshotInfo ISnapshottable.GetSnapshot() =>
                new SnapshotInfo(Id, Version, State.Copy(), StateSignature);
        }

        [Fact(Timeout = 15000)]
        public async Task queued_snapshot_with_a_state_copy_matches_replay_after_an_unsaved_change()
        {
            using var events = new InMemoryPersistence(new InMemoryPersistenceOptions());
            using var snapshots = new InMemoryPersistence(new InMemoryPersistenceOptions());
            var store = new PausedSnapshotStore(new DefaultSnapshotStore(snapshots));
            var factory = new DefaultAggregateFactory();
            var cart = new Cart();
            cart.Init("cart-1");
            cart.Add("book");

            await using (var batch = new DefaultSnapshotBatchStore(store))
            {
                var repository = new BatchRepository(factory, events, batch);
                try
                {
                    var save = repository.SaveManyAsync(new[] { cart }, "first");
                    await store.Started.Task.WaitAsync(TimeSpan.FromSeconds(5));
                    Assert.True((await save.WaitAsync(TimeSpan.FromSeconds(5))).Success);

                    // Reuse the aggregate after the commit while the snapshot write is still blocked.
                    cart.Add("book");
                    Assert.Equal(2, cart.Quantity("book"));
                }
                finally
                {
                    store.Release.TrySetResult(true);
                }
            }

            var snapshot = await store.GetLastAsync(cart.Id, CancellationToken.None);
            Assert.NotNull(snapshot);
            Assert.Equal(cart.Id, snapshot.SourceId);
            Assert.Equal(1L, snapshot.SourceVersion);
            Assert.Equal("cart-v1", snapshot.SchemaVersion);

            var replay = new BatchRepository(factory, events, null);
            var expected = (await replay.GetManyByIdAsync<Cart>(new[] { cart.Id }))[cart.Id];
            Assert.Equal(1, expected.Quantity("book"));
            var restored = new Cart();
            Assert.True(((ISnapshottable)restored).TryRestore(snapshot));
            Assert.Equal(expected.Version, restored.Version);
            Assert.Equal(expected.Quantity("book"), restored.Quantity("book"));
        }

        private sealed class PausedSnapshotStore(ISnapshotStore inner) : ISnapshotStore
        {
            public TaskCompletionSource<bool> Started { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public TaskCompletionSource<bool> Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

            public async Task AddAsync(string id, SnapshotInfo snapshot, CancellationToken token)
            {
                Started.TrySetResult(true);
                await Release.Task;
                await inner.AddAsync(id, snapshot, token);
            }

            public Task<SnapshotInfo> GetLastAsync(string id, CancellationToken token) =>
                inner.GetLastAsync(id, token);

            public Task<SnapshotInfo> GetAsync(string id, long version, CancellationToken token) =>
                inner.GetAsync(id, version, token);

            public Task DeleteAsync(string id, long from, long to, CancellationToken token) =>
                inner.DeleteAsync(id, from, to, token);
        }
    }
}
