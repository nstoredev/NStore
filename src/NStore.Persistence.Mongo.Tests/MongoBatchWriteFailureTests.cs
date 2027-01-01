using System;
using System.Collections.Generic;
using System.Net;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using MongoDB.Bson;
using MongoDB.Driver;
using MongoDB.Driver.Core.Clusters;
using MongoDB.Driver.Core.Connections;
using MongoDB.Driver.Core.Servers;
using NStore.Core.Persistence;
using NStore.Persistence.Mongo;
using NStore.Tpl;
using Xunit;

namespace NStore.Persistence.Tests
{
    public class MongoBatchWriteFailureTests
    {
        [Fact]
        public async Task Retry_maps_errors_to_the_remaining_jobs_only()
        {
            var store = new FailingStore(false, maxRetries: 2)
            {
                ErrorsForAttempt = attempt => attempt == 1
                    ? new[] { Duplicate(1, "_id_"), Duplicate(2, "_id_") }
                    : new[] { Duplicate(0, "partition_index") }
            };
            var saved = new WriteJob("first", 1, "saved", "op1");
            var rejected = new WriteJob("second", 1, "duplicate", "op2");
            var retried = new WriteJob("third", 1, "retried", "op3");

            await store.AppendBatchAsync(new[] { saved, rejected, retried }, CancellationToken.None);

            Assert.Equal(2, store.Attempts);
            Assert.Equal(WriteJob.WriteResult.Committed, saved.Result);
            Assert.Equal(1, saved.Position);
            Assert.Equal(WriteJob.WriteResult.DuplicatedIndex, rejected.Result);
            Assert.Equal(WriteJob.WriteResult.Committed, retried.Result);
            Assert.Equal(5, retried.Position);
            Assert.Equal("op3", retried.Chunk.OperationId);
        }

        [Fact]
        public async Task Unknown_duplicate_stops_position_retries_without_losing_confirmed_writes()
        {
            var store = new FailingStore(false)
            {
                ErrorsForAttempt = _ => new[] { Duplicate(1, "_id_"), Duplicate(2, "external_unique") }
            };
            var saved = new WriteJob("first", 1, "saved", "op1");
            var conflict = new WriteJob("second", 1, "conflict", "op2");
            var rejected = new WriteJob("third", 1, "rejected", "op3");

            var error = await Assert.ThrowsAsync<MongoBulkWriteException<MongoChunk>>(
                () => store.AppendBatchAsync(new[] { saved, conflict, rejected }, CancellationToken.None));

            Assert.Same(store.Error, error);
            Assert.Equal(1, store.Attempts);
            Assert.Equal(WriteJob.WriteResult.Committed, saved.Result);
            Assert.Equal(WriteJob.WriteResult.DuplicatedPosition, conflict.Result);
            Assert.Null(conflict.Chunk);
            Assert.Equal(WriteJob.WriteResult.Failed, rejected.Result);
        }

        [Fact]
        public async Task Unacknowledged_partial_batch_leaves_even_processed_jobs_unconfirmed()
        {
            var store = new FailingStore(false, unprocessedCount: 1) { Unacknowledged = true };
            var processed = new WriteJob("first", 1, "processed", "op1");
            var pending = new WriteJob("second", 1, "pending", "op2");

            var error = await Assert.ThrowsAsync<MongoBulkWriteException<MongoChunk>>(
                () => store.AppendBatchAsync(new[] { processed, pending }, CancellationToken.None));

            Assert.Same(store.Error, error);
            Assert.Equal(1, store.Attempts);
            Assert.Equal(WriteJob.WriteResult.None, processed.Result);
            Assert.Equal(WriteJob.WriteResult.None, pending.Result);
        }

        [Fact]
        public async Task Unknown_unique_index_settles_a_standalone_job_and_preserves_the_bulk_error()
        {
            var store = new FailingStore(false, "external_unique");
            var first = new AsyncWriteJob("first", 1, "saved", "op1");
            var rejected = new AsyncWriteJob("second", 1, "rejected", "op2");

            var error = await Assert.ThrowsAsync<MongoBulkWriteException<MongoChunk>>(
                () => store.AppendBatchAsync(new[] { first, rejected }, CancellationToken.None));

            Assert.Same(store.Error, error);
            Assert.Equal(1, (await first.Task.WaitAsync(TimeSpan.FromSeconds(10))).Position);
            Assert.Equal(WriteJob.WriteResult.Failed, rejected.Result);
            Assert.Null(rejected.Chunk);
            Assert.Equal(0, rejected.Position);
            Assert.True(rejected.Task.IsFaulted);
            await Assert.ThrowsAsync<InvalidOperationException>(() => rejected.Task);
        }

        [Fact]
        public async Task Collation_metadata_is_not_part_of_the_index_name()
        {
            var store = new FailingStore(false, "partition_operation collation: { locale: \"en\", strength: 2 }");
            var first = new WriteJob("first", 1, "saved", "op1");
            var duplicate = new WriteJob("second", 1, "duplicate", "op2");

            await store.AppendBatchAsync(new[] { first, duplicate }, CancellationToken.None);

            Assert.Equal(WriteJob.WriteResult.Committed, first.Result);
            Assert.Equal(WriteJob.WriteResult.DuplicatedOperation, duplicate.Result);
        }

        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task Unhandled_write_error_reaches_the_rejected_append_without_losing_confirmed_writes(
            bool unknownDuplicate)
        {
            var rejection = unknownDuplicate
                ? Duplicate(1, "partition_operation_backup")
                : CreateBulkWriteError(1, ServerErrorCategory.Uncategorized, 121, "Document failed validation", null);
            var store = new FailingStore(false) { ErrorsForAttempt = _ => new[] { rejection } };
            await using var decorator = new PersistenceBatchAppendDecorator(store, null, 2, Timeout.Infinite);
            var first = decorator.AppendAsync("first", 1, "saved", "op1", CancellationToken.None);
            var rejected = decorator.AppendAsync("second", 1, "rejected", "op2", CancellationToken.None);

            var timeout = TimeSpan.FromSeconds(10);
            Assert.Equal(1, (await first.WaitAsync(timeout)).Position);
            var error = await Assert.ThrowsAsync<MongoBulkWriteException<MongoChunk>>(() => rejected.WaitAsync(timeout));
            Assert.Same(store.Error, error);
            Assert.Equal(1, store.Attempts);
        }

        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task AppendBatch_propagates_incomplete_results_without_committing_or_retrying(bool writeConcernFailure)
        {
            var store = new FailingStore(writeConcernFailure, unprocessedCount: writeConcernFailure ? 0 : 1);
            var job = new WriteJob("partition", 1, "payload", "operation");

            var error = await Assert.ThrowsAsync<MongoBulkWriteException<MongoChunk>>(
                () => store.AppendBatchAsync(new[] { job }, CancellationToken.None));

            Assert.Same(store.Error, error);
            Assert.Equal(WriteJob.WriteResult.None, job.Result);
            Assert.Equal(1, store.Attempts);
        }

        [Theory]
        [InlineData("partition_index", WriteJob.WriteResult.DuplicatedIndex, false)]
        [InlineData("partition_index", WriteJob.WriteResult.DuplicatedIndex, true)]
        [InlineData("partition_operation", WriteJob.WriteResult.DuplicatedOperation, false)]
        [InlineData("partition_operation", WriteJob.WriteResult.DuplicatedOperation, true)]
        [InlineData("_id_", WriteJob.WriteResult.DuplicatedPosition, false)]
        [InlineData("_id_", WriteJob.WriteResult.DuplicatedPosition, true)]
        public async Task Mixed_failure_preserves_the_indexed_error_and_leaves_the_other_job_unconfirmed(
            string indexName, WriteJob.WriteResult expected, bool hasUnprocessedRequest)
        {
            var store = new FailingStore(true, indexName, unprocessedCount: hasUnprocessedRequest ? 1 : 0);
            var unresolved = new WriteJob("first", 1, "payload", "operation");
            var duplicate = new WriteJob("second", 1, "payload", "operation");

            var jobs = new List<WriteJob> { unresolved, duplicate };
            if (hasUnprocessedRequest)
                jobs.Add(new WriteJob("third", 1, "payload", "operation"));

            var error = await Assert.ThrowsAsync<MongoBulkWriteException<MongoChunk>>(
                () => store.AppendBatchAsync(jobs.ToArray(), CancellationToken.None));

            Assert.Equal(expected, duplicate.Result);
            Assert.Equal(WriteJob.WriteResult.None, unresolved.Result);
            if (hasUnprocessedRequest)
                Assert.Equal(WriteJob.WriteResult.None, jobs[2].Result);
            Assert.Same(store.Error, error);
            Assert.Equal(1, store.Attempts);
        }

        [Theory]
        [InlineData("partition_index")]
        [InlineData("partition_operation")]
        public async Task Decorator_propagates_mixed_failure_only_to_the_unresolved_append(string indexName)
        {
            var store = new FailingStore(true, indexName);
            await using var decorator = new PersistenceBatchAppendDecorator(store, null, 2, Timeout.Infinite);
            var unresolved = decorator.AppendAsync("first", 1, "payload", "operation", CancellationToken.None);
            var duplicate = decorator.AppendAsync("second", 1, "payload", "operation", CancellationToken.None);

            var error = await Assert.ThrowsAsync<MongoBulkWriteException<MongoChunk>>(
                () => unresolved.WaitAsync(TimeSpan.FromSeconds(10)));
            Assert.Same(store.Error, error);
            if (indexName == "partition_index")
                await Assert.ThrowsAsync<DuplicateStreamIndexException>(() => duplicate.WaitAsync(TimeSpan.FromSeconds(10)));
            else
                Assert.Null(await duplicate.WaitAsync(TimeSpan.FromSeconds(10)));
            Assert.Equal(1, store.Attempts);
        }

        [Fact]
        public async Task Partial_batch_returns_committed_chunk_duplicate_error_and_unprocessed_exception()
        {
            var store = new FailingStore(false, "partition_index", unprocessedCount: 1);
            await using var decorator = new PersistenceBatchAppendDecorator(store, null, 3, Timeout.Infinite);
            var committed = decorator.AppendAsync("A", 1, "saved", "op-a", CancellationToken.None);
            var duplicate = decorator.AppendAsync("B", 1, "duplicate", "op-b", CancellationToken.None);
            var unprocessed = decorator.AppendAsync("C", 1, "pending", "op-c", CancellationToken.None);

            var timeout = TimeSpan.FromSeconds(10);
            var chunk = await committed.WaitAsync(timeout);
            Assert.Equal("A", chunk.PartitionId);
            Assert.Equal(1, chunk.Position);
            await Assert.ThrowsAsync<DuplicateStreamIndexException>(() => duplicate.WaitAsync(timeout));
            var error = await Assert.ThrowsAsync<MongoBulkWriteException<MongoChunk>>(() => unprocessed.WaitAsync(timeout));
            Assert.Same(store.Error, error);
            Assert.Equal(1, store.Attempts);
        }

        [Theory]
        [InlineData("partition_index")]
        [InlineData("partition_operation")]
        [InlineData("_id_")]
        public async Task Decorator_settles_each_append_when_write_errors_unprocessed_requests_and_write_concern_error_coexist(string indexName)
        {
            var store = new FailingStore(true, indexName, unprocessedCount: 1);
            await using var decorator = new PersistenceBatchAppendDecorator(store, null, 3, Timeout.Infinite);
            var processed = decorator.AppendAsync("A", 1, "processed", "op-a", CancellationToken.None);
            var duplicate = decorator.AppendAsync("B", 1, "duplicate", "op-b", CancellationToken.None);
            var unprocessed = decorator.AppendAsync("C", 1, "pending", "op-c", CancellationToken.None);

            var timeout = TimeSpan.FromSeconds(10);
            var error = await Assert.ThrowsAsync<MongoBulkWriteException<MongoChunk>>(() => processed.WaitAsync(timeout));
            Assert.Same(store.Error, error);
            Assert.Same(error, await Assert.ThrowsAsync<MongoBulkWriteException<MongoChunk>>(() => unprocessed.WaitAsync(timeout)));
            switch (indexName)
            {
                case "partition_index":
                    await Assert.ThrowsAsync<DuplicateStreamIndexException>(() => duplicate.WaitAsync(timeout));
                    break;
                case "partition_operation":
                    Assert.Null(await duplicate.WaitAsync(timeout));
                    break;
                case "_id_":
                    Assert.Same(error, await Assert.ThrowsAsync<MongoBulkWriteException<MongoChunk>>(() => duplicate.WaitAsync(timeout)));
                    break;
            }
            Assert.Equal(1, store.Attempts);
        }

        [Theory]
        [InlineData(1, false)]
        [InlineData(1, true)]
        [InlineData(2, false)]
        [InlineData(2, true)]
        public async Task Position_conflict_is_settled_even_if_sequence_refresh_fails(int maxRetries, bool cancel)
        {
            using var cancellation = new CancellationTokenSource();
            var store = new FailingStore(false, "_id_", maxRetries: maxRetries)
            {
                RefreshError = new TimeoutException(),
                CancelOnRefresh = cancel ? cancellation : null
            };
            var committed = new WriteJob("first", 1, "payload", "op1");
            var conflict = new WriteJob("second", 1, "payload", "op2");

            var error = await Record.ExceptionAsync(() =>
                store.AppendBatchAsync(new[] { committed, conflict }, cancellation.Token));

            Assert.Equal(WriteJob.WriteResult.Committed, committed.Result);
            Assert.Equal(1, committed.Position);
            Assert.Equal(WriteJob.WriteResult.DuplicatedPosition, conflict.Result);
            Assert.Null(conflict.Chunk);
            Assert.Equal(0, conflict.Position);
            Assert.Equal(1, store.Attempts);
            if (cancel)
            {
                Assert.Equal(cancellation.Token, Assert.IsAssignableFrom<OperationCanceledException>(error).CancellationToken);
                return;
            }

            if (maxRetries > 1)
            {
                Assert.Same(store.RefreshError, error);
                return;
            }

            var limit = Assert.IsType<BatchRetryLimitExceededException>(error);
            Assert.Equal(1, limit.RetryCount);
            Assert.Equal(1, limit.FailedJobsCount);
            Assert.Same(store.RefreshError, limit.InnerException);
        }

        private static BulkWriteError Duplicate(int index, string name) =>
            CreateBulkWriteError(index, ServerErrorCategory.DuplicateKey, 11000,
                $"E11000 duplicate key error collection: test.chunks index: {name} dup key: {{ value: 1 }}", null);

        // The driver constructs these types internally from the server response.
        [UnsafeAccessor(UnsafeAccessorKind.Constructor)]
        private static extern BulkWriteError CreateBulkWriteError(int index, ServerErrorCategory category, int code,
            string message, BsonDocument details);

        private sealed class FailingStore : MongoPersistence
        {
            private readonly bool _writeConcernFailure;
            private readonly int _unprocessedCount;

            public FailingStore(bool writeConcernFailure, string duplicateIndex = null, int unprocessedCount = 0, int maxRetries = 100) : base(new MongoPersistenceOptions
            {
                PartitionsConnectionString = "mongodb://localhost/test",
                UseLocalSequence = true,
                BatchAppendMaxRetries = maxRetries
            })
            {
                _writeConcernFailure = writeConcernFailure;
                ErrorsForAttempt = _ => duplicateIndex == null
                    ? Array.Empty<BulkWriteError>()
                    : new[] { Duplicate(1, duplicateIndex) };
                _unprocessedCount = unprocessedCount;
            }

            public MongoBulkWriteException<MongoChunk> Error { get; private set; }
            public int Attempts { get; private set; }

            public CancellationTokenSource CancelOnRefresh { get; set; }
            public Exception RefreshError { get; init; }
            public Func<int, BulkWriteError[]> ErrorsForAttempt { get; init; }
            public bool Unacknowledged { get; init; }

            internal override Task ReloadSequenceAsync(CancellationToken cancellationToken)
            {
                CancelOnRefresh?.Cancel();
                cancellationToken.ThrowIfCancellationRequested();
                return RefreshError == null ? Task.CompletedTask : Task.FromException(RefreshError);
            }

            internal override Task InsertBatchAsync(MongoChunk[] chunks, InsertManyOptions options, CancellationToken cancellationToken)
            {
                Attempts++;
                var requests = Array.ConvertAll<MongoChunk, WriteModel<MongoChunk>>(chunks, chunk => new InsertOneModel<MongoChunk>(chunk));
                int processedCount = requests.Length - _unprocessedCount;
                var processed = requests[..processedCount];
                var unprocessed = requests[processedCount..];
                var errors = ErrorsForAttempt(Attempts);
                BulkWriteResult<MongoChunk> result = Unacknowledged
                    ? new BulkWriteResult<MongoChunk>.Unacknowledged(chunks.Length, processed)
                    : new BulkWriteResult<MongoChunk>.Acknowledged(
                        requestCount: chunks.Length,
                        matchedCount: 0,
                        deletedCount: 0,
                        insertedCount: processed.Length - errors.Length,
                        modifiedCount: 0,
                        upserts: Array.Empty<BulkWriteUpsert>(),
                        processedRequests: processed);
                var connection = new ConnectionId(new ServerId(new ClusterId(), new DnsEndPoint("localhost", 27017)));
                var concern = _writeConcernFailure
                    ? CreateWriteConcernError(64, "WriteConcernFailed", "replication timed out", new BsonDocument(), Array.Empty<string>())
                    : null;
                Error = new MongoBulkWriteException<MongoChunk>(connection, result, errors, concern,
                    unprocessed);
                return Task.FromException(Error);
            }

            [UnsafeAccessor(UnsafeAccessorKind.Constructor)]
            private static extern WriteConcernError CreateWriteConcernError(int code, string codeName, string message,
                BsonDocument details, IEnumerable<string> errorLabels);
        }
    }
}
