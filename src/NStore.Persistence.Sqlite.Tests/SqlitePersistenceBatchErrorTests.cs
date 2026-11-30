using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.Sqlite;
using NStore.Core.Logging;
using NStore.Core.Persistence;
using Xunit;

namespace NStore.Persistence.Sqlite.Tests
{
    public sealed class SqlitePersistenceBatchErrorTests : IDisposable
    {
        private sealed class TestPayload
        {
            public string Name { get; set; }
            public int Value { get; set; }
        }

        private readonly string _dbPath;
        private readonly string _connectionString;
        private readonly string _tableName;
        private readonly SqlitePersistence _persistence;

        public SqlitePersistenceBatchErrorTests()
        {
            var id = Guid.NewGuid().ToString("N");
            _dbPath = Path.Combine(Path.GetTempPath(), $"nstore_sqlite_batch_{id}.db");
            _connectionString = $"Data Source={_dbPath}";
            _tableName = $"streams_{id}";

            var options = new SqlitePersistenceOptions(NStoreNullLoggerFactory.Instance)
            {
                ConnectionString = _connectionString,
                StreamsTableName = _tableName,
                Serializer = new JsonSqliteSerializer()
            };

            _persistence = new SqlitePersistence(options);
            _persistence.InitAsync(CancellationToken.None).GetAwaiter().GetResult();
        }

        public void Dispose()
        {
            _persistence.Dispose();
            SqliteConnection.ClearAllPools();
            if (File.Exists(_dbPath))
            {
                File.Delete(_dbPath);
            }
        }

        [Fact]
        public async Task append_batch_rethrows_non_duplicate_sqlite_exception_and_rolls_back()
        {
            using (var connection = new SqliteConnection(_connectionString))
            {
                await connection.OpenAsync();
                using (var command = connection.CreateCommand())
                {
                    command.CommandText =
                        $@"CREATE TRIGGER trg_fail_insert_{_tableName}
                           BEFORE INSERT ON {_tableName}
                           WHEN NEW.PartitionId = 'fail-partition'
                           BEGIN
                               SELECT RAISE(ABORT, 'simulated failure');
                           END;";
                    await command.ExecuteNonQueryAsync();
                }
            }

            var jobs = new[]
            {
                new WriteJob("ok-partition", 1, "first", "op-1"),
                new WriteJob("fail-partition", 1, "second", "op-2")
            };

            var ex = await Assert.ThrowsAsync<SqliteException>(
                () => _persistence.AppendBatchAsync(jobs, CancellationToken.None));

            Assert.Contains("simulated failure", ex.Message);
            Assert.NotEqual(WriteJob.WriteResult.Committed, jobs[0].Result);
            Assert.NotEqual(WriteJob.WriteResult.Committed, jobs[1].Result);

            var committedFirst = await _persistence.ReadSingleBackwardAsync("ok-partition", 1, CancellationToken.None);
            Assert.Null(committedFirst);
        }

        [Fact]
        public async Task append_batch_preserves_unserialized_payload_on_chunk()
        {
            var payload = new TestPayload { Name = "item", Value = 42 };
            var jobs = new[]
            {
                new WriteJob("payload-partition", 1, payload, "op-payload")
            };

            await _persistence.AppendBatchAsync(jobs, CancellationToken.None);

            Assert.Equal(WriteJob.WriteResult.Committed, jobs[0].Result);
            Assert.NotNull(jobs[0].Chunk);
            Assert.True(jobs[0].Chunk.Position > 0);
            Assert.False(jobs[0].Chunk.Payload is byte[]);
            Assert.Same(payload, jobs[0].Chunk.Payload);
        }

        [Fact]
        public async Task append_batch_throws_on_negative_index()
        {
            var jobs = new[]
            {
                new WriteJob("neg-partition", -1, "invalid", "op-neg")
            };

            await Assert.ThrowsAsync<InvalidStreamIndexException>(
                () => _persistence.AppendBatchAsync(jobs, CancellationToken.None));
        }

        [Fact]
        public async Task append_batch_still_marks_duplicate_index_and_duplicate_operation()
        {
            var jobs = new[]
            {
                new WriteJob("dup-partition", 1, "first", "op-1"),
                new WriteJob("dup-partition", 1, "duplicate-index", "op-2"),
                new WriteJob("dup-partition", 2, "second", "op-dup"),
                new WriteJob("dup-partition", 3, "duplicate-op", "op-dup")
            };

            await _persistence.AppendBatchAsync(jobs, CancellationToken.None);

            Assert.Equal(WriteJob.WriteResult.Committed, jobs[0].Result);
            Assert.Equal(WriteJob.WriteResult.DuplicatedIndex, jobs[1].Result);
            Assert.Equal(WriteJob.WriteResult.Committed, jobs[2].Result);
            Assert.Equal(WriteJob.WriteResult.DuplicatedOperation, jobs[3].Result);
        }
    }
}
