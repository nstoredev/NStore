using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading.Tasks;
using MongoDB.Bson;
using MongoDB.Driver;
using MongoDB.Driver.Core.Events;
using NStore.Core.Logging;
using NStore.Core.Persistence;
using NStore.Persistence.Tests;
using Xunit;

namespace NStore.Persistence.Mongo.Tests;

public class PollingDeserializationTests : BasePersistenceTest
{
    private sealed class ErrorLogger : INStoreLoggerFactory, INStoreLogger
    {
        public int Count { get; private set; }
        public INStoreLogger CreateLogger(string categoryName) => this;
        public void LogError(string message, params object[] args) => Count++;
        public bool IsDebugEnabled => false;
        public bool IsInformationEnabled => false;
        public bool IsWarningEnabled => false;
        public void LogDebug(string message, params object[] args) { }
        public void LogInformation(string message, params object[] args) { }
        public void LogWarning(string message, params object[] args) { }
        public IDisposable BeginScope<TState>(TState state) => NStoreNullLogger.Instance.BeginScope(state);
    }

    private readonly ErrorLogger _errorLog = new();
    private MongoPersistenceOptions _mongoOptions;
    private sealed class PayloadSerializer : IMongoPayloadSerializer
    {
        public bool RejectReads { get; set; }

        public object Serialize(object payload) => payload;

        public object Deserialize(object payload) =>
            RejectReads ? throw new FormatException("Invalid test payload") : payload;
    }

    private PayloadSerializer _serializer;
    private readonly ConcurrentQueue<int> _findLimits = new();

    protected override IMongoPersistence CreatePersistence(MongoPersistenceOptions options)
    {
        _mongoOptions = options;
        _serializer = new PayloadSerializer();
        options.LoggerFactory = _errorLog;
        options.MongoPayloadSerializer = _serializer;
        options.CursorBatchSize = 2;
        options.CustomizePartitionClientSettings = settings => settings.ClusterConfigurator = cluster =>
            cluster.Subscribe<CommandStartedEvent>(command =>
            {
                if (command.CommandName == "find")
                    _findLimits.Enqueue(command.Command.GetValue("limit", 0).ToInt32());
            });
        return new MongoPersistence<MongoChunk>(options);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task unreadable_chunk_reports_its_global_position(bool invalidBsonPayload, bool pollFromBeginning)
    {
        var previous = await Store.AppendAsync("previous", 1, "ok");
        var unreadable = await Store.AppendAsync("unreadable", 1, "payload");
        Assert.True(unreadable.Position > unreadable.Index);

        if (invalidBsonPayload)
        {
            await SetUnknownPayloadType(unreadable.Position);
        }
        else
        {
            _serializer.RejectReads = true;
        }

        var deliveries = new List<long>();
        var subscription = new LambdaSubscription(chunk =>
        {
            deliveries.Add(chunk.Position);
            return Subscription.Continue;
        });
        var poller = new PollingClient(Store, pollFromBeginning ? 0 : previous.Position, subscription, LoggerFactory);

        _findLimits.Clear();
        await poller.Poll();

        Assert.True(subscription.Failed);
        Assert.IsType<FormatException>(subscription.LastError);
        Assert.Equal(pollFromBeginning ? new[] { previous.Position } : Array.Empty<long>(), deliveries);
        Assert.Equal(previous.Position, poller.Position);
        Assert.Equal(unreadable.Position, subscription.FailedPosition);
        Assert.Equal(invalidBsonPayload ? 2 : 1, _findLimits.Count);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task recovery_after_a_completed_batch_respects_position_limit_and_stop(bool stopBeforeError)
    {
        for (int i = 1; i <= 5; i++)
            await Store.AppendAsync("stream", i, "payload");
        await SetUnknownPayloadType(4);
        var deliveries = new List<long>();
        var subscription = new LambdaSubscription(chunk =>
        {
            deliveries.Add(chunk.Position);
            return stopBeforeError && chunk.Position == 3 ? Subscription.Stop : Subscription.Continue;
        });
        long? stoppedAt = null;
        subscription.OnStop = position =>
        {
            stoppedAt = position;
            return Task.CompletedTask;
        };

        _findLimits.Clear();
        await Store.ReadAllAsync(1, subscription, 4);

        Assert.Equal(new long[] { 1, 2, 3 }, deliveries);
        Assert.Equal(new[] { 4, 2 }, _findLimits.ToArray());
        Assert.Equal(!stopBeforeError, subscription.Failed);
        if (stopBeforeError)
            Assert.Equal(3L, stoppedAt);
        else
        {
            Assert.Null(stoppedAt);
            Assert.Equal(4L, subscription.FailedPosition);
            Assert.IsType<FormatException>(subscription.LastError);
        }
    }

    [Fact]
    public async Task consumer_format_error_does_not_retry_the_query()
    {
        var chunk = await Store.AppendAsync("stream", 1, "payload");
        var failure = new FormatException("Consumer rejected payload");
        var subscription = new LambdaSubscription(_ => throw failure);
        _findLimits.Clear();

        await Store.ReadAllAsync(chunk.Position, subscription, 1);

        Assert.Single(_findLimits);
        Assert.Same(failure, subscription.LastError);
        Assert.Equal(chunk.Position, subscription.FailedPosition);
    }

    [Fact]
    public async Task repeated_polls_report_every_failure_but_log_once_per_poller()
    {
        var good = await Store.AppendAsync("stream", 1, "good");
        var bad = await Store.AppendAsync("stream", 2, "bad");
        await SetUnknownPayloadType(bad.Position);

        var errors = new List<(long Position, Exception Error)>();
        var deliveries = new List<long>();
        var subscription = new LambdaSubscription(chunk =>
        {
            deliveries.Add(chunk.Position);
            return Subscription.Continue;
        })
        {
            OnError = (position, error) =>
            {
                errors.Add((position, error));
                return Task.CompletedTask;
            }
        };
        var poller = new PollingClient(Store, 0, subscription, LoggerFactory);

        for (int attempt = 0; attempt < 5; attempt++)
            await poller.Poll();

        Assert.Equal(1, _errorLog.Count);
        Assert.Equal(5, errors.Count);
        Assert.All(errors, reported =>
        {
            Assert.Equal(bad.Position, reported.Position);
            Assert.IsType<FormatException>(reported.Error);
        });
        Assert.True(subscription.Failed);
        Assert.Equal(good.Position, poller.Position);
        Assert.Equal(new[] { good.Position }, deliveries);

        var otherPoller = new PollingClient(Store, good.Position, EmptySubscription, LoggerFactory);
        await otherPoller.Poll();
        Assert.Equal(2, _errorLog.Count);

        var chunks = GetCollection<MongoChunk>();
        var documents = chunks.Database.GetCollection<BsonDocument>(chunks.CollectionNamespace.CollectionName);
        await documents.UpdateOneAsync(Builders<BsonDocument>.Filter.Eq("_id", bad.Position),
            Builders<BsonDocument>.Update.Set("Payload", "repaired"));
        await poller.Poll();

        Assert.False(subscription.Failed);
        Assert.Equal(bad.Position, poller.Position);
        Assert.Equal(new[] { good.Position, bad.Position }, deliveries);
        Assert.Equal(5, errors.Count);
        Assert.Equal(2, _errorLog.Count);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(30)]
    public async Task same_failure_can_be_logged_again_after_the_configured_interval(int milliseconds)
    {
        _mongoOptions.RepeatedGlobalReadErrorLogInterval = TimeSpan.FromMilliseconds(milliseconds);
        var chunk = await Store.AppendAsync("stream", 1, "payload");
        _serializer.RejectReads = true;
        var subscription = EmptySubscription;

        await Store.ReadAllAsync(chunk.Position, subscription, 1);
        await Task.Delay(TimeSpan.FromMilliseconds(milliseconds));
        await Store.ReadAllAsync(chunk.Position, subscription, 1);

        Assert.Equal(2, _errorLog.Count);
    }

    [Fact]
    public async Task a_changed_failure_or_a_recurrence_after_recovery_is_logged_immediately()
    {
        var first = await Store.AppendAsync("stream", 1, "first");
        var second = await Store.AppendAsync("stream", 2, "second");
        Exception failure = new FormatException("invalid");
        var subscription = new LambdaSubscription(_ =>
            failure == null ? Subscription.Continue : throw failure);

        await Store.ReadAllAsync(first.Position, subscription, 1);
        await Store.ReadAllAsync(second.Position, subscription, 1);
        Assert.Equal(2, _errorLog.Count);

        failure = new InvalidOperationException("invalid");
        await Store.ReadAllAsync(second.Position, subscription, 1);
        Assert.Equal(3, _errorLog.Count);

        failure = new InvalidOperationException("unavailable");
        await Store.ReadAllAsync(second.Position, subscription, 1);
        Assert.Equal(4, _errorLog.Count);

        failure = null;
        await Store.ReadAllAsync(second.Position, subscription, 1);
        failure = new InvalidOperationException("unavailable");
        await Store.ReadAllAsync(second.Position, subscription, 1);
        Assert.Equal(5, _errorLog.Count);
    }

    private async Task SetUnknownPayloadType(long position)
    {
        var chunks = GetCollection<MongoChunk>();
        var documents = chunks.Database.GetCollection<BsonDocument>(chunks.CollectionNamespace.CollectionName);
        var result = await documents.UpdateOneAsync(
            Builders<BsonDocument>.Filter.Eq("_id", position),
            Builders<BsonDocument>.Update.Set("Payload", new BsonDocument("_t", "UnknownTestPayloadType")));
        Assert.Equal(1L, result.ModifiedCount);
    }
}
