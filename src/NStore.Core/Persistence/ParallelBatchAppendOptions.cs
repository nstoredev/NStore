using System;

namespace NStore.Core.Persistence;

/// <summary>Immutable limits for splitting and appending a batch of write jobs.</summary>
public sealed record ParallelBatchAppendOptions
{
    /// <summary>Creates limits for a parallel batch append.</summary>
    /// <param name="batchSize">Maximum number of jobs per batch. Defaults to 1000.</param>
    /// <param name="maxWriters">Maximum number of concurrent writers. Defaults to 4.</param>
    /// <exception cref="ArgumentOutOfRangeException">Either limit is zero or negative.</exception>
    public ParallelBatchAppendOptions(int batchSize = 1000, int maxWriters = 4)
    {
        if (batchSize <= 0)
            throw new ArgumentOutOfRangeException(nameof(batchSize), batchSize, "Batch size must be greater than zero.");
        if (maxWriters <= 0)
            throw new ArgumentOutOfRangeException(nameof(maxWriters), maxWriters, "Writer count must be greater than zero.");

        BatchSize = batchSize;
        MaxWriters = maxWriters;
    }

    /// <summary>Maximum number of jobs per batch.</summary>
    public int BatchSize { get; }

    /// <summary>Maximum number of concurrent writers.</summary>
    public int MaxWriters { get; }
}
