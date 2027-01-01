using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using NStore.Core.Persistence;
using Xunit;
using Xunit.Abstractions;

namespace NStore.Persistence.Mongo.Tests
{
    // ReSharper disable once InconsistentNaming
    public partial class mongodb_parallel_extension_batch_insert_performance_tests : MongoBatchInsertPerformanceTestBase
    {
        public mongodb_parallel_extension_batch_insert_performance_tests(ITestOutputHelper output) : base(output)
        {
        }

        [Fact(Timeout = PerformanceTestTimeoutMilliseconds)]
        [Trait("Category", "Performance")]
        public async Task should_measure_parallel_extension_batch_insert_performance_degradation()
        {
            using var testTimeoutCts = new CancellationTokenSource(PerformanceTestTimeout);
            var testTimeoutToken = testTimeoutCts.Token;

            var perfSettings = ReadPerformanceSettings();
            if (TrySkipWhenPerfDisabled(perfSettings))
            {
                return;
            }

            var partitionCount = perfSettings.PartitionCount;
            var warmupBatches = perfSettings.WarmupBatches;
            var configuredProgressEveryBatches = perfSettings.ProgressEveryBatches > 0 ? (int?)perfSettings.ProgressEveryBatches : null;
            var scenarios = LoadScenarios(perfSettings, partitionCount);

            foreach (var scenario in scenarios)
            {
                ValidateJobCounts(scenario, warmupBatches, perfSettings.ParallelBatchSize, perfSettings.MaxJobsPerExtensionCall);
            }

            var suiteLogFile = ResolveSuiteLogFilePath(
                perfSettings.SuiteLogFile,
                "extension-method");
            var suiteDirectory = Path.GetDirectoryName(suiteLogFile);
            if (!string.IsNullOrWhiteSpace(suiteDirectory))
            {
                Directory.CreateDirectory(suiteDirectory);
            }

            var mongoTargetUrl = ResolveSanitizedMongoTargetUrl();
            WriteSuiteStart(mongoTargetUrl, suiteLogFile, scenarios.Count, partitionCount, warmupBatches);

            await using var suiteWriter = await PerfCsvWriter.CreateSuiteAsync(
                    suiteLogFile,
                    mongoTargetUrl,
                    "extension-method",
                    scenarios.Count,
                    partitionCount,
                    warmupBatches,
                    configuredProgressEveryBatches)
                .ConfigureAwait(false);

            var runResults = new List<PerfRunResult>(scenarios.Count);
            for (var scenarioIndex = 0; scenarioIndex < scenarios.Count; scenarioIndex++)
            {
                var persistence = Create(true);
                if (!(persistence is IEnhancedPersistence batcher))
                {
                    throw new InvalidOperationException("Persistence does not expose AppendBatchAsync.");
                }

                var scenario = scenarios[scenarioIndex];
                var scenarioLogFile = ResolveScenarioLogFilePath(suiteLogFile, scenario, scenarioIndex + 1);
                var result = await RunExtensionScenarioAsync(
                    batcher,
                    scenario,
                    partitionCount,
                    warmupBatches,
                    perfSettings.MaxJobsPerExtensionCall,
                    configuredProgressEveryBatches,
                    mongoTargetUrl,
                    scenarioLogFile,
                    perfSettings,
                    testTimeoutToken).ConfigureAwait(false);

                runResults.Add(result);
                var suiteLine = await suiteWriter.WriteSuiteResultAsync(result).ConfigureAwait(false);

                Output.WriteLine(suiteLine);

                if (scenarioIndex + 1 < scenarios.Count)
                {
                    var cooldownMessage =
                        $"Mongo batch benchmark cooldown: waiting {InterScenarioDelaySeconds}s before next scenario to reduce server oplog pressure.";
                    Output.WriteLine(cooldownMessage);
                    await Task.Delay(TimeSpan.FromSeconds(InterScenarioDelaySeconds), testTimeoutToken).ConfigureAwait(false);
                }
            }

            var summaryLine = await suiteWriter.WriteSuiteSummaryAsync(runResults).ConfigureAwait(false);

            Output.WriteLine(summaryLine);
        }

        private static (int BatchSize, long WarmupJobs) ValidateJobCounts(
            PerfTestConfiguration scenario, int warmupBatches, int batchOverride, int maxJobsPerCall)
        {
            var batchSize = batchOverride > 0 ? batchOverride : scenario.BatchSize;
            var warmupJobsCount = (long)warmupBatches * batchSize;
            if (maxJobsPerCall <= 0)
            {
                throw new ArgumentOutOfRangeException(nameof(maxJobsPerCall), maxJobsPerCall, "MaxJobsPerExtensionCall must be positive.");
            }

            void CheckJobCount(long count, string phase)
            {
                if (count > maxJobsPerCall)
                {
                    throw new ArgumentOutOfRangeException(nameof(maxJobsPerCall), count,
                        $"Scenario '{scenario.Name}' requires {count} jobs for {phase}; MaxJobsPerExtensionCall is {maxJobsPerCall}.");
                }
            }

            // Validate both allocations before preparing payloads or executing the warm-up.
            CheckJobCount(scenario.TotalChunks, "the measured call");
            CheckJobCount(warmupJobsCount, "warm-up");

            return (batchSize, warmupJobsCount);
        }

        private async Task<PerfRunResult> RunExtensionScenarioAsync(
            IEnhancedPersistence batcher,
            PerfTestConfiguration scenario,
            int partitionCount,
            int warmupBatches,
            int maxJobsPerCall,
            int? configuredProgressEveryBatches,
            string mongoTargetUrl,
            string logFile,
            MongoBatchInsertPerfSettings perfSettings,
            CancellationToken testCancellationToken)
        {
            var (batchSize, warmupJobsCount) = ValidateJobCounts(scenario, warmupBatches, perfSettings.ParallelBatchSize, maxJobsPerCall);
            var totalBatches = (scenario.TotalChunks + batchSize - 1) / batchSize;
            var effectiveWriterCount = perfSettings.ParallelWriters > 0
                ? perfSettings.ParallelWriters
                : ResolveEffectiveWriterCount(scenario.Writers, CalculateTotalBatches(scenario), partitionCount);
            var resolvedParallelOptions = new ParallelBatchAppendOptions(batchSize, effectiveWriterCount);
            var progressEveryBatches = ResolveProgressEveryBatches(configuredProgressEveryBatches, totalBatches);
            var representativePayloadSizeBytes = EstimatePayloadSizeBytes(
                CreateComplexPayload(1, "perf-stream-0000", 1));
            var appendModeLabel =
                $"extension-method(batch_size={resolvedParallelOptions.BatchSize},max_writers={resolvedParallelOptions.MaxWriters})";

            await using var writer = await PerfCsvWriter.CreateScenarioAsync(
                    logFile,
                    mongoTargetUrl,
                    appendModeLabel,
                    scenario,
                    effectiveWriterCount,
                    partitionCount,
                    totalBatches,
                    warmupBatches,
                    progressEveryBatches)
                .ConfigureAwait(false);
            WriteScenarioStart(
                scenario,
                appendModeLabel,
                effectiveWriterCount,
                partitionCount,
                totalBatches,
                warmupBatches,
                progressEveryBatches,
                mongoTargetUrl,
                logFile);

            var singleWriterState = new WriterPartitionState(0, partitionCount);
            if (warmupJobsCount > 0)
            {
                var warmupJobs = CreateJobs(0, (int)warmupJobsCount, singleWriterState);

                await batcher.AppendBatchAsync(warmupJobs, resolvedParallelOptions, testCancellationToken).ConfigureAwait(false);
                Assert.All(warmupJobs, job => Assert.Equal(WriteJob.WriteResult.Committed, job.Result));
            }

            var totalStopwatch = Stopwatch.StartNew();
            var jobs = CreateJobs(warmupJobsCount, (int)scenario.TotalChunks, singleWriterState);
            var callStopwatch = Stopwatch.StartNew();
            await batcher.AppendBatchAsync(jobs, resolvedParallelOptions, testCancellationToken).ConfigureAwait(false);
            callStopwatch.Stop();
            Assert.All(jobs, job => Assert.Equal(WriteJob.WriteResult.Committed, job.Result));

            // One call supplies the only sample and is its own baseline in the shared CSV format.
            const double baseline = 1;
            var callMs = callStopwatch.Elapsed.TotalMilliseconds;
            var elapsed = totalStopwatch.Elapsed.TotalSeconds;
            var line = await writer.WriteScenarioProgressAsync(
                completedBatches: 1, insertedTotal: jobs.Length, scenario: scenario,
                progressPct: 100, windowBatchCount: 1,
                windowAvgBatchMs: callMs, windowP95BatchMs: callMs,
                windowThroughput: jobs.Length / Math.Max(elapsed, double.Epsilon),
                elapsedTotalSeconds: elapsed, degradation: baseline,
                lastPosition: warmupJobsCount + jobs.Length).ConfigureAwait(false);
            Output.WriteLine(line);
            totalStopwatch.Stop();

            var result = new PerfRunResult
            {
                ScenarioName = scenario.Name,
                BatchSize = scenario.BatchSize,
                WriterCount = scenario.Writers,
                EffectiveWriterCount = effectiveWriterCount,
                TotalChunks = scenario.TotalChunks,
                PartitionCount = partitionCount,
                TotalBatches = totalBatches,
                TotalElapsedSeconds = totalStopwatch.Elapsed.TotalSeconds,
                OverallThroughputItemsPerSecond = scenario.TotalChunks / Math.Max(totalStopwatch.Elapsed.TotalSeconds, double.Epsilon),
                AppendCallElapsedSeconds = callStopwatch.Elapsed.TotalSeconds,
                MedianSingleBatchMs = callMs,
                RepresentativePayloadSizeBytes = representativePayloadSizeBytes,
                LastDegradation = baseline,
                WorstDegradation = baseline,
                ScenarioLogFile = logFile
            };
            var summaryLine = await writer.WriteScenarioSummaryAsync(
                scenario, result.TotalElapsedSeconds, callMs, representativePayloadSizeBytes,
                result.LastDegradation, result.WorstDegradation, result)
                .ConfigureAwait(false);
            Output.WriteLine(summaryLine);
            Output.WriteLine($"Mongo batch scenario log: {logFile}");
            return result;
        }
    }
}
