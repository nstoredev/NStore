#if NET6_0_OR_GREATER
// this is an utility only for older version of .NET
#else
using System;
using System.Collections.Generic;
using System.Runtime.ExceptionServices;
using System.Threading;
using System.Threading.Tasks;

namespace NStore.Core
{
    public static class AsyncParallelExtensions
    {
        public static Task ForEachAsync<T>(
            this IEnumerable<T> source,
            int maxDegreeOfParallelism,
            Func<T, CancellationToken, Task> body,
            CancellationToken cancellationToken = default)
        {
            if (source == null) throw new ArgumentNullException(nameof(source));
            if (body == null) throw new ArgumentNullException(nameof(body));
            if (maxDegreeOfParallelism <= 0)
                throw new ArgumentOutOfRangeException(nameof(maxDegreeOfParallelism));

            return ForEachAsyncCore(source, maxDegreeOfParallelism, body, cancellationToken);
        }

        private static async Task ForEachAsyncCore<T>(
            IEnumerable<T> source,
            int maxDegreeOfParallelism,
            Func<T, CancellationToken, Task> body,
            CancellationToken cancellationToken)
        {
            using var cts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            using var throttler = new SemaphoreSlim(maxDegreeOfParallelism);
            var tasks = new List<Task>();
            Exception firstException = null;

            void CancelOnFailure(Exception error)
            {
                if (Interlocked.CompareExchange(ref firstException, error, null) != null)
                    return;

                try
                {
                    cts.Cancel();
                }
                catch (AggregateException)
                {
                    // A cancellation callback must not mask the failure that stopped the workers.
                }
            }

            try
            {
                foreach (var item in source)
                {
                    await throttler.WaitAsync(cts.Token).ConfigureAwait(false);

                    // If a previous task has failed, stop scheduling new work
                    if (Volatile.Read(ref firstException) != null)
                    {
                        break;
                    }

                    tasks.Add(Task.Run(async () =>
                    {
                        try
                        {
                            await body(item, cts.Token).ConfigureAwait(false);
                        }
                        catch (Exception ex)
                        {
                            CancelOnFailure(ex);
                            throw;
                        }
                        finally
                        {
                            throttler.Release();
                        }
                    }, cts.Token));
                }
            }
            catch (OperationCanceledException) when (cts.IsCancellationRequested)
            {
                // A failed writer or the caller stopped scheduling.
            }
            catch (Exception ex)
            {
                // Enumeration can fail while workers are waiting for cancellation.
                CancelOnFailure(ex);
            }
            finally
            {
                // Drain accepted work before disposing the semaphore, even if enumeration failed.
                try
                {
                    await Task.WhenAll(tasks).ConfigureAwait(false);
                }
                catch (Exception) when (firstException != null || cancellationToken.IsCancellationRequested)
                {
                    // WhenAll may surface a sibling failure instead of the original one.
                }
            }

            cancellationToken.ThrowIfCancellationRequested();
            if (firstException != null)
            {
                ExceptionDispatchInfo.Capture(firstException).Throw();
            }
        }
    }
}
#endif
