using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using VirtoCommerce.Platform.Core.Jobs;

namespace VirtoCommerce.BackgroundJobs;

/// <summary>
/// Bulk producer facade: submit many jobs for one handler in a single call. Complements the single-job
/// <see cref="IBackgroundJob"/> for bulk producers (imports, re-index fan-out) so the active engine can publish
/// efficiently in one shot (e.g. RabbitMQ pipelines publisher confirmations under one channel lock) instead of
/// paying a round-trip per job. Bulk enqueue does not create per-job progress notifications.
/// </summary>
public interface IBulkBackgroundJob
{
    /// <summary>Enqueue one job per payload, all handled by <typeparamref name="THandler"/>. Returns the engine job
    /// ids in payload order.</summary>
    /// <exception cref="JobPayloadTooLargeException">The engine's broker refused one of the messages for its size. With
    /// RabbitMQ no job of the batch was enqueued; an engine without a bulk publish may have enqueued the earlier ones.</exception>
    /// <exception cref="Exception">Any other failure: some of the jobs may have been enqueued, so a retry can enqueue them
    /// twice.</exception>
    Task<IReadOnlyList<string>> EnqueueBatch<THandler>(
        IReadOnlyCollection<object> payloads,
        EnqueueOptions? options = null,
        CancellationToken cancellationToken = default)
        where THandler : class;
}
