using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;
using RabbitMQ.Client.Exceptions;
using VirtoCommerce.BackgroundJobs.Core;
using VirtoCommerce.BackgroundJobs.Core.Cancellation;
using VirtoCommerce.BackgroundJobs.Core.Models;
using VirtoCommerce.Platform.Core.Jobs;

namespace VirtoCommerce.BackgroundJobs.RabbitMQ;

/// <summary>
/// RabbitMQ implementation of <see cref="IJobEngine"/>. Publishes the serialized <see cref="JobEnvelope"/> to a
/// durable queue via the default exchange; the in-process <see cref="RabbitMqJobConsumer"/> drains it and runs the
/// handler through <see cref="IJobDispatcher"/>.
/// <para>
/// Publishing reuses a single long-lived channel with publisher confirmations enabled (so each publish completes
/// only after the broker accepts it). The channel is not thread-safe, so publishes are serialized by a semaphore;
/// it is re-created transparently if it drops.
/// </para>
/// <para>
/// RabbitMQ has no native job store, so <see cref="GetStatus"/> is best-effort and returns <c>null</c> (unknown).
/// Cancellation cannot recall a published message, so it is <b>cooperative</b>: <see cref="Delete"/> records a request
/// in the shared <see cref="IJobCancellationStore"/>, and <see cref="RabbitMqJobConsumer"/> discards the message if it
/// has not started or trips the running handler's <see cref="CancellationToken"/> if it has.
/// </para>
/// </summary>
public sealed class RabbitMqJobEngine : IJobEngine, IAsyncDisposable
{
    public const string ProviderNameValue = BackgroundJobsProviders.RabbitMq;

    private static readonly TimeSpan _publishTimeout = TimeSpan.FromSeconds(30);

    private readonly ILogger<RabbitMqJobEngine> _logger;
    private readonly IJobCancellationStore _cancellationStore;
    private readonly RabbitMqPublishChannel _publishChannel;

    // Both belong to the channel the queues were declared on; touched only inside RunAsync.
    private readonly HashSet<string> _declaredQueues = new(StringComparer.Ordinal);
    private IChannel? _declaredOn;

    public RabbitMqJobEngine(
        IRabbitMqConnectionProvider connectionProvider,
        ILogger<RabbitMqJobEngine> logger,
        IJobCancellationStore cancellationStore)
    {
        _logger = logger;
        _cancellationStore = cancellationStore;
        _publishChannel = new RabbitMqPublishChannel(connectionProvider, logger, _publishTimeout);
    }

    public string ProviderName => ProviderNameValue;

    public async Task<string> Enqueue(JobEnvelope envelope, EnqueueOptions options, CancellationToken cancellationToken = default)
    {
        // Enqueue is atomic: cancellation is honored only BEFORE the publish starts (nothing is submitted yet). Once
        // publishing begins the caller's token no longer applies.
        cancellationToken.ThrowIfCancellationRequested();

        var message = CreateMessage(envelope);
        var jobId = message.Properties.MessageId!;

        await PublishAsync([message]);

        _logger.LogInformation("Published job {JobId} ({JobType}) to RabbitMQ queue '{Queue}' (broker confirmed)", jobId, envelope.JobType, message.Queue);

        return jobId;
    }

    /// <summary>
    /// Bulk publish under a single channel-lock acquisition: publish the largest message and await its confirmation,
    /// then issue the rest and await their confirmations together, so the confirms pipeline instead of paying one full
    /// round-trip per message (the dominant cost of looping <see cref="Enqueue"/>). Atomic w.r.t. the caller's token,
    /// like <see cref="Enqueue"/>.
    /// </summary>
    public async Task<IReadOnlyList<string>> EnqueueBatch(IReadOnlyCollection<JobEnvelope> envelopes, EnqueueOptions options, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (envelopes.Count == 0)
        {
            return [];
        }

        var messages = envelopes.Select(CreateMessage).ToList();

        await PublishAsync(messages);

        _logger.LogInformation("Batch-published {Count} jobs to RabbitMQ (broker confirmed)", messages.Count);
        return messages.Select(x => x.Properties.MessageId!).ToList();
    }

    private static Message CreateMessage(JobEnvelope envelope)
    {
        var queue = string.IsNullOrEmpty(envelope.Queue) ? "default" : envelope.Queue!;
        var (properties, body) = RabbitMqPublishing.CreateJobMessage(envelope, Guid.NewGuid().ToString("N"));

        return new Message(queue, properties, body);
    }

    private Task PublishAsync(IReadOnlyList<Message> messages)
    {
        return _publishChannel.RunAsync(async (channel, token) =>
        {
            if (channel != _declaredOn)
            {
                _declaredQueues.Clear();
                _declaredOn = channel;
            }

            foreach (var queue in messages.Select(x => x.Queue))
            {
                if (!_declaredQueues.Contains(queue))
                {
                    await channel.QueueDeclareAsync(
                        queue: queue,
                        durable: true,
                        exclusive: false,
                        autoDelete: false,
                        arguments: null,
                        cancellationToken: token);
                    _declaredQueues.Add(queue);
                }
            }

            // The broker has one size limit: once the largest message passes the others pass too, and when it is
            // refused nothing of the batch has been sent.
            var largest = messages.MaxBy(x => x.Body.Length)!;
            try
            {
                await channel.PublishToQueueAsync(largest.Queue, largest.Properties, largest.Body, token);
                await Task.WhenAll(messages.Where(x => x != largest)
                    .Select(x => channel.PublishToQueueAsync(x.Queue, x.Properties, x.Body, token)));
            }
            catch (PublishException ex) when (ex.IsReturn)
            {
                // The queue is gone: declare the queues again on the next publish.
                _declaredOn = null;
                throw;
            }
        });
    }

    /// <summary>
    /// RabbitMQ keeps no job ledger, so once a message is published its lifecycle is not queryable by id — every job
    /// is effectively unknown. Returns <c>null</c> (the <see cref="IJobEngine"/> "unknown/expired" signal) so callers
    /// treat it like any unknown job; the monitoring API maps that to a completed result so pollers stop rather than
    /// waiting forever on a status this engine can never report. Observe a job's real progress over SignalR instead.
    /// </summary>
    public Task<Job?> GetStatus(string jobId, CancellationToken cancellationToken = default)
    {
        return Task.FromResult<Job?>(null);
    }

    /// <summary>
    /// RabbitMQ cannot recall a published message, so cancellation is cooperative: record the request in the shared
    /// <see cref="IJobCancellationStore"/>. The consumer discards the message if it has not started, or trips the
    /// running handler's <see cref="CancellationToken"/> if it has. Always returns <c>true</c> (request accepted).
    /// </summary>
    public async Task<bool> Delete(string jobId, CancellationToken cancellationToken = default)
    {
        await _cancellationStore.RequestCancel(jobId, cancellationToken);
        return true;
    }

    public bool SupportsCancellation => true;

    public ValueTask DisposeAsync()
    {
        return _publishChannel.DisposeAsync();
    }

    private sealed record Message(string Queue, BasicProperties Properties, byte[] Body);
}
