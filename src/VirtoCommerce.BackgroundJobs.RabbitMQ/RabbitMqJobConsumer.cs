using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Newtonsoft.Json;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using VirtoCommerce.BackgroundJobs;
using VirtoCommerce.BackgroundJobs.Core;
using VirtoCommerce.BackgroundJobs.Core.Cancellation;
using VirtoCommerce.BackgroundJobs.Core.Models;
using VirtoCommerce.Platform.Core.Common;
using VirtoCommerce.Platform.Core.PushNotifications;

namespace VirtoCommerce.BackgroundJobs.RabbitMQ;

/// <summary>
/// In-process RabbitMQ consumer. Runs only when the active provider is RabbitMQ and the instance <c>Mode</c> is
/// Worker/Both. Drains the configured queues, rebuilds the execution context (progress) from each
/// <see cref="JobEnvelope"/> and runs the shared <see cref="IJobDispatcher"/>. Messages are acknowledged on success;
/// on failure they are retried by re-publishing with an incremented attempt up to
/// <see cref="BackgroundJobsOptions.MaxRetryAttempts"/>, then dead-lettered or dropped. The original is acked once
/// that copy is published, and returned to its queue after a pause when it could not be.
/// </summary>
public sealed class RabbitMqJobConsumer : BackgroundService
{
    private static readonly TimeSpan _reconnectDelay = TimeSpan.FromSeconds(5);
    private static readonly TimeSpan _healthCheckInterval = TimeSpan.FromSeconds(5);

    // How often a running job's watch loop polls the shared store for a cancellation request — a balance of
    // cancellation latency against store (Redis) load per in-flight job.
    private static readonly TimeSpan _cancelPollInterval = TimeSpan.FromSeconds(3);

    // A header larger than the frame size closes the whole connection.
    private const int _maxDeathReasonLength = 4096;

    private readonly IRabbitMqConnectionProvider _connectionProvider;
    private readonly IJobDispatcher _dispatcher;
    private readonly IPushNotificationManager _pushNotificationManager;
    private readonly IJobCancellationStore _cancellationStore;
    private readonly RabbitMqOptions _rabbitMqOptions;
    private readonly BackgroundJobsOptions _jobsOptions;
    private readonly ILogger<RabbitMqJobConsumer> _logger;

    // IChannel is not thread-safe; serialize delivery-channel writes (ack/nack) so deliveries dispatched
    // concurrently (PrefetchCount > 1) don't use the channel at the same time.
    private readonly SemaphoreSlim _channelLock = new(1, 1);

    // The retry / dead-letter copies go through a channel of their own: a refused publish closes its channel, and on the
    // delivery channel that would return every unacked delivery to the queue.
    private readonly SemaphoreSlim _publishLock = new(1, 1);

    // Publisher confirms make BasicPublishAsync await broker durability before we ack the original delivery —
    // otherwise a connection/channel drop between the republish and the ack silently loses the retry/DLQ copy.
    private static readonly CreateChannelOptions _publishChannelOptions = new(
        publisherConfirmationsEnabled: true,
        publisherConfirmationTrackingEnabled: true);

    // IMPORTANT: consumerDispatchConcurrency must be set explicitly here. The CreateChannelOptions constructor defaults
    // it to 1 (NOT null), and a per-channel value overrides the connection factory's ConsumerDispatchConcurrency — so
    // leaving it unset pins the consumer to serial dispatch (one delivery at a time) regardless of prefetch or config.
    // Build per-instance (not static) because the value comes from the bound options.
    private readonly CreateChannelOptions _channelOptions;

    private IChannel? _channel;
    private IChannel? _publishChannel;
    private CancellationToken _stoppingToken;

    public RabbitMqJobConsumer(
        IRabbitMqConnectionProvider connectionProvider,
        IJobDispatcher dispatcher,
        IPushNotificationManager pushNotificationManager,
        IJobCancellationStore cancellationStore,
        IOptions<RabbitMqOptions> rabbitMqOptions,
        IOptions<BackgroundJobsOptions> jobsOptions,
        ILogger<RabbitMqJobConsumer> logger)
    {
        _connectionProvider = connectionProvider;
        _dispatcher = dispatcher;
        _pushNotificationManager = pushNotificationManager;
        _cancellationStore = cancellationStore;
        _rabbitMqOptions = rabbitMqOptions.Value;
        _jobsOptions = jobsOptions.Value;
        _logger = logger;

        // The effective dispatch concurrency makes the client hand deliveries to the handler in parallel. Without it
        // the ctor default (1) would pin the consumer to serial processing and silently override the connection
        // factory's ConsumerDispatchConcurrency.
        _channelOptions = new CreateChannelOptions(
            publisherConfirmationsEnabled: false,
            publisherConfirmationTrackingEnabled: false,
            consumerDispatchConcurrency: _rabbitMqOptions.EffectiveDispatchConcurrency());
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _stoppingToken = stoppingToken;

        // Connect with retry so a temporarily-unavailable broker doesn't crash platform startup, and stay alive —
        // reconnecting if the channel/connection drops — until the host shuts down.
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await StartConsumingAsync(stoppingToken);
                _logger.LogInformation("RabbitMQ job consumer started for queues: {Queues}", string.Join(", ", GetQueues()));

                // Hold the hosted service open while the channel is healthy; loop to reconnect when it closes.
                while (!stoppingToken.IsCancellationRequested && _channel is { IsOpen: true })
                {
                    await Task.Delay(_healthCheckInterval, stoppingToken);
                }

                if (!stoppingToken.IsCancellationRequested)
                {
                    _logger.LogWarning("RabbitMQ channel closed; reconnecting in {Delay}s.", _reconnectDelay.TotalSeconds);
                    await Task.Delay(_reconnectDelay, stoppingToken);
                }
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                return;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "RabbitMQ job consumer error; retrying in {Delay}s", _reconnectDelay.TotalSeconds);
                await Task.Delay(_reconnectDelay, stoppingToken);
            }
        }
    }

    private async Task StartConsumingAsync(CancellationToken cancellationToken)
    {
        // Dispose any channel left over from a previous failed attempt so retries don't leak channels.
        if (_channel is not null)
        {
            await _channel.DisposeAsync();
            _channel = null;
        }

        await DisposePublishChannelAsync(cancellationToken);

        // Build the channel locally and publish it to the field only after full setup succeeds; on partial failure
        // dispose it so we never leak a half-initialized channel.
        var channel = await _connectionProvider.CreateChannelAsync(_channelOptions, cancellationToken);
        try
        {
            await channel.BasicQosAsync(prefetchSize: 0, prefetchCount: _rabbitMqOptions.EffectivePrefetchCount(), global: false, cancellationToken);

            var consumer = new AsyncEventingBasicConsumer(channel);
            consumer.ReceivedAsync += OnReceivedAsync;

            foreach (var queue in GetQueues())
            {
                await channel.QueueDeclareAsync(
                    queue: queue,
                    durable: true,
                    exclusive: false,
                    autoDelete: false,
                    arguments: null,
                    cancellationToken: cancellationToken);

                var consumerTag = await channel.BasicConsumeAsync(queue, autoAck: false, consumer: consumer, cancellationToken: cancellationToken);
                _logger.LogInformation("RabbitMQ consumer '{ConsumerTag}' subscribed to queue '{Queue}'", consumerTag, queue);
            }

            _channel = channel;
        }
        catch
        {
            await channel.DisposeAsync();
            throw;
        }
    }

    private async Task OnReceivedAsync(object sender, BasicDeliverEventArgs eventArgs)
    {
        // Use the channel the delivery arrived on (avoids racing the _channel field during startup).
        var channel = (sender as AsyncEventingBasicConsumer)?.Channel ?? _channel;
        if (channel is null)
        {
            _logger.LogWarning("RabbitMQ delivery {DeliveryTag} received but the channel is null; skipping", eventArgs.DeliveryTag);
            return;
        }

        _logger.LogDebug("RabbitMQ delivery received: tag {DeliveryTag}, routingKey '{RoutingKey}', messageId {MessageId}, {Bytes} bytes",
            eventArgs.DeliveryTag, eventArgs.RoutingKey, eventArgs.BasicProperties.MessageId, eventArgs.Body.Length);

        var json = Encoding.UTF8.GetString(eventArgs.Body.Span);
        JobEnvelope? envelope;
        try
        {
            envelope = JsonConvert.DeserializeObject<JobEnvelope>(json, JobJsonSettings.Default);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Discarding malformed RabbitMQ job message (delivery tag {DeliveryTag})", eventArgs.DeliveryTag);
            await TryAckAsync(channel, eventArgs.DeliveryTag);
            return;
        }

        if (envelope is null)
        {
            await TryAckAsync(channel, eventArgs.DeliveryTag);
            return;
        }

        var jobId = eventArgs.BasicProperties.MessageId ?? string.Empty;

        // Built before the discard check, so a close without a run shows this attempt and the total.
        var attemptEnvelope = envelope with { TotalAttempts = MaxRetriesFor(envelope) + 1 };
        var context = JobExecutionContextFactory.Create(_pushNotificationManager, attemptEnvelope, jobId);

        // Not started: cancelled before this worker picked it up. RabbitMQ can't remove a specific queued message, so
        // the cancellation is honored here, at dequeue — close its notification Canceled, then ack and discard without
        // running the handler.
        if (!string.IsNullOrEmpty(jobId) && await _cancellationStore.IsCancelRequested(jobId))
        {
            _logger.LogInformation("Job {JobId} ({JobType}) was cancelled before start; discarding.", jobId, envelope.JobType);
            await context.Progress.TryCompleteCanceledAsync(_logger, jobId);
            await TryAckAsync(channel, eventArgs.DeliveryTag);

            return;
        }

        var dispatched = false;

        var acked = false;
        var retryPublished = false;

        // Per-job cancellation: the handler runs under jobCts.Token; a watch loop polls the shared store and trips it
        // when a cancel is requested for this job. watchStop ends the watch loop once the job settles.
        using var jobCts = new CancellationTokenSource();
        using var watchStop = new CancellationTokenSource();
        var watch = WatchForCancellationAsync(jobId, jobCts, watchStop.Token);

        try
        {
            _logger.LogDebug("Dispatching job {JobId} ({JobType})", jobId, envelope.JobType);

            await _dispatcher.Dispatch(attemptEnvelope, context, jobCts.Token);
            dispatched = true;

            await RunChannelOpAsync(async () => await channel.BasicAckAsync(eventArgs.DeliveryTag, multiple: false));
            acked = true;
            _logger.LogDebug("Completed and acked job {JobId} ({JobType})", jobId, envelope.JobType);
        }
        catch (OperationCanceledException) when (jobCts.IsCancellationRequested)
        {
            // jobCts trips only on a cancel request read from the store, never on shutdown: close it Canceled (the
            // dispatcher leaves it open), then ack and discard. Do NOT re-route to retry/DLQ.
            _logger.LogInformation("Job {JobId} ({JobType}) was cancelled while running; discarding.", jobId, envelope.JobType);
            await context.Progress.TryCompleteCanceledAsync(_logger, jobId);
            acked = await TryAckAsync(channel, eventArgs.DeliveryTag);
        }
        catch (Exception ex) when (!dispatched)
        {
            // The handler itself failed: re-route to retry/DLQ, then ack the original — but only if re-routing
            // succeeds, otherwise return it to the queue so the broker redelivers it (no silent loss).
            try
            {
                retryPublished = await HandleFailureAsync(envelope, jobId, ex);
            }
            catch (Exception failureEx)
            {
                LogRoutingFailure(failureEx, jobId, envelope.JobType);
                await ReturnToQueueAsync(channel, eventArgs.DeliveryTag);

                return;
            }

            acked = await TryAckAsync(channel, eventArgs.DeliveryTag);
        }
        catch (Exception ackEx)
        {
            // The handler ran but the ack failed: do NOT re-route (that would double-execute). The broker may
            // redeliver, so handlers should be idempotent.
            _logger.LogError(ackEx, "Job {JobId} executed but acknowledgement failed; it may be redelivered", jobId);
        }
        finally
        {
            // Clear the flag only when the job settled for good (acked, no retry published): a redelivery or a retry
            // still needs it for its pre-dispatch discard. A flag left behind expires with the store's TTL.
            await watchStop.CancelAsync();
            try
            {
                await watch;
            }
            catch (OperationCanceledException)
            {
                // expected when the watch loop is stopped
            }

            if (ShouldClearCancelFlag(jobId, acked, retryPublished))
            {
                await _cancellationStore.Clear(jobId);
            }
        }
    }

    private void LogRoutingFailure(Exception ex, string jobId, string jobType)
    {
        if (ex is JobPayloadTooLargeException tooLarge)
        {
            _logger.LogError(ex,
                "Failed to route failed job {JobId} ({JobType}) to retry/dead-letter: its message of {MessageSize} bytes is larger than the broker accepts. Raise the broker's max_message_size for the job to go on",
                jobId, jobType, tooLarge.MessageSize);
        }
        else
        {
            _logger.LogError(ex, "Failed to route failed job {JobId} ({JobType}) to retry/dead-letter; returning it to the queue for redelivery", jobId, jobType);
        }
    }

    // Left unacked on an open channel, the delivery would stay with this consumer until the broker's consumer timeout.
    private async Task ReturnToQueueAsync(IChannel channel, ulong deliveryTag)
    {
        var delaySeconds = _rabbitMqOptions.RetryDelaySeconds;
        var pause = delaySeconds > 0 ? TimeSpan.FromSeconds(delaySeconds) : _reconnectDelay;

        try
        {
            await Task.Delay(pause, _stoppingToken);
            await RunChannelOpAsync(async () => await channel.BasicNackAsync(deliveryTag, multiple: false, requeue: true));
        }
        catch (OperationCanceledException) when (_stoppingToken.IsCancellationRequested)
        {
            // Not nacked while stopping, or this consumer could take it again: closing the channel returns it.
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Failed to return RabbitMQ delivery {DeliveryTag} to the queue", deliveryTag);
        }
    }

    private static bool ShouldClearCancelFlag(string jobId, bool acked, bool retryPublished)
        => !string.IsNullOrEmpty(jobId) && acked && !retryPublished;

    // Polls the shared cancellation store for a running job and trips its token when a cancel is requested. Stops when
    // the job settles (watchStopToken) or once a cancel has been observed and signaled.
    private async Task WatchForCancellationAsync(string jobId, CancellationTokenSource jobCts, CancellationToken watchStopToken)
    {
        if (string.IsNullOrEmpty(jobId))
        {
            return;
        }

        try
        {
            while (!watchStopToken.IsCancellationRequested)
            {
                await Task.Delay(_cancelPollInterval, watchStopToken);

                if (await _cancellationStore.IsCancelRequested(jobId))
                {
                    _logger.LogInformation("Cancellation requested for running job {JobId}; signaling the handler.", jobId);
                    await jobCts.CancelAsync();
                    return;
                }
            }
        }
        catch (OperationCanceledException)
        {
            // watch stopped normally because the job finished
        }
    }

    // Serializes a write on the (non-thread-safe) channel against concurrent deliveries.
    private async Task RunChannelOpAsync(Func<Task> operation)
    {
        await _channelLock.WaitAsync();
        try
        {
            await operation();
        }
        finally
        {
            _channelLock.Release();
        }
    }

    private async Task RunPublishAsync(Func<IChannel, Task> operation)
    {
        await _publishLock.WaitAsync();
        try
        {
            if (_publishChannel is not { IsOpen: true })
            {
                if (_publishChannel is not null)
                {
                    await _publishChannel.DisposeAsync();
                    _publishChannel = null;
                }

                _publishChannel = await _connectionProvider.CreateChannelAsync(_publishChannelOptions, _stoppingToken);
            }

            await operation(_publishChannel);
        }
        finally
        {
            _publishLock.Release();
        }
    }

    private async Task DisposePublishChannelAsync(CancellationToken cancellationToken)
    {
        await _publishLock.WaitAsync(cancellationToken);
        try
        {
            if (_publishChannel is not null)
            {
                await _publishChannel.DisposeAsync();
                _publishChannel = null;
            }
        }
        finally
        {
            _publishLock.Release();
        }
    }

    private async Task<bool> TryAckAsync(IChannel channel, ulong deliveryTag)
    {
        try
        {
            await RunChannelOpAsync(async () => await channel.BasicAckAsync(deliveryTag, multiple: false));

            return true;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Failed to acknowledge RabbitMQ delivery {DeliveryTag}", deliveryTag);

            return false;
        }
    }

    // MaxRetryAttempts counts retries: the first run is Attempt 1, so requeue while Attempt <= MaxRetryAttempts
    // (e.g. default 3 → up to 3 re-publications), then dead-letter. Floor at 0 (not 1) so MaxRetryAttempts = 0
    // disables retries entirely — dead-letter on the first failure — matching Hangfire's AutomaticRetry { Attempts = 0 }.
    // The envelope's per-job value (EnqueueOptions.MaxRetryAttempts) wins over the engine-wide default; it rides on
    // the message, so the retry decision is the same on whichever worker picks the job up.
    private int MaxRetriesFor(JobEnvelope envelope)
        => Math.Max(0, envelope.MaxRetryAttempts ?? _jobsOptions.MaxRetryAttempts);

    /// <summary>
    /// Re-routes a failed job: requeue (incremented attempt) until <see cref="BackgroundJobsOptions.MaxRetryAttempts"/>,
    /// then dead-letter (or drop). Does NOT ack — the caller acks the original only after this succeeds, so a failure
    /// here returns the original to the queue for redelivery rather than losing it.
    /// Returns <c>true</c> when a retry was re-published, <c>false</c> when the job was dead-lettered or dropped.
    /// </summary>
    private async Task<bool> HandleFailureAsync(JobEnvelope envelope, string jobId, Exception ex)
    {
        var maxAttempts = MaxRetriesFor(envelope);

        if (envelope.Attempt <= maxAttempts)
        {
            _logger.LogWarning(ex, "Job {JobId} ({JobType}) failed on attempt {Attempt}; requeuing (max {MaxAttempts} retries)",
                jobId, envelope.JobType, envelope.Attempt, maxAttempts);

            var retry = envelope with { Attempt = envelope.Attempt + 1 };
            var workQueue = string.IsNullOrEmpty(retry.Queue) ? _jobsOptions.DefaultQueue : retry.Queue!;
            var body = Encoding.UTF8.GetBytes(JsonConvert.SerializeObject(retry, JobJsonSettings.Default));
            var properties = new BasicProperties
            {
                MessageId = jobId,
                Persistent = true,
                ContentType = "application/json",
            };

            var delaySeconds = Math.Max(0, _rabbitMqOptions.RetryDelaySeconds);
            if (delaySeconds == 0)
            {
                // Immediate retry: re-publish straight to the work queue.
                await RunPublishAsync(channel => channel.PublishToQueueAsync(workQueue, properties, body));
            }
            else
            {
                // Delayed retry (backoff): park the message in a per-queue TTL "delay" queue that dead-letters back to
                // the work queue when the TTL expires — a fixed delay without the consumer sleeping, so a burst of
                // poison messages can't hot-loop. The delay is encoded in the queue name so changing RetryDelaySeconds
                // creates a new delay queue instead of failing an incompatible redeclare of the existing one.
                var delayQueue = $"{workQueue}.retry.{delaySeconds}s";
                await RunPublishAsync(async channel =>
                {
                    await channel.QueueDeclareAsync(
                        queue: delayQueue,
                        durable: true,
                        exclusive: false,
                        autoDelete: false,
                        arguments: new Dictionary<string, object?>
                        {
                            ["x-message-ttl"] = delaySeconds * 1000,
                            ["x-dead-letter-exchange"] = string.Empty,
                            ["x-dead-letter-routing-key"] = workQueue,
                        });

                    await channel.PublishToQueueAsync(delayQueue, properties, body);
                });
            }

            return true;
        }
        else if (_rabbitMqOptions.UseDeadLetterQueue)
        {
            _logger.LogError(ex, "Job {JobId} ({JobType}) failed on final attempt {Attempt}/{TotalAttempts}; dead-lettering",
                jobId, envelope.JobType, envelope.Attempt, maxAttempts + 1);

            await PublishToDeadLetterAsync(envelope, jobId, ex);
        }
        else
        {
            _logger.LogError(ex, "Job {JobId} ({JobType}) failed on final attempt {Attempt}/{TotalAttempts}; dropping (dead-letter queue disabled)",
                jobId, envelope.JobType, envelope.Attempt, maxAttempts + 1);
        }

        return false;
    }

    private async Task PublishToDeadLetterAsync(JobEnvelope envelope, string jobId, Exception ex)
    {
        var workQueue = string.IsNullOrEmpty(envelope.Queue) ? _jobsOptions.DefaultQueue : envelope.Queue!;
        var deadLetterQueue = workQueue + _rabbitMqOptions.DeadLetterQueueSuffix;

        // Application-level dead-lettering: declare a durable DLQ and publish the envelope to it via the default
        // exchange. (Done explicitly rather than via x-dead-letter-exchange args so we don't have to redeclare the
        // work queue with different arguments, which RabbitMQ rejects for an existing queue.)
        var properties = new BasicProperties
        {
            MessageId = jobId,
            Persistent = true,
            ContentType = "application/json",
            Headers = new Dictionary<string, object?>
            {
                ["x-original-queue"] = workQueue,
                ["x-attempts"] = envelope.Attempt,
                ["x-death-reason"] = ex.Message.Truncate(_maxDeathReasonLength),
            },
        };

        var body = Encoding.UTF8.GetBytes(JsonConvert.SerializeObject(envelope, JobJsonSettings.Default));

        await RunPublishAsync(async channel =>
        {
            await channel.QueueDeclareAsync(
                queue: deadLetterQueue,
                durable: true,
                exclusive: false,
                autoDelete: false,
                arguments: null);

            await channel.PublishToQueueAsync(deadLetterQueue, properties, body);
        });

        _logger.LogWarning("Job {JobId} routed to dead-letter queue '{DeadLetterQueue}'", jobId, deadLetterQueue);
    }

    private List<string> GetQueues()
    {
        var queues = new List<string> { _jobsOptions.DefaultQueue };
        queues.AddRange(_rabbitMqOptions.Queues);

        return queues
            .Where(x => !string.IsNullOrWhiteSpace(x))
            .Select(x => x.Trim())
            .Distinct(StringComparer.OrdinalIgnoreCase)
            .ToList();
    }

    public override async Task StopAsync(CancellationToken cancellationToken)
    {
        await base.StopAsync(cancellationToken);

        if (_channel is not null)
        {
            await _channel.CloseAsync(cancellationToken);
            await _channel.DisposeAsync();
            _channel = null;
        }

        await DisposePublishChannelAsync(cancellationToken);

        _channelLock.Dispose();
    }
}
