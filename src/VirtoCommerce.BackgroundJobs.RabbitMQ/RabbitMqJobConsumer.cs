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

    private static readonly TimeSpan _publishTimeout = TimeSpan.FromSeconds(30);

    // A header larger than the frame size closes the whole connection.
    private const int _maxDeathReasonLength = 4096;

    private enum FailureOutcome
    {
        Retried,
        SettledWithoutRetry,
        ChannelClosed,
    }

    private sealed record DeliveryChannel(IChannel Channel, IConnection Connection)
    {
        // The client closes the channels of a lost connection one by one and waits for the running handlers of each, so
        // this one can still read open when the connection is gone.
        public bool IsOpen => Connection.IsOpen && Channel.IsOpen;
    }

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
    private readonly RabbitMqPublishChannel _publishChannel;

    // IMPORTANT: consumerDispatchConcurrency must be set explicitly here. The CreateChannelOptions constructor defaults
    // it to 1 (NOT null), and a per-channel value overrides the connection factory's ConsumerDispatchConcurrency — so
    // leaving it unset pins the consumer to serial dispatch (one delivery at a time) regardless of prefetch or config.
    // Build per-instance (not static) because the value comes from the bound options.
    private readonly CreateChannelOptions _channelOptions;

    private DeliveryChannel? _channel;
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
        _publishChannel = new RabbitMqPublishChannel(connectionProvider, logger, _publishTimeout);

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
            // Not awaited: closing a channel waits for the handlers running on it, and reconnecting would wait with it.
            _ = DisposeChannelAsync(_channel.Channel);
            _channel = null;
        }

        // Build the channel locally and publish it to the field only after full setup succeeds; on partial failure
        // dispose it so we never leak a half-initialized channel.
        var connection = await _connectionProvider.GetConnectionAsync(cancellationToken);
        var channel = new DeliveryChannel(await connection.CreateChannelAsync(_channelOptions, cancellationToken), connection);
        try
        {
            await channel.Channel.BasicQosAsync(prefetchSize: 0, prefetchCount: _rabbitMqOptions.EffectivePrefetchCount(), global: false, cancellationToken);

            var queues = GetQueues();
            foreach (var queue in queues)
            {
                await DeclareQueueAsync(channel.Channel, queue, cancellationToken);
            }

            foreach (var queue in queues)
            {
                await SubscribeAsync(channel, queue, cancellationToken);
            }

            _channel = channel;
        }
        catch
        {
            _ = DisposeChannelAsync(channel.Channel);
            throw;
        }
    }

    // Never throws: that would replace the error being handled, or cut the shutdown's clean-up short.
    private async Task DisposeChannelAsync(IChannel channel)
    {
        try
        {
            await channel.DisposeAsync();
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Failed to dispose a RabbitMQ channel");
        }
    }

    private static Task DeclareQueueAsync(IChannel channel, string queue, CancellationToken cancellationToken)
    {
        return channel.QueueDeclareAsync(
            queue: queue,
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: null,
            cancellationToken: cancellationToken);
    }

    private async Task SubscribeAsync(DeliveryChannel channel, string queue, CancellationToken cancellationToken)
    {
        var consumer = new AsyncEventingBasicConsumer(channel.Channel);
        consumer.ReceivedAsync += (_, eventArgs) => OnReceivedAsync(channel, eventArgs);
        consumer.UnregisteredAsync += (_, _) =>
        {
            // Not awaited: the pause between attempts would hold a dispatch slot of the running jobs.
            _ = ResubscribeAsync(channel, queue);

            return Task.CompletedTask;
        };

        var consumerTag = await channel.Channel.BasicConsumeAsync(queue, autoAck: false, consumer: consumer, cancellationToken: cancellationToken);
        _logger.LogInformation("RabbitMQ consumer '{ConsumerTag}' subscribed to queue '{Queue}'", consumerTag, queue);
    }

    private async Task ResubscribeAsync(DeliveryChannel channel, string queue)
    {
        // The client unregisters the consumers of a closing channel too; the reconnect loop subscribes those again.
        if (!channel.IsOpen || _stoppingToken.IsCancellationRequested)
        {
            return;
        }

        _logger.LogWarning("The broker cancelled the consumer of queue '{Queue}'; subscribing again", queue);

        try
        {
            while (channel.IsOpen && !_stoppingToken.IsCancellationRequested)
            {
                try
                {
                    // Not on the delivery channel: a refused declare closes the channel, and that one holds unacked jobs.
                    await using (var declaring = await _connectionProvider.CreateChannelAsync(cancellationToken: _stoppingToken))
                    {
                        await DeclareQueueAsync(declaring, queue, _stoppingToken);
                    }

                    await RunChannelOpAsync(() => SubscribeOrCloseAsync(channel, queue));

                    return;
                }
                catch (Exception ex) when (!_stoppingToken.IsCancellationRequested)
                {
                    _logger.LogError(ex, "Failed to subscribe to queue '{Queue}' again; retrying in {Delay}s", queue, _reconnectDelay.TotalSeconds);
                    await Task.Delay(_reconnectDelay, _stoppingToken);
                }
            }
        }
        catch (OperationCanceledException) when (_stoppingToken.IsCancellationRequested)
        {
            // expected at shutdown
        }
        catch (Exception ex)
        {
            // Nobody awaits this task.
            _logger.LogError(ex, "Gave up subscribing to queue '{Queue}' again", queue);
        }
    }

    private async Task SubscribeOrCloseAsync(DeliveryChannel channel, string queue)
    {
        try
        {
            await SubscribeAsync(channel, queue, _stoppingToken);
        }
        catch (Exception ex) when (!_stoppingToken.IsCancellationRequested)
        {
            // The broker may have registered the consumer after all, and jobs delivered to it would run nowhere: let the
            // reconnect loop subscribe on a new channel. Closed under the lock the caller holds: behind another queue's
            // subscribe the close can time out unsent.
            _logger.LogError(ex, "Failed to subscribe to queue '{Queue}' again; closing the channel to reconnect", queue);
            _ = DisposeChannelAsync(channel.Channel);
        }
    }

    private async Task OnReceivedAsync(DeliveryChannel channel, BasicDeliverEventArgs eventArgs)
    {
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
            await TryAckAsync(channel.Channel, eventArgs.DeliveryTag);
            return;
        }

        if (envelope is null)
        {
            await TryAckAsync(channel.Channel, eventArgs.DeliveryTag);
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
            await TryAckAsync(channel.Channel, eventArgs.DeliveryTag);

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

            await RunChannelOpAsync(async () => await channel.Channel.BasicAckAsync(eventArgs.DeliveryTag, multiple: false));
            acked = true;
            _logger.LogDebug("Completed and acked job {JobId} ({JobType})", jobId, envelope.JobType);
        }
        catch (OperationCanceledException) when (jobCts.IsCancellationRequested)
        {
            // jobCts trips only on a cancel request read from the store, never on shutdown: close it Canceled (the
            // dispatcher leaves it open), then ack and discard. Do NOT re-route to retry/DLQ.
            _logger.LogInformation("Job {JobId} ({JobType}) was cancelled while running; discarding.", jobId, envelope.JobType);
            await context.Progress.TryCompleteCanceledAsync(_logger, jobId);
            acked = await TryAckAsync(channel.Channel, eventArgs.DeliveryTag);
        }
        catch (Exception ex) when (!dispatched)
        {
            (acked, retryPublished) = await SettleFailedDeliveryAsync(channel, eventArgs.DeliveryTag, envelope, jobId, ex);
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

    private async Task<(bool Acked, bool RetryPublished)> SettleFailedDeliveryAsync(DeliveryChannel channel, ulong deliveryTag, JobEnvelope envelope,
        string jobId, Exception ex)
    {
        var outcome = FailureOutcome.ChannelClosed;
        if (channel.IsOpen)
        {
            try
            {
                outcome = await HandleFailureAsync(channel, envelope, jobId, ex);
            }
            catch (Exception failureEx)
            {
                LogRoutingFailure(failureEx, jobId, envelope.JobType);
                await ReturnToQueueAsync(channel, deliveryTag);

                return (false, false);
            }
        }

        if (outcome == FailureOutcome.ChannelClosed)
        {
            _logger.LogWarning(ex, "The delivery channel of failed job {JobId} ({JobType}) has closed; no copy is sent and the broker delivers it again", jobId, envelope.JobType);

            return (false, false);
        }

        return (await TryAckAsync(channel.Channel, deliveryTag), outcome == FailureOutcome.Retried);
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
    private async Task ReturnToQueueAsync(DeliveryChannel channel, ulong deliveryTag)
    {
        var delaySeconds = _rabbitMqOptions.RetryDelaySeconds;
        var pause = delaySeconds > 0 ? TimeSpan.FromSeconds(delaySeconds) : _reconnectDelay;

        try
        {
            await Task.Delay(pause, _stoppingToken);
            if (!channel.IsOpen)
            {
                return;
            }

            await RunChannelOpAsync(async () => await channel.Channel.BasicNackAsync(deliveryTag, multiple: false, requeue: true));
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

    // Does not ack: the caller does, unless the delivery channel had closed.
    private async Task<FailureOutcome> HandleFailureAsync(DeliveryChannel deliveryChannel, JobEnvelope envelope, string jobId, Exception ex)
    {
        var maxAttempts = MaxRetriesFor(envelope);

        if (envelope.Attempt <= maxAttempts)
        {
            _logger.LogWarning(ex, "Job {JobId} ({JobType}) failed on attempt {Attempt}; requeuing (max {MaxAttempts} retries)",
                jobId, envelope.JobType, envelope.Attempt, maxAttempts);

            var retry = envelope with { Attempt = envelope.Attempt + 1 };
            var workQueue = string.IsNullOrEmpty(retry.Queue) ? _jobsOptions.DefaultQueue : retry.Queue!;
            var (properties, body) = RabbitMqPublishing.CreateJobMessage(retry, jobId);

            var published = await PublishRetryAsync(deliveryChannel, workQueue, properties, body);

            return published ? FailureOutcome.Retried : FailureOutcome.ChannelClosed;
        }
        else if (_rabbitMqOptions.UseDeadLetterQueue)
        {
            _logger.LogError(ex, "Job {JobId} ({JobType}) failed on final attempt {Attempt}/{TotalAttempts}; dead-lettering",
                jobId, envelope.JobType, envelope.Attempt, maxAttempts + 1);

            if (!await PublishToDeadLetterAsync(deliveryChannel, envelope, jobId, ex))
            {
                return FailureOutcome.ChannelClosed;
            }
        }
        else
        {
            _logger.LogError(ex, "Job {JobId} ({JobType}) failed on final attempt {Attempt}/{TotalAttempts}; dropping (dead-letter queue disabled)",
                jobId, envelope.JobType, envelope.Attempt, maxAttempts + 1);
        }

        return FailureOutcome.SettledWithoutRetry;
    }

    private Task<bool> PublishRetryAsync(DeliveryChannel deliveryChannel, string workQueue, BasicProperties properties, byte[] body)
    {
        var delaySeconds = Math.Max(0, _rabbitMqOptions.RetryDelaySeconds);
        if (delaySeconds == 0)
        {
            // Immediate retry: re-publish straight to the work queue.
            return PublishCopyAsync(deliveryChannel, workQueue, declare: null, properties, body);
        }

        // Delayed retry (backoff): park the message in a per-queue TTL "delay" queue that dead-letters back to
        // the work queue when the TTL expires — a fixed delay without the consumer sleeping, so a burst of
        // poison messages can't hot-loop. The delay is encoded in the queue name so changing RetryDelaySeconds
        // creates a new delay queue instead of failing an incompatible redeclare of the existing one.
        var delayQueue = $"{workQueue}.retry.{delaySeconds}s";

        return PublishCopyAsync(deliveryChannel, delayQueue, (channel, token) => channel.QueueDeclareAsync(
            queue: delayQueue,
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: new Dictionary<string, object?>
            {
                ["x-message-ttl"] = delaySeconds * 1000,
                ["x-dead-letter-exchange"] = string.Empty,
                ["x-dead-letter-routing-key"] = workQueue,
            },
            cancellationToken: token), properties, body);
    }

    // Returns false, having published nothing, when the delivery channel has closed.
    private async Task<bool> PublishCopyAsync(DeliveryChannel deliveryChannel, string queue, Func<IChannel, CancellationToken, Task>? declare,
        BasicProperties properties, byte[] body)
    {
        var published = false;
        await _publishChannel.RunAsync(async (channel, token) =>
        {
            if (declare is not null)
            {
                await declare(channel, token);
            }

            // Once the delivery channel has closed, the broker has taken the original back and a copy would run the job
            // twice. It can close while this waits for the publish channel.
            if (deliveryChannel.IsOpen)
            {
                await channel.PublishToQueueAsync(queue, properties, body, token);
                published = true;
            }
        });

        return published;
    }

    private async Task<bool> PublishToDeadLetterAsync(DeliveryChannel deliveryChannel, JobEnvelope envelope, string jobId, Exception ex)
    {
        var workQueue = string.IsNullOrEmpty(envelope.Queue) ? _jobsOptions.DefaultQueue : envelope.Queue!;
        var deadLetterQueue = workQueue + _rabbitMqOptions.DeadLetterQueueSuffix;

        // Application-level dead-lettering: declare a durable DLQ and publish the envelope to it via the default
        // exchange. (Done explicitly rather than via x-dead-letter-exchange args so we don't have to redeclare the
        // work queue with different arguments, which RabbitMQ rejects for an existing queue.)
        var (properties, body) = RabbitMqPublishing.CreateJobMessage(envelope, jobId);
        properties.Headers = new Dictionary<string, object?>
        {
            ["x-original-queue"] = workQueue,
            ["x-attempts"] = envelope.Attempt,
            ["x-death-reason"] = ex.Message.Truncate(_maxDeathReasonLength),
        };

        var published = await PublishCopyAsync(deliveryChannel, deadLetterQueue, (channel, token) => channel.QueueDeclareAsync(
            queue: deadLetterQueue,
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: null,
            cancellationToken: token), properties, body);

        if (published)
        {
            _logger.LogWarning("Job {JobId} routed to dead-letter queue '{DeadLetterQueue}'", jobId, deadLetterQueue);
        }

        return published;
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
            try
            {
                await _channel.Channel.CloseAsync(cancellationToken);
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Failed to close the RabbitMQ channel");
            }

            await DisposeChannelAsync(_channel.Channel);
            _channel = null;
        }

        await _publishChannel.DisposeAsync();

        _channelLock.Dispose();
    }
}
