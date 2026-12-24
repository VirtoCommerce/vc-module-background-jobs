using System;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;

namespace VirtoCommerce.BackgroundJobs.RabbitMQ;

/// <summary>
/// A channel with publisher confirms: serializes the operations on it, gives each a time limit and replaces the channel
/// once it is closed or an operation on it was cancelled.
/// </summary>
internal sealed class RabbitMqPublishChannel : IAsyncDisposable
{
    // Publisher confirms make BasicPublishAsync await broker durability: without them a dropped connection silently
    // loses a message already reported as published.
    private static readonly CreateChannelOptions _channelOptions = new(
        publisherConfirmationsEnabled: true,
        publisherConfirmationTrackingEnabled: true);

    private static readonly TimeSpan _disposalLimit = TimeSpan.FromSeconds(5);

    private readonly IRabbitMqConnectionProvider _connectionProvider;
    private readonly ILogger _logger;
    private readonly TimeSpan _timeLimit;

    // IChannel is not thread-safe.
    private readonly SemaphoreSlim _lock = new(1, 1);
    private IChannel? _channel;

    public RabbitMqPublishChannel(IRabbitMqConnectionProvider connectionProvider, ILogger logger, TimeSpan timeLimit)
    {
        _connectionProvider = connectionProvider;
        _logger = logger;
        _timeLimit = timeLimit;
    }

    public async Task RunAsync(Func<IChannel, CancellationToken, Task> operation)
    {
        // No caller's or host's token is linked in: it would tear an in-flight confirmed publish and leave it unknown
        // whether the broker took the message.
        using var limit = new CancellationTokenSource(_timeLimit);

        await _lock.WaitAsync(limit.Token);
        try
        {
            if (_channel is not { IsOpen: true })
            {
                // Not awaited: closing a channel waits for a connection recovery in progress.
                _ = DiscardAsync(Detach());
                _channel = await OpenAsync(limit.Token);
            }

            await operation(_channel, limit.Token);
        }
        catch (OperationCanceledException)
        {
            // A late refusal of the abandoned publish would be reported for the next one on this channel. Not awaited:
            // the client's close can wait for the very delivery handler that holds this lock.
            _ = DiscardAsync(Detach());
            throw;
        }
        finally
        {
            _lock.Release();
        }
    }

    public async ValueTask DisposeAsync()
    {
        // A shutdown during a broker outage must not hang on the channel. A channel still in use after the limit is left
        // to the connection, which is disposed after this object and closes it.
        if (!await _lock.WaitAsync(_disposalLimit))
        {
            return;
        }

        try
        {
            _ = DiscardAsync(Detach());
        }
        finally
        {
            _lock.Release();
        }
    }

    private async Task<IChannel> OpenAsync(CancellationToken cancellationToken)
    {
        var opening = _connectionProvider.CreateChannelAsync(_channelOptions, cancellationToken);
        try
        {
            // The client's clean-up after a failed open does not observe the token.
            return await opening.WaitAsync(cancellationToken);
        }
        catch (OperationCanceledException)
        {
            _ = DiscardWhenOpenedAsync(opening);
            throw;
        }
    }

    private async Task DiscardWhenOpenedAsync(Task<IChannel> opening)
    {
        try
        {
            await DiscardAsync(await opening);
        }
        catch (Exception ex)
        {
            _logger.LogDebug(ex, "An abandoned attempt to open a RabbitMQ publish channel failed");
        }
    }

    private IChannel? Detach()
    {
        var channel = _channel;
        _channel = null;

        return channel;
    }

    private async Task DiscardAsync(IChannel? channel)
    {
        if (channel is null)
        {
            return;
        }

        try
        {
            // DisposeAsync alone leaves a closed channel registered with the connection for the connection's lifetime.
            await channel.AbortAsync();
            await channel.DisposeAsync();
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Failed to dispose a discarded RabbitMQ publish channel");
        }
    }
}
