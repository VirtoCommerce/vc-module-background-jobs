using System;
using System.Diagnostics;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitMQ.Client.Exceptions;

namespace VirtoCommerce.BackgroundJobs.RabbitMQ;

/// <summary>
/// Default <see cref="IRabbitMqConnectionProvider"/>: keeps a single shared connection, opened lazily and
/// re-opened if it drops. Uses the RabbitMQ.Client 7.x asynchronous API.
/// </summary>
public sealed class RabbitMqConnectionProvider : IRabbitMqConnectionProvider
{
    private const int _refusalSeconds = 5;
    private const int _disposalSeconds = 5;

    private readonly RabbitMqOptions _options;
    private readonly ILogger<RabbitMqConnectionProvider> _logger;
    private readonly SemaphoreSlim _connectionLock = new(1, 1);
    private IConnection? _connection;
    private volatile IOException? _lastFailure;
    private volatile bool _attemptRunning;
    private long _lastFailedAt;

    private TimeSpan AttemptTimeLimit => TimeSpan.FromSeconds(Math.Max(1, _options.ConnectionTimeoutSeconds));

    public RabbitMqConnectionProvider(IOptions<RabbitMqOptions> options, ILogger<RabbitMqConnectionProvider> logger)
    {
        _options = options.Value;
        _logger = logger;
    }

    public async Task<IConnection> GetConnectionAsync(CancellationToken cancellationToken = default)
    {
        // Read once: another thread can set the field to null between the check and the return.
        var current = _connection;
        if (current is { IsOpen: true })
        {
            return current;
        }

        // With the broker known to be down, waiting behind a new attempt would hold every producer for its whole length.
        if (_attemptRunning && _lastFailure is { } knownFailure)
        {
            throw RefusalFor(knownFailure);
        }

        await _connectionLock.WaitAsync(cancellationToken);
        try
        {
            current = _connection;
            if (current is { IsOpen: true })
            {
                return current;
            }

            if (_lastFailure is { } failure && Stopwatch.GetElapsedTime(_lastFailedAt) < TimeSpan.FromSeconds(_refusalSeconds))
            {
                throw RefusalFor(failure);
            }

            if (_connection is not null)
            {
                // Not awaited: the client can take long to dispose a connection whose delivery handler still runs.
                _ = DisposeConnectionAsync(_connection);
                _connection = null;
            }

            _logger.LogInformation("Opening RabbitMQ connection '{ClientName}'", _options.ClientProvidedName);
            var connection = await ConnectAsync(cancellationToken);
            _connection = connection;

            return connection;
        }
        finally
        {
            _connectionLock.Release();
        }
    }

    public async Task<IChannel> CreateChannelAsync(CreateChannelOptions? options = null, CancellationToken cancellationToken = default)
    {
        var connection = await GetConnectionAsync(cancellationToken);
        return await connection.CreateChannelAsync(options, cancellationToken);
    }

    // Caller holds _connectionLock.
    private async Task<IConnection> ConnectAsync(CancellationToken cancellationToken)
    {
        var factory = CreateConnectionFactory();
        using var attemptCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        attemptCts.CancelAfter(AttemptTimeLimit);

        _attemptRunning = true;
        try
        {
            var connection = await factory.CreateConnectionAsync(attemptCts.Token);
            _lastFailure = null;

            return connection;
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
        {
            var limitEndedAttempt = attemptCts.IsCancellationRequested || IsAddressTimeout(ex);
            var failure = BrokerNotAvailable(factory, ex, limitEndedAttempt);
            _lastFailedAt = Stopwatch.GetTimestamp();
            _lastFailure = failure;

            throw failure;
        }
        finally
        {
            _attemptRunning = false;
        }
    }

    private async Task DisposeConnectionAsync(IConnection connection)
    {
        try
        {
            await connection.DisposeAsync();
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Failed to dispose the RabbitMQ connection");
        }
    }

    // A new instance for each caller: a rethrown one would collect the stack traces of all of them.
    private static IOException RefusalFor(IOException failure)
    {
        return new IOException(failure.Message, failure.InnerException);
    }

    private IOException BrokerNotAvailable(ConnectionFactory factory, Exception innerException, bool limitEndedAttempt)
    {
        var message = $"The RabbitMQ broker at {factory.Endpoint.HostName}:{factory.Endpoint.Port} is not available";
        message += limitEndedAttempt
            ? $": the attempt to connect timed out. The limit is {nameof(RabbitMqOptions.ConnectionTimeoutSeconds)} ({AttemptTimeLimit.TotalSeconds} s, half of it for one address)."
            : ".";

        return new IOException(message, innerException);
    }

    private static bool IsAddressTimeout(Exception exception)
    {
        for (var current = exception; current is not null; current = current.InnerException)
        {
            if (current is ConnectFailureException { InnerException: TimeoutException })
            {
                return true;
            }
        }

        return false;
    }

    private ConnectionFactory CreateConnectionFactory()
    {
        var factory = new ConnectionFactory
        {
            ClientProvidedName = _options.ClientProvidedName,

            // Reconnecting is done here and in the consumer. A channel the client recovers looks open again, although the
            // broker has already taken its jobs back.
            AutomaticRecoveryEnabled = false,

            // The client tries one IPv6 address of the host, then one IPv4 address, each for this long: with the whole limit
            // for the first, an IPv6 address that does not answer would leave no time for the IPv4 one.
            RequestedConnectionTimeout = AttemptTimeLimit / 2,

            // Parallel consumer dispatch. Without this (default 1) the client invokes the consumer handler
            // sequentially even when PrefetchCount delivers several unacked messages, so jobs run one-at-a-time.
            // Follows the effective prefetch (which auto-scales when left at 0) unless dispatch is set explicitly.
            ConsumerDispatchConcurrency = _options.EffectiveDispatchConcurrency(),
        };

        if (!string.IsNullOrWhiteSpace(_options.Uri))
        {
            factory.Uri = new Uri(_options.Uri);
        }
        else
        {
            factory.HostName = _options.HostName;
            factory.Port = _options.Port;
            factory.UserName = _options.UserName;
            factory.Password = _options.Password;
            factory.VirtualHost = _options.VirtualHost;
        }

        return factory;
    }

    public async ValueTask DisposeAsync()
    {
        if (_connection is not null)
        {
            // A silent broker would hold the shutdown.
            await Task.WhenAny(DisposeConnectionAsync(_connection), Task.Delay(TimeSpan.FromSeconds(_disposalSeconds)));
            _connection = null;
        }
    }
}
