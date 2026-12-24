using System;
using System.Diagnostics;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;

namespace VirtoCommerce.BackgroundJobs.RabbitMQ;

/// <summary>
/// Default <see cref="IRabbitMqConnectionProvider"/>: keeps a single shared connection, opened lazily and
/// re-opened if it drops. Uses the RabbitMQ.Client 7.x asynchronous API.
/// </summary>
public sealed class RabbitMqConnectionProvider : IRabbitMqConnectionProvider
{
    private const int _refusalSeconds = 5;

    private readonly RabbitMqOptions _options;
    private readonly ILogger<RabbitMqConnectionProvider> _logger;
    private readonly SemaphoreSlim _connectionLock = new(1, 1);
    private IConnection? _connection;
    private Exception? _lastFailure;
    private string? _lastFailedBroker;
    private long _lastFailedAt;

    public RabbitMqConnectionProvider(IOptions<RabbitMqOptions> options, ILogger<RabbitMqConnectionProvider> logger)
    {
        _options = options.Value;
        _logger = logger;
    }

    public async Task<IConnection> GetConnectionAsync(CancellationToken cancellationToken = default)
    {
        if (_connection is { IsOpen: true })
        {
            return _connection;
        }

        await _connectionLock.WaitAsync(cancellationToken);
        try
        {
            if (_connection is { IsOpen: true })
            {
                return _connection;
            }

            if (_lastFailure is not null && Stopwatch.GetElapsedTime(_lastFailedAt) < TimeSpan.FromSeconds(_refusalSeconds))
            {
                throw BrokerNotAvailable(_lastFailedBroker!, _lastFailure);
            }

            if (_connection is not null)
            {
                await _connection.DisposeAsync();
                _connection = null;
            }

            var factory = CreateConnectionFactory();
            _logger.LogInformation("Opening RabbitMQ connection '{ClientName}'", _options.ClientProvidedName);
            _connection = await ConnectAsync(factory, cancellationToken);
            return _connection;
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
    private async Task<IConnection> ConnectAsync(ConnectionFactory factory, CancellationToken cancellationToken)
    {
        using var attemptCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        attemptCts.CancelAfter(TimeSpan.FromSeconds(Math.Max(1, _options.ConnectionTimeoutSeconds)));

        try
        {
            var connection = await factory.CreateConnectionAsync(attemptCts.Token);
            _lastFailure = null;

            return connection;
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
        {
            // Never built from the Uri option: it carries the password.
            _lastFailedBroker = $"{factory.Endpoint.HostName}:{factory.Endpoint.Port}";
            _lastFailure = ex;
            _lastFailedAt = Stopwatch.GetTimestamp();

            throw BrokerNotAvailable(_lastFailedBroker, ex);
        }
    }

    private static IOException BrokerNotAvailable(string broker, Exception innerException)
    {
        return new IOException($"The RabbitMQ broker at {broker} is not available.", innerException);
    }

    private ConnectionFactory CreateConnectionFactory()
    {
        var factory = new ConnectionFactory
        {
            ClientProvidedName = _options.ClientProvidedName,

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
            await _connection.DisposeAsync();
            _connection = null;
        }

        _connectionLock.Dispose();
    }
}
