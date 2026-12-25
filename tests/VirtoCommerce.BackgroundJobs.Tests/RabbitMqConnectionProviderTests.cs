#nullable enable
using System;
using System.IO;
using System.Net;
using System.Net.Sockets;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using VirtoCommerce.BackgroundJobs.RabbitMQ;
using Xunit;

namespace VirtoCommerce.BackgroundJobs.Tests;

public class RabbitMqConnectionProviderTests
{
    // The attempt holds the connection lock, so one that never ends blocks every producer behind it.
    [Fact]
    public async Task GetConnectionAsync_PeerNeverAnswers_AttemptEndsWithException()
    {
        var ct = TestContext.Current.CancellationToken;
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();

        await using var provider = new RabbitMqConnectionProvider(
            Options.Create(new RabbitMqOptions { HostName = "127.0.0.1", Port = ((IPEndPoint)listener.LocalEndpoint).Port, ConnectionTimeoutSeconds = 1 }),
            NullLogger<RabbitMqConnectionProvider>.Instance);

        await Assert.ThrowsAsync<IOException>(() => provider.GetConnectionAsync(ct).WaitAsync(TimeSpan.FromSeconds(25), ct));
    }

    [Fact]
    public async Task GetConnectionAsync_BrokerUnreachable_ErrorNamesTheBrokerWithoutThePassword()
    {
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        listener.Stop();

        await using var provider = new RabbitMqConnectionProvider(
            Options.Create(new RabbitMqOptions { Uri = $"amqp://user:s3cret-password@127.0.0.1:{port}/" }),
            NullLogger<RabbitMqConnectionProvider>.Instance);

        var error = await Assert.ThrowsAnyAsync<Exception>(() => provider.GetConnectionAsync(TestContext.Current.CancellationToken));

        var text = error.ToString();
        Assert.Contains($"127.0.0.1:{port}", text, StringComparison.Ordinal);
        Assert.DoesNotContain("s3cret-password", text, StringComparison.Ordinal);
    }

    [Fact]
    public async Task GetConnectionAsync_RightAfterAFailedAttempt_RefusesWithoutConnecting()
    {
        var ct = TestContext.Current.CancellationToken;
        var port = GetClosedPort();
        await using var provider = new RabbitMqConnectionProvider(
            Options.Create(new RabbitMqOptions { HostName = "127.0.0.1", Port = port }),
            NullLogger<RabbitMqConnectionProvider>.Instance);
        await Assert.ThrowsAsync<IOException>(() => provider.GetConnectionAsync(ct));
        using var listener = new TcpListener(IPAddress.Loopback, port);
        listener.Start();

        await Assert.ThrowsAsync<IOException>(() => provider.GetConnectionAsync(ct));

        Assert.False(listener.Pending());
    }

    [Fact]
    public async Task GetConnectionAsync_WhileANewAttemptRuns_RefusesWithoutWaiting()
    {
        var ct = TestContext.Current.CancellationToken;
        var port = GetClosedPort();
        await using var provider = new RabbitMqConnectionProvider(
            Options.Create(new RabbitMqOptions { HostName = "127.0.0.1", Port = port, ConnectionTimeoutSeconds = 2 }),
            NullLogger<RabbitMqConnectionProvider>.Instance);
        await Assert.ThrowsAsync<IOException>(() => provider.GetConnectionAsync(ct));

        // Past the 5 s in which a failed attempt refuses the next caller.
        await Task.Delay(TimeSpan.FromSeconds(5.5), ct);
        using var listener = new TcpListener(IPAddress.Loopback, port);
        listener.Start();
        var attempt = provider.GetConnectionAsync(ct);
        using var accepted = await listener.AcceptTcpClientAsync(ct);

        var refused = provider.GetConnectionAsync(ct);

        Assert.True(refused.IsFaulted);
        await Assert.ThrowsAsync<IOException>(() => refused);
        await Assert.ThrowsAsync<IOException>(() => attempt);
    }

    private static int GetClosedPort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();

        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}
