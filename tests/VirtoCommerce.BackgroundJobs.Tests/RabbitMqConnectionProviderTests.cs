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

/// <summary>
/// Connection behavior of <see cref="RabbitMqConnectionProvider"/> against a local TCP peer, without a broker.
/// </summary>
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
}
