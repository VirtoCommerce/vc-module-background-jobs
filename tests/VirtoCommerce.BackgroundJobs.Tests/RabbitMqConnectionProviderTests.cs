#nullable enable
using System;
using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Threading;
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
    // VCST-7422: the attempt holds the connection lock, so one that never ends blocks every producer behind it.
    [Fact]
    public async Task GetConnectionAsync_PeerNeverAnswers_AttemptEndsWithException()
    {
        var accepted = new ConcurrentBag<TcpClient>();
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        _ = AcceptAndStaySilent(listener, accepted);

        var provider = new RabbitMqConnectionProvider(
            Options.Create(new RabbitMqOptions { HostName = "127.0.0.1", Port = ((IPEndPoint)listener.LocalEndpoint).Port, ConnectionTimeoutSeconds = 1 }),
            NullLogger<RabbitMqConnectionProvider>.Instance);
        using var cancellation = new CancellationTokenSource();
        Task? attempt = null;
        try
        {
            attempt = provider.GetConnectionAsync(cancellation.Token);

            var bound = TimeSpan.FromSeconds(25);
            var finished = await Task.WhenAny(attempt, Task.Delay(bound, TestContext.Current.CancellationToken));

            Assert.True(finished == attempt, $"The connection attempt to a silent peer is still pending after {bound.TotalSeconds} s.");
            await Assert.ThrowsAnyAsync<Exception>(() => attempt);
        }
        finally
        {
            await cancellation.CancelAsync();
            listener.Stop();
            foreach (var client in accepted)
            {
                client.Dispose();
            }

            if (attempt is not null)
            {
                // The provider must not be disposed under a running attempt, which still has to release the lock.
                await Task.WhenAny(attempt, Task.Delay(TimeSpan.FromSeconds(10), CancellationToken.None));
                _ = attempt.Exception;
            }

            await provider.DisposeAsync();
        }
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

    private static async Task AcceptAndStaySilent(TcpListener listener, ConcurrentBag<TcpClient> accepted)
    {
        try
        {
            while (true)
            {
                accepted.Add(await listener.AcceptTcpClientAsync());
            }
        }
        catch (Exception ex) when (ex is SocketException or ObjectDisposedException or InvalidOperationException)
        {
            // The listener was stopped.
        }
    }
}
