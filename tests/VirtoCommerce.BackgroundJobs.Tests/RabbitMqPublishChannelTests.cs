#nullable enable
using System;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Moq;
using RabbitMQ.Client;
using VirtoCommerce.BackgroundJobs.RabbitMQ;
using Xunit;

namespace VirtoCommerce.BackgroundJobs.Tests;

public class RabbitMqPublishChannelTests
{
    [Fact]
    public async Task RunAsync_OperationNeverCompletes_EndsAtTheLimitAndTheNextUsesANewChannel()
    {
        var ct = TestContext.Current.CancellationToken;
        var abandoned = Mock.Of<IChannel>(x => x.IsOpen);
        var fresh = Mock.Of<IChannel>(x => x.IsOpen);
        var provider = new Mock<IRabbitMqConnectionProvider>();
        provider.SetupSequence(x => x.CreateChannelAsync(It.IsAny<CreateChannelOptions?>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(abandoned)
            .ReturnsAsync(fresh);
        var publishChannel = new RabbitMqPublishChannel(provider.Object, NullLogger.Instance, TimeSpan.FromMilliseconds(100));

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => publishChannel
            .RunAsync((_, token) => Task.Delay(Timeout.Infinite, token))
            .WaitAsync(TimeSpan.FromSeconds(5), ct));

        IChannel? used = null;
        await publishChannel.RunAsync((channel, _) =>
        {
            used = channel;

            return Task.CompletedTask;
        });

        Assert.Same(fresh, used);
    }
}
