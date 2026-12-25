#nullable enable
using System;
using System.Collections.Generic;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Moq;
using Newtonsoft.Json;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using RabbitMQ.Client.Exceptions;
using VirtoCommerce.BackgroundJobs.Core;
using VirtoCommerce.BackgroundJobs.Core.Cancellation;
using VirtoCommerce.BackgroundJobs.Core.Models;
using VirtoCommerce.BackgroundJobs.Data.Cancellation;
using VirtoCommerce.BackgroundJobs.RabbitMQ;
using VirtoCommerce.Platform.Core.Jobs;
using VirtoCommerce.Platform.Core.PushNotifications;
using Xunit;

namespace VirtoCommerce.BackgroundJobs.Tests;

/// <summary>
/// Drives <see cref="RabbitMqJobConsumer"/> through a fake channel to see what becomes of a delivery: its ack or nack,
/// the retry and dead-letter copies and the job's cancellation flag.
/// </summary>
public sealed class RabbitMqJobConsumerTests
{
    private const string _jobId = "job-1";

    [Fact]
    public async Task Delivery_FailedAttemptWithRetryPublished_AckFails_KeepsCancelFlagAndDiscardsRedelivery()
    {
        var ct = TestContext.Current.CancellationToken;
        var store = new InMemoryJobCancellationStore();
        var dispatcher = new FailingDispatcher(onDispatch: () => store.RequestCancel(_jobId));
        var channel = new FakeChannel { AckThrows = true };
        await using var host = await ConsumerHost.StartAsync(channel, dispatcher, store, ct);

        // Attempt 1 of 4 fails after a cancel was requested: the retry is published, then the ack of the original fails.
        await host.DeliverAsync(deliveryTag: 1, attempt: 1, ct);

        Assert.Equal(1, dispatcher.Runs);
        Assert.Equal(1, channel.Published);
        Assert.True(await store.IsCancelRequested(_jobId, ct), "the retry and the redelivery of the original still have to find the flag.");

        // The broker redelivers the original, and the retry arrives: both are discarded, neither runs the handler.
        channel.AckThrows = false;
        await host.DeliverAsync(deliveryTag: 2, attempt: 1, ct);
        await host.DeliverAsync(deliveryTag: 3, attempt: 2, ct);

        Assert.Equal(1, dispatcher.Runs);
        Assert.Equal(2, channel.Acked);
        Assert.True(await store.IsCancelRequested(_jobId, ct), "a discard leaves the flag: more deliveries of the job may follow.");
    }

    [Fact]
    public async Task Delivery_FinalFailure_Acked_ClearsCancelFlag()
    {
        var ct = TestContext.Current.CancellationToken;
        var store = new InMemoryJobCancellationStore();
        var dispatcher = new FailingDispatcher(onDispatch: () => store.RequestCancel(_jobId));
        var channel = new FakeChannel();
        await using var host = await ConsumerHost.StartAsync(channel, dispatcher, store, ct);

        // Attempt 4 is the last of 4 (3 retries): dead-lettered, original acked, no follow-up the flag could be needed by.
        await host.DeliverAsync(deliveryTag: 1, attempt: 4, ct);

        Assert.Equal(1, channel.Acked);
        Assert.False(await store.IsCancelRequested(_jobId, ct));
    }

    [Fact]
    public async Task Delivery_FinalFailure_DeadLettered_AckFails_KeepsCancelFlagAndDiscardsRedelivery()
    {
        var ct = TestContext.Current.CancellationToken;
        var store = new InMemoryJobCancellationStore();
        var dispatcher = new FailingDispatcher(onDispatch: () => store.RequestCancel(_jobId));
        var channel = new FakeChannel { AckThrows = true };
        await using var host = await ConsumerHost.StartAsync(channel, dispatcher, store, ct);

        // Attempt 4 is the last of 4: dead-lettered, then the ack of the original fails.
        await host.DeliverAsync(deliveryTag: 1, attempt: 4, ct);

        Assert.Equal(1, dispatcher.Runs);
        Assert.Equal(1, channel.Published);
        Assert.True(await store.IsCancelRequested(_jobId, ct), "the broker redelivers the unacked original, which still has to find the flag.");

        channel.AckThrows = false;
        await host.DeliverAsync(deliveryTag: 2, attempt: 4, ct);

        Assert.Equal(1, dispatcher.Runs);
        Assert.Equal(1, channel.Acked);
    }

    [Fact]
    public async Task Delivery_RetryRefusedForSize_ReturnsTheOriginalFromAChannelTheRefusalDidNotClose()
    {
        var ct = TestContext.Current.CancellationToken;
        var delivery = new FakeChannel();
        var publishing = new FakeChannel
        {
            PublishFails = new OperationInterruptedException(
                new ShutdownEventArgs(ShutdownInitiator.Peer, 406, "PRECONDITION_FAILED", classId: 60, methodId: 40)),
        };
        await using var host = await ConsumerHost.StartAsync(delivery, new FailingDispatcher(() => Task.CompletedTask),
            new InMemoryJobCancellationStore(), ct, publishing, retryDelaySeconds: 1);

        await host.DeliverAsync(deliveryTag: 1, attempt: 1, ct);

        Assert.Equal(1, publishing.Published);
        Assert.Equal(0, delivery.Published);
        Assert.Equal([(1UL, true)], delivery.Nacked);
        Assert.Equal(0, delivery.Acked);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)] // the connection is lost and the client has not marked the channel closed yet
    public async Task Delivery_ChannelClosesWhileTheCopyWaits_PublishesNoCopy(bool onlyConnectionReadsClosed)
    {
        var ct = TestContext.Current.CancellationToken;
        var delivery = new FakeChannel();
        var publishing = new FakeChannel();
        publishing.Mock.Setup(x => x.QueueDeclareAsync(It.IsAny<string>(), It.IsAny<bool>(), It.IsAny<bool>(), It.IsAny<bool>(),
                It.IsAny<IDictionary<string, object?>?>(), It.IsAny<bool>(), It.IsAny<bool>(), It.IsAny<CancellationToken>()))
            .Returns(() =>
            {
                if (onlyConnectionReadsClosed)
                {
                    delivery.Connection.SetupGet(x => x.IsOpen).Returns(false);
                }
                else
                {
                    delivery.Mock.SetupGet(x => x.IsOpen).Returns(false);
                }

                return Task.FromResult(new QueueDeclareOk("delay", 0, 0));
            });
        await using var host = await ConsumerHost.StartAsync(delivery, new FailingDispatcher(() => Task.CompletedTask),
            new InMemoryJobCancellationStore(), ct, publishing, retryDelaySeconds: 1);

        await host.DeliverAsync(deliveryTag: 1, attempt: 1, ct);

        Assert.Equal(0, publishing.Published);
        Assert.Equal(0, delivery.Acked);
        Assert.Empty(delivery.Nacked);
    }

    [Fact]
    public async Task Subscription_CancelledByTheBroker_SubscribesAgain()
    {
        var ct = TestContext.Current.CancellationToken;
        var channel = new FakeChannel();
        var dispatcher = new FailingDispatcher(() => Task.CompletedTask);
        await using var host = await ConsumerHost.StartAsync(channel, dispatcher, new InMemoryJobCancellationStore(), ct);
        var cancelled = channel.Consumer!;

        await cancelled.HandleBasicCancelAsync("tag", ct);
        for (var i = 0; i < 400 && channel.Subscribed < 2; i++)
        {
            await Task.Delay(25, ct);
        }

        Assert.Equal(2, channel.Subscribed);
        Assert.NotSame(cancelled, channel.Consumer);
        await host.DeliverAsync(deliveryTag: 1, attempt: 1, ct);
        Assert.Equal(1, dispatcher.Runs);
    }

    [Fact]
    public async Task Subscription_FailsAfterACancel_ClosesTheChannel()
    {
        var ct = TestContext.Current.CancellationToken;
        var channel = new FakeChannel();
        await using var host = await ConsumerHost.StartAsync(channel, new FailingDispatcher(() => Task.CompletedTask),
            new InMemoryJobCancellationStore(), ct, publishChannel: new FakeChannel());
        channel.ConsumeFails = new TimeoutException("the broker did not answer");

        await channel.Consumer!.HandleBasicCancelAsync("tag", ct);
        for (var i = 0; i < 400 && channel.Disposed == 0; i++)
        {
            await Task.Delay(25, ct);
        }

        Assert.Equal(1, channel.Disposed);
    }

    [Fact]
    public async Task Subscription_SeveralQueues_StartsAfterEveryQueueIsDeclared()
    {
        var ct = TestContext.Current.CancellationToken;
        var channel = new FakeChannel();
        await using var host = await ConsumerHost.StartAsync(channel, new FailingDispatcher(() => Task.CompletedTask),
            new InMemoryJobCancellationStore(), ct, extraQueues: ["extra"]);

        Assert.Equal(["default", "extra"], channel.DeclaredAtFirstSubscribe);
    }

    [Fact]
    public async Task Subscription_QueuesDifferOnlyInCase_ConsumesBoth()
    {
        var ct = TestContext.Current.CancellationToken;
        var channel = new FakeChannel();
        await using var host = await ConsumerHost.StartAsync(channel, new FailingDispatcher(() => Task.CompletedTask),
            new InMemoryJobCancellationStore(), ct, extraQueues: ["Default"]);

        for (var i = 0; i < 400 && channel.SubscribedQueues.Count < 2; i++)
        {
            await Task.Delay(25, ct);
        }

        Assert.Equal(["default", "Default"], channel.SubscribedQueues);
    }

    private sealed class FailingDispatcher(Func<Task> onDispatch) : IJobDispatcher
    {
        public int Runs { get; private set; }

        public async Task Dispatch(JobEnvelope envelope, IJobExecutionContext context, CancellationToken cancellationToken = default)
        {
            Runs++;
            await onDispatch();

            throw new InvalidOperationException("handler failed");
        }
    }

    private sealed class FakeChannel
    {
        public Mock<IChannel> Mock { get; } = new();
        public Mock<IConnection> Connection { get; } = new();
        public IAsyncBasicConsumer? Consumer { get; private set; }
        public bool AckThrows { get; set; }
        public int Acked { get; private set; }
        public List<string> Declared { get; } = [];
        public List<string> SubscribedQueues { get; private set; } = [];
        public List<string>? DeclaredAtFirstSubscribe { get; private set; }
        public int Disposed { get; private set; }
        public Exception? ConsumeFails { get; set; }
        public int Published { get; private set; }
        public int Subscribed { get; private set; }
        public Exception? PublishFails { get; set; }
        public List<(ulong DeliveryTag, bool Requeue)> Nacked { get; } = [];

        public FakeChannel()
        {
            Mock.SetupGet(x => x.IsOpen).Returns(true);
            Connection.SetupGet(x => x.IsOpen).Returns(true);
            Connection.Setup(x => x.CreateChannelAsync(It.IsAny<CreateChannelOptions?>(), It.IsAny<CancellationToken>()))
                .ReturnsAsync(Mock.Object);

            Mock.Setup(x => x.QueueDeclareAsync(It.IsAny<string>(), It.IsAny<bool>(), It.IsAny<bool>(), It.IsAny<bool>(),
                    It.IsAny<IDictionary<string, object?>?>(), It.IsAny<bool>(), It.IsAny<bool>(), It.IsAny<CancellationToken>()))
                .Callback<string, bool, bool, bool, IDictionary<string, object?>?, bool, bool, CancellationToken>(
                    (queue, _, _, _, _, _, _, _) => Declared.Add(queue))
                .ReturnsAsync(new QueueDeclareOk("queue", 0, 0));

            Mock.Setup(x => x.BasicConsumeAsync(It.IsAny<string>(), It.IsAny<bool>(), It.IsAny<string>(), It.IsAny<bool>(), It.IsAny<bool>(),
                    It.IsAny<IDictionary<string, object?>?>(), It.IsAny<IAsyncBasicConsumer>(), It.IsAny<CancellationToken>()))
                .Callback<string, bool, string, bool, bool, IDictionary<string, object?>?, IAsyncBasicConsumer, CancellationToken>(
                    (queue, _, _, _, _, _, consumer, _) =>
                    {
                        DeclaredAtFirstSubscribe ??= [.. Declared];
                        SubscribedQueues = [.. SubscribedQueues, queue];
                        Consumer = consumer;
                        if (queue == "default")
                        {
                            Subscribed++;
                        }
                    })
                .Returns(() => ConsumeFails is null ? Task.FromResult("tag") : Task.FromException<string>(ConsumeFails));

            Mock.Setup(x => x.DisposeAsync())
                .Returns(() =>
                {
                    Disposed++;

                    return ValueTask.CompletedTask;
                });

            Mock.Setup(x => x.BasicAckAsync(It.IsAny<ulong>(), It.IsAny<bool>(), It.IsAny<CancellationToken>()))
                .Returns(() =>
                {
                    if (AckThrows)
                    {
                        throw new InvalidOperationException("ack failed: channel closed");
                    }

                    Acked++;

                    return ValueTask.CompletedTask;
                });

            Mock.Setup(x => x.BasicNackAsync(It.IsAny<ulong>(), It.IsAny<bool>(), It.IsAny<bool>(), It.IsAny<CancellationToken>()))
                .Callback<ulong, bool, bool, CancellationToken>((deliveryTag, _, requeue, _) => Nacked.Add((deliveryTag, requeue)))
                .Returns(ValueTask.CompletedTask);

            Mock.Setup(x => x.BasicPublishAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<bool>(), It.IsAny<BasicProperties>(),
                    It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<CancellationToken>()))
                .Returns(() =>
                {
                    Published++;

                    return PublishFails is null ? ValueTask.CompletedTask : ValueTask.FromException(PublishFails);
                });
        }
    }

    private sealed class ConsumerHost : IAsyncDisposable
    {
        private readonly RabbitMqJobConsumer _consumer;
        private readonly FakeChannel _channel;

        private ConsumerHost(RabbitMqJobConsumer consumer, FakeChannel channel)
        {
            _consumer = consumer;
            _channel = channel;
        }

        public static async Task<ConsumerHost> StartAsync(FakeChannel channel, IJobDispatcher dispatcher, IJobCancellationStore store, CancellationToken ct,
            FakeChannel? publishChannel = null, int retryDelaySeconds = 0, string[]? extraQueues = null)
        {
            var provider = new Mock<IRabbitMqConnectionProvider>();
            provider.Setup(x => x.GetConnectionAsync(It.IsAny<CancellationToken>()))
                .ReturnsAsync(channel.Connection.Object);
            // The provider opens the other channels: the publish one and the one that declares a queue again.
            provider.Setup(x => x.CreateChannelAsync(It.IsAny<CreateChannelOptions?>(), It.IsAny<CancellationToken>()))
                .ReturnsAsync((publishChannel ?? channel).Mock.Object);

            var consumer = new RabbitMqJobConsumer(
                provider.Object,
                dispatcher,
                new Mock<IPushNotificationManager>().Object,
                store,
                Options.Create(new RabbitMqOptions { RetryDelaySeconds = retryDelaySeconds, Queues = [.. extraQueues ?? []] }),
                Options.Create(new BackgroundJobsOptions { DefaultQueue = "default", MaxRetryAttempts = 3 }),
                NullLogger<RabbitMqJobConsumer>.Instance);

            await consumer.StartAsync(ct);

            // The consumer subscribes from its background loop: wait for it to hand its consumer to the channel.
            for (var i = 0; i < 400 && channel.Consumer is null; i++)
            {
                await Task.Delay(25, ct);
            }

            Assert.NotNull(channel.Consumer);

            return new ConsumerHost(consumer, channel);
        }

        public Task DeliverAsync(ulong deliveryTag, int attempt, CancellationToken ct)
        {
            var envelope = new JobEnvelope { JobType = "t", PayloadType = "t", PayloadJson = "{}", Attempt = attempt, Queue = "default" };
            var body = Encoding.UTF8.GetBytes(JsonConvert.SerializeObject(envelope, JobJsonSettings.Default));

            return _channel.Consumer!.HandleBasicDeliverAsync(
                "tag", deliveryTag, redelivered: false, exchange: string.Empty, routingKey: "default",
                new BasicProperties { MessageId = _jobId }, body, ct);
        }

        public async ValueTask DisposeAsync()
        {
            await _consumer.StopAsync(CancellationToken.None);
            _consumer.Dispose();
        }
    }
}
