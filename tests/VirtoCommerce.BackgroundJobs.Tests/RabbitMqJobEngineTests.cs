#nullable enable
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Moq;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using RabbitMQ.Client.Exceptions;
using VirtoCommerce.BackgroundJobs;
using VirtoCommerce.BackgroundJobs.Core.Cancellation;
using VirtoCommerce.BackgroundJobs.Core.Models;
using VirtoCommerce.BackgroundJobs.RabbitMQ;
using VirtoCommerce.Platform.Core.Jobs;
using Xunit;

namespace VirtoCommerce.BackgroundJobs.Tests;

/// <summary>
/// Broker-free unit tests for the RabbitMQ engine's contract behavior, publishing over a fake channel. Consuming
/// and a real publish require a live broker and are covered by integration testing, not here.
/// </summary>
public class RabbitMqJobEngineTests
{
    private static RabbitMqJobEngine CreateEngine(IJobCancellationStore? cancellationStore = null) =>
        new(Mock.Of<IRabbitMqConnectionProvider>(),
            Mock.Of<ILogger<RabbitMqJobEngine>>(),
            cancellationStore ?? Mock.Of<IJobCancellationStore>());

    [Fact]
    public async Task Enqueue_PeerRefusesThePublishForSize_ReportsThePayloadAsTooLarge()
    {
        var close = PeerClose(406, 60, 40);
        var engine = CreateEngine(new FakeChannel { PublishFails = _ => close });

        var refusal = await Assert.ThrowsAsync<JobPayloadTooLargeException>(() => engine.Enqueue(Envelope("a"), new EnqueueOptions(), TestContext.Current.CancellationToken));

        Assert.Same(close, refusal.InnerException);
    }

    [Fact]
    public async Task Enqueue_PeerClosesTheChannelForAnotherReason_RethrowsIt()
    {
        var close = PeerClose(406, 50, 10);
        var engine = CreateEngine(new FakeChannel { DeclareFails = close });

        var thrown = await Assert.ThrowsAnyAsync<Exception>(() => engine.Enqueue(Envelope("a"), new EnqueueOptions(), TestContext.Current.CancellationToken));

        Assert.Same(close, thrown);
    }

    [Fact]
    public async Task EnqueueBatch_LargestMessageRefusedForSize_PublishesNothingElse()
    {
        var channel = new FakeChannel { PublishFails = body => body.Length > 1000 ? PeerClose(406, 60, 40) : null };
        var engine = CreateEngine(channel);

        await Assert.ThrowsAsync<JobPayloadTooLargeException>(() => engine.EnqueueBatch(
            [Envelope("a"), Envelope(new string('b', 2000)), Envelope("c")], new EnqueueOptions(), TestContext.Current.CancellationToken));

        Assert.Single(channel.Published);
    }

    [Fact]
    public async Task EnqueueBatch_LargestMessageNotFirst_ReturnsIdsInInputOrder()
    {
        var channel = new FakeChannel();
        var engine = CreateEngine(channel);
        var payloads = new[] { "first", new string('b', 2000), "third" };

        var ids = await engine.EnqueueBatch(payloads.Select(Envelope).ToList(), new EnqueueOptions(), TestContext.Current.CancellationToken);

        var publishedIds = payloads.Select(payload => channel.Published.Single(x => x.Body.Contains(payload, StringComparison.Ordinal)).MessageId);
        Assert.Equal(publishedIds, ids);
    }

    [Fact]
    public async Task Enqueue_AfterChannelReplaced_DeclaresTheQueueAgain()
    {
        var first = new FakeChannel();
        var second = new FakeChannel();
        var engine = CreateEngine(first, second);
        await engine.Enqueue(Envelope("a"), new EnqueueOptions(), TestContext.Current.CancellationToken);
        first.Mock.SetupGet(x => x.IsOpen).Returns(false);

        await engine.Enqueue(Envelope("b"), new EnqueueOptions(), TestContext.Current.CancellationToken);

        Assert.Equal(["declare default", "publish default"], second.Operations);
    }

    [Fact]
    public void ProviderName_Is_RabbitMQ()
    {
        var engine = CreateEngine();

        Assert.Equal("RabbitMQ", engine.ProviderName);
    }

    [Fact]
    public async Task GetStatus_Returns_Null_Because_No_Ledger()
    {
        var engine = CreateEngine();

        var status = await engine.GetStatus("job-1", TestContext.Current.CancellationToken);

        // RabbitMQ keeps no job ledger, so every id is unknown — GetStatus returns null (the IJobEngine unknown
        // signal). The monitoring API maps null to a completed job so status pollers stop instead of hanging forever.
        Assert.Null(status);
    }

    [Fact]
    public void SupportsCancellation_Is_True()
    {
        var engine = CreateEngine();

        Assert.True(engine.SupportsCancellation);
    }

    [Fact]
    public async Task Delete_Records_Cooperative_Cancel_And_Returns_True()
    {
        // RabbitMQ can't recall a published message, so Delete records a cancel request in the shared store (the
        // consumer honors it) and reports the request accepted.
        var store = new Mock<IJobCancellationStore>();
        var engine = CreateEngine(store.Object);

        var deleted = await engine.Delete("job-1", TestContext.Current.CancellationToken);

        Assert.True(deleted);
        store.Verify(x => x.RequestCancel("job-1", It.IsAny<CancellationToken>()), Times.Once);
    }

    private static RabbitMqJobEngine CreateEngine(params FakeChannel[] channels)
    {
        var provider = new Mock<IRabbitMqConnectionProvider>();
        var next = new Queue<FakeChannel>(channels);
        provider.Setup(x => x.CreateChannelAsync(It.IsAny<CreateChannelOptions?>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(() => next.Dequeue().Mock.Object);

        return new RabbitMqJobEngine(provider.Object, Mock.Of<ILogger<RabbitMqJobEngine>>(), Mock.Of<IJobCancellationStore>());
    }

    private static JobEnvelope Envelope(string payload) => new()
    {
        JobType = "t",
        PayloadType = "t",
        PayloadJson = payload,
    };

    private static OperationInterruptedException PeerClose(ushort replyCode, ushort classId, ushort methodId) =>
        new(new ShutdownEventArgs(ShutdownInitiator.Peer, replyCode, "PRECONDITION_FAILED", classId, methodId));

    private sealed class FakeChannel
    {
        public Mock<IChannel> Mock { get; } = new();
        public List<(string MessageId, string Body)> Published { get; } = [];
        public List<string> Operations { get; } = [];
        public Func<ReadOnlyMemory<byte>, Exception?> PublishFails { get; set; } = _ => null;
        public Exception? DeclareFails { get; set; }

        public FakeChannel()
        {
            Mock.SetupGet(x => x.IsOpen).Returns(true);

            Mock.Setup(x => x.QueueDeclareAsync(It.IsAny<string>(), It.IsAny<bool>(), It.IsAny<bool>(), It.IsAny<bool>(),
                    It.IsAny<IDictionary<string, object?>?>(), It.IsAny<bool>(), It.IsAny<bool>(), It.IsAny<CancellationToken>()))
                .Returns((string queue, bool _, bool _, bool _, IDictionary<string, object?>? _, bool _, bool _, CancellationToken _) =>
                {
                    Operations.Add($"declare {queue}");

                    return DeclareFails is null
                        ? Task.FromResult(new QueueDeclareOk("default", 0, 0))
                        : Task.FromException<QueueDeclareOk>(DeclareFails);
                });

            Mock.Setup(x => x.BasicPublishAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<bool>(), It.IsAny<BasicProperties>(),
                    It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<CancellationToken>()))
                .Returns((string _, string routingKey, bool _, BasicProperties properties, ReadOnlyMemory<byte> body, CancellationToken _) =>
                {
                    Operations.Add($"publish {routingKey}");
                    Published.Add((properties.MessageId!, Encoding.UTF8.GetString(body.Span)));
                    var failure = PublishFails(body);

                    return failure is null ? ValueTask.CompletedTask : ValueTask.FromException(failure);
                });
        }
    }
}
