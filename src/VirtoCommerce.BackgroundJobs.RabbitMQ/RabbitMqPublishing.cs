using System;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Newtonsoft.Json;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using RabbitMQ.Client.Exceptions;
using VirtoCommerce.BackgroundJobs.Core;
using VirtoCommerce.BackgroundJobs.Core.Models;

namespace VirtoCommerce.BackgroundJobs.RabbitMQ;

internal static class RabbitMqPublishing
{
    private const ushort _basicClassId = 60;
    private const ushort _publishMethodId = 40;

    /// <summary>The message that carries a job.</summary>
    public static (BasicProperties Properties, byte[] Body) CreateJobMessage(JobEnvelope envelope, string jobId)
    {
        var properties = new BasicProperties
        {
            MessageId = jobId,
            Persistent = true,
            ContentType = "application/json",
        };
        var body = Encoding.UTF8.GetBytes(JsonConvert.SerializeObject(envelope, JobJsonSettings.Default));

        return (properties, body);
    }

    /// <summary>Publishes to a queue through the default exchange.</summary>
    /// <exception cref="JobPayloadTooLargeException">The broker refused the message for its size.</exception>
    public static async Task PublishToQueueAsync(this IChannel channel, string queue, BasicProperties properties, byte[] body,
        CancellationToken cancellationToken = default)
    {
        try
        {
            await channel.BasicPublishAsync(
                exchange: string.Empty,
                routingKey: queue,
                mandatory: false,
                basicProperties: properties,
                body: body,
                cancellationToken: cancellationToken);
        }
        catch (OperationInterruptedException ex) when (IsSizeRefusal(ex.ShutdownReason))
        {
            throw new JobPayloadTooLargeException(body.Length, ex);
        }
    }

    private static bool IsSizeRefusal(ShutdownEventArgs? reason)
    {
        return reason is
        {
            Initiator: ShutdownInitiator.Peer,
            ReplyCode: Constants.PreconditionFailed,
            ClassId: _basicClassId,
            MethodId: _publishMethodId,
        };
    }
}
