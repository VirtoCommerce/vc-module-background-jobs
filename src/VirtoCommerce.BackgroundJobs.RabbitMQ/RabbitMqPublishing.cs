using System;
using System.Threading;
using System.Threading.Tasks;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using RabbitMQ.Client.Exceptions;

namespace VirtoCommerce.BackgroundJobs.RabbitMQ;

internal static class RabbitMqPublishing
{
    private const ushort _preconditionFailed = 406;
    private const ushort _basicClassId = 60;
    private const ushort _publishMethodId = 40;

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
            ReplyCode: _preconditionFailed,
            ClassId: _basicClassId,
            MethodId: _publishMethodId,
        };
    }
}
