using System;

namespace VirtoCommerce.BackgroundJobs;

/// <summary>
/// Thrown when the engine's broker refuses the job because its message is larger than the broker accepts. The same
/// message is refused on every attempt, so the caller has to shrink the payload.
/// </summary>
public sealed class JobPayloadTooLargeException : Exception
{
    public JobPayloadTooLargeException(long messageSize, Exception innerException)
        : base($"The job was refused: its message of {messageSize} bytes is larger than the broker accepts.", innerException)
    {
        MessageSize = messageSize;
    }

    /// <summary>The size of the refused message in bytes.</summary>
    public long MessageSize { get; }
}
