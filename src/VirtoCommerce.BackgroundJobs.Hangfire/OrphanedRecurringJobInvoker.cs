#nullable enable
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;

namespace VirtoCommerce.BackgroundJobs.Hangfire;

/// <summary>
/// The <see cref="IRecurringJobInvoker"/> for an instance where Hangfire runs but another engine is active: a schedule
/// that still calls it was written by an instance with the Hangfire provider. The active engine schedules the job itself,
/// so nothing is enqueued; the schedule stays, because an instance that uses Hangfire may still need it.
/// </summary>
public sealed class OrphanedRecurringJobInvoker : IRecurringJobInvoker
{
    private readonly ILogger<OrphanedRecurringJobInvoker> _logger;

    public OrphanedRecurringJobInvoker(ILogger<OrphanedRecurringJobInvoker> logger)
    {
        _logger = logger;
    }

    public Task Run(string recurringJobId)
    {
        _logger.LogDebug("Nothing enqueued for the Hangfire schedule of recurring job '{JobId}': another engine schedules it.", recurringJobId);

        return Task.CompletedTask;
    }
}
