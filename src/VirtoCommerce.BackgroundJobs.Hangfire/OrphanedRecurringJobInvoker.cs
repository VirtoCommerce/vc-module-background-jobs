#nullable enable
using System.Threading.Tasks;
using Hangfire;
using Microsoft.Extensions.Logging;

namespace VirtoCommerce.BackgroundJobs.Hangfire;

/// <summary>
/// The <see cref="IRecurringJobInvoker"/> for an instance where Hangfire runs but another engine is active: a schedule
/// that still calls it was persisted while Hangfire was the provider, so it is removed and nothing is enqueued.
/// </summary>
public sealed class OrphanedRecurringJobInvoker : IRecurringJobInvoker
{
    private readonly IRecurringJobManager _recurringJobManager;
    private readonly ILogger<OrphanedRecurringJobInvoker> _logger;

    public OrphanedRecurringJobInvoker(IRecurringJobManager recurringJobManager, ILogger<OrphanedRecurringJobInvoker> logger)
    {
        _recurringJobManager = recurringJobManager;
        _logger = logger;
    }

    public Task Run(string recurringJobId)
    {
        _recurringJobManager.RemoveIfExists(recurringJobId);
        _logger.LogInformation("Removed the Hangfire schedule of recurring job '{JobId}': another engine schedules it now.", recurringJobId);

        return Task.CompletedTask;
    }
}
