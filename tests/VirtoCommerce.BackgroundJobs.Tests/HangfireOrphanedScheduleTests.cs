#nullable enable
using System;
using System.Collections.Generic;
using System.Linq;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using Hangfire;
using Hangfire.AspNetCore;
using Hangfire.Logging;
using Hangfire.States;
using Hangfire.Storage;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Moq;
using VirtoCommerce.BackgroundJobs.Core.Recurring;
using VirtoCommerce.BackgroundJobs.Hangfire;
using VirtoCommerce.BackgroundJobs.Web;
using VirtoCommerce.Platform.Core.Jobs;
using Xunit;

namespace VirtoCommerce.BackgroundJobs.Tests;

/// <summary>
/// A recurring schedule persisted by the Hangfire provider, fired after the instance switched to another engine with
/// legacy Hangfire still on. Replaces Hangfire's process-wide statics, so it runs alone and puts them back.
/// </summary>
[Collection(GlobalJobFiltersCollection.Name)]
public sealed class HangfireOrphanedScheduleTests : IDisposable
{
    private const string _recurringJobId = "orphaned-job";

    private readonly List<object> _originalFilters = GlobalJobFilters.Filters.Select(x => x.Instance).ToList();
    private readonly ILogProvider? _originalLogProvider = ReadLogProvider();
    private readonly JobStorage? _originalStorage = ReadCurrentStorage();

    private sealed class SamplePayload;

    private sealed class SampleHandler : IBackgroundJobHandler<SamplePayload>
    {
        public Task Execute(SamplePayload payload, IJobExecutionContext context, CancellationToken cancellationToken = default)
            => Task.CompletedTask;
    }

    public HangfireOrphanedScheduleTests()
    {
        // An earlier conformance fixture can leave Hangfire's static log provider bound to a disposed host, and
        // AutomaticRetryAttribute takes its logger from it.
        LogProvider.SetCurrentLogProvider(new SilentLogProvider());
        ClearFilters();
    }

    private sealed class SilentLogProvider : ILogProvider
    {
        public ILog GetLogger(string name) => new Mock<ILog>().Object;
    }

    public void Dispose()
    {
        ClearFilters();
        foreach (var filter in _originalFilters)
        {
            GlobalJobFilters.Filters.Add(filter);
        }

        LogProvider.SetCurrentLogProvider(_originalLogProvider!);
        JobStorage.Current = _originalStorage!;
    }

    [Fact]
    public async Task PersistedSchedule_FiringUnderRabbitMq_IsRemovedWithoutEnqueue()
    {
        var config = new ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?>
            {
                ["VirtoCommerce:BackgroundJobs:Provider"] = "RabbitMQ",
                // A failing job reaches its final state at once instead of waiting for a retry.
                ["VirtoCommerce:BackgroundJobs:MaxRetryAttempts"] = "0",
            })
            .Build();

        var services = new ServiceCollection();
        services.AddLogging();
        new PlatformStartup { Logger = NullLogger.Instance }.ConfigureServices(services, config);
        services.AddRecurringJob<SampleHandler, SamplePayload>(schedule => schedule.WithId(_recurringJobId).WithCron("0 0 1 1 *"));

        var backgroundJob = new Mock<IBackgroundJob>();
        var jobEngine = new Mock<IJobEngine>();
        services.AddSingleton(backgroundJob.Object);
        services.AddSingleton(jobEngine.Object);

        await using var provider = services.BuildServiceProvider();
        var storage = provider.GetRequiredService<JobStorage>();
        var manager = new RecurringJobManager(storage);
        var registration = provider.GetServices<RecurringJobRegistration>().Single(x => x.Id == _recurringJobId);
        await new HangfireRecurringJobScheduler(manager).AddOrUpdate(registration, "0 0 1 1 *", TestContext.Current.CancellationToken);

        using var server = new BackgroundJobServer(
            new BackgroundJobServerOptions
            {
                Activator = new AspNetCoreJobActivator(provider.GetRequiredService<IServiceScopeFactory>()),
                WorkerCount = 1,
                ShutdownTimeout = TimeSpan.FromSeconds(5),
            },
            storage);
        var jobId = manager.TriggerJob(_recurringJobId);
        var state = await WaitForFinalState(storage, jobId);

        var error = state?.Data.TryGetValue("ExceptionMessage", out var message) == true ? message : null;
        Assert.True(
            state?.Name == SucceededState.StateName,
            $"Hangfire job state is '{state?.Name}': {error}");
        Assert.Empty(backgroundJob.Invocations);
        Assert.Empty(jobEngine.Invocations);
        using var connection = storage.GetConnection();
        Assert.DoesNotContain(connection.GetRecurringJobs(), x => x.Id == _recurringJobId);
    }

    // Returns the last state seen when the job does not finish in time.
    private static async Task<StateData?> WaitForFinalState(JobStorage storage, string jobId)
    {
        var deadline = DateTime.UtcNow.AddSeconds(20);
        while (true)
        {
            using var connection = storage.GetConnection();
            var state = connection.GetStateData(jobId);
            if (state?.Name == SucceededState.StateName || state?.Name == FailedState.StateName || DateTime.UtcNow > deadline)
            {
                return state;
            }

            await Task.Delay(100, TestContext.Current.CancellationToken);
        }
    }

    private static void ClearFilters()
    {
        foreach (var filter in GlobalJobFilters.Filters.Select(x => x.Instance).ToList())
        {
            GlobalJobFilters.Filters.Remove(filter);
        }
    }

    private static ILogProvider? ReadLogProvider()
    {
        var field = typeof(LogProvider).GetField("_currentLogProvider", BindingFlags.NonPublic | BindingFlags.Static);
        Assert.NotNull(field);

        return (ILogProvider?)field!.GetValue(null);
    }

    private static JobStorage? ReadCurrentStorage()
    {
        try
        {
            return JobStorage.Current;
        }
        catch (InvalidOperationException)
        {
            return null;
        }
    }
}
