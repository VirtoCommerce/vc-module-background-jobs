using System;
using System.Collections.Concurrent;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Moq;
using VirtoCommerce.BackgroundJobs.Conformance;
using VirtoCommerce.BackgroundJobs.Core.Recurring;
using VirtoCommerce.BackgroundJobs.Data.Recurring;
using VirtoCommerce.Platform.Core.DistributedLock;
using VirtoCommerce.Platform.Core.Jobs;
using VirtoCommerce.Platform.Core.Security;
using VirtoCommerce.Platform.Core.Settings;
using Xunit;

namespace VirtoCommerce.BackgroundJobs.Tests;

public class RecurringJobsTests
{
    public class SamplePayload
    {
        public string Value { get; set; }
    }

    private sealed class SampleHandler : IBackgroundJobHandler<SamplePayload>
    {
        public Task Execute(SamplePayload payload, IJobExecutionContext context, CancellationToken cancellationToken = default)
            => Task.CompletedTask;
    }

    [Fact]
    public void AddRecurringJob_Registers_Handler_And_Registration()
    {
        var services = new ServiceCollection();

        services.AddRecurringJob<SampleHandler, SamplePayload>(schedule => schedule
            .WithId("sample")
            .WithCron("0 2 * * *")
            .WithQueue("maintenance"));

        using var provider = services.BuildServiceProvider();

        Assert.NotNull(provider.GetService<IBackgroundJobHandler<SamplePayload>>());

        var registration = Assert.Single(provider.GetServices<RecurringJobRegistration>());
        Assert.Equal("sample", registration.Id);
        Assert.Equal("0 2 * * *", registration.CronExpression);
        Assert.Null(registration.EnablerSetting);
    }

    [Fact]
    public void AddRecurringJob_WithoutSchedule_Throws()
    {
        var services = new ServiceCollection();

        Assert.Throws<InvalidOperationException>(() =>
            services.AddRecurringJob<SampleHandler, SamplePayload>(schedule => schedule.WithId("no-schedule")));
    }

    [Fact]
    public void AddRecurringJob_Infers_Payload_From_Handler()
    {
        var services = new ServiceCollection();

        services.AddRecurringJob<SampleHandler>(schedule => schedule.WithId("inferred").WithCron("0 2 * * *"));

        using var provider = services.BuildServiceProvider();

        Assert.IsType<SampleHandler>(provider.GetService<IBackgroundJobHandler<SamplePayload>>());
        var registration = provider.GetServices<RecurringJobRegistration>().Single();
        Assert.Equal("inferred", registration.Id);
    }

    [Fact]
    public void AddRecurringJob_WithBothCronAndSettings_Throws()
    {
        var services = new ServiceCollection();
        var enabler = new SettingDescriptor { Name = "Enable" };
        var cron = new SettingDescriptor { Name = "Cron" };

        // WithCron and FromSettings are mutually exclusive.
        Assert.Throws<InvalidOperationException>(() =>
            services.AddRecurringJob<SampleHandler, SamplePayload>(schedule => schedule
                .WithId("both")
                .WithCron("0 2 * * *")
                .FromSettings(enabler, cron)));
    }

    [Fact]
    public async Task Registration_Trigger_Enqueues_Payload_On_Configured_Queue()
    {
        var services = new ServiceCollection();
        services.AddRecurringJob<SampleHandler, SamplePayload>(schedule => schedule
            .WithId("sample")
            .WithCron("0 2 * * *")
            .WithQueue("maintenance"));

        using var provider = services.BuildServiceProvider();
        var registration = provider.GetServices<RecurringJobRegistration>().Single();

        SamplePayload capturedPayload = null;
        EnqueueOptions capturedOptions = null;
        var backgroundJob = new Mock<IBackgroundJob>();
        backgroundJob
            // The recurring trigger now enqueues handler-explicit (Enqueue<THandler>), so capture that overload.
            .Setup(x => x.Enqueue<SampleHandler>(It.IsAny<object>(), It.IsAny<EnqueueOptions>(), It.IsAny<CancellationToken>()))
            .Callback<object, EnqueueOptions, CancellationToken>((payload, options, _) =>
            {
                capturedPayload = (SamplePayload)payload;
                capturedOptions = options;
            })
            .ReturnsAsync("job-1");

        await registration.Trigger(backgroundJob.Object, TestContext.Current.CancellationToken);

        Assert.NotNull(capturedPayload);
        Assert.Equal("maintenance", capturedOptions?.Queue);
    }

    [Fact]
    public async Task Registration_Trigger_Enqueues_Factory_Payload_With_Parameters()
    {
        var services = new ServiceCollection();
        services.AddRecurringJob<SampleHandler, SamplePayload>(
            () => new SamplePayload { Value = "configured" },
            schedule => schedule.WithId("sample").WithCron("0 2 * * *"));

        using var provider = services.BuildServiceProvider();
        var registration = provider.GetServices<RecurringJobRegistration>().Single();

        SamplePayload capturedPayload = null;
        var backgroundJob = new Mock<IBackgroundJob>();
        backgroundJob
            // The recurring trigger now enqueues handler-explicit (Enqueue<THandler>), so capture that overload.
            .Setup(x => x.Enqueue<SampleHandler>(It.IsAny<object>(), It.IsAny<EnqueueOptions>(), It.IsAny<CancellationToken>()))
            .Callback<object, EnqueueOptions, CancellationToken>((payload, _, _) => capturedPayload = (SamplePayload)payload)
            .ReturnsAsync("job-1");

        await registration.Trigger(backgroundJob.Object, TestContext.Current.CancellationToken);

        Assert.NotNull(capturedPayload);
        Assert.Equal("configured", capturedPayload.Value); // parameters flow through to each occurrence
    }

    [Fact]
    public async Task Registration_Trigger_Enqueues_Value_Payload_With_Parameters()
    {
        var services = new ServiceCollection();
        // Value overload: pass the configured payload directly, no factory.
        services.AddRecurringJob<SampleHandler, SamplePayload>(
            new SamplePayload { Value = "configured" },
            schedule => schedule.WithId("sample").WithCron("0 2 * * *"));

        using var provider = services.BuildServiceProvider();
        var registration = provider.GetServices<RecurringJobRegistration>().Single();

        SamplePayload capturedPayload = null;
        var backgroundJob = new Mock<IBackgroundJob>();
        backgroundJob
            .Setup(x => x.Enqueue<SampleHandler>(It.IsAny<object>(), It.IsAny<EnqueueOptions>(), It.IsAny<CancellationToken>()))
            .Callback<object, EnqueueOptions, CancellationToken>((payload, _, _) => capturedPayload = (SamplePayload)payload)
            .ReturnsAsync("job-1");

        await registration.Trigger(backgroundJob.Object, TestContext.Current.CancellationToken);

        Assert.NotNull(capturedPayload);
        Assert.Equal("configured", capturedPayload.Value);
    }

    [Fact]
    public async Task Registration_Trigger_Parameterless_Enqueues_NonNull_Payload()
    {
        var services = new ServiceCollection();
        services.AddRecurringJob<SampleHandler, SamplePayload>(schedule => schedule.WithId("sample").WithCron("0 2 * * *"));

        using var provider = services.BuildServiceProvider();
        var registration = provider.GetServices<RecurringJobRegistration>().Single();

        SamplePayload capturedPayload = null;
        var backgroundJob = new Mock<IBackgroundJob>();
        backgroundJob
            // The recurring trigger now enqueues handler-explicit (Enqueue<THandler>), so capture that overload.
            .Setup(x => x.Enqueue<SampleHandler>(It.IsAny<object>(), It.IsAny<EnqueueOptions>(), It.IsAny<CancellationToken>()))
            .Callback<object, EnqueueOptions, CancellationToken>((payload, _, _) => capturedPayload = (SamplePayload)payload)
            .ReturnsAsync("job-1");

        await registration.Trigger(backgroundJob.Object, TestContext.Current.CancellationToken);

        Assert.NotNull(capturedPayload); // AbstractTypeFactory-created default instance
    }

    [Fact]
    public void AddRecurringJob_WithEnabledFalse_MarksRegistrationDisabled()
    {
        var services = new ServiceCollection();

        services.AddRecurringJob<SampleHandler, SamplePayload>(schedule => schedule
            .WithId("lockout")
            .WithCron("0 2 * * *")
            .WithEnabled(false));

        using var provider = services.BuildServiceProvider();

        var registration = provider.GetServices<RecurringJobRegistration>().Single();
        Assert.False(registration.Enabled);
    }

    [Fact]
    public async Task Applier_RemovesDisabledFixedCronJob_AndSchedulesEnabledOne()
    {
        var enabled = new RecurringJobRegistration
        {
            Id = "on",
            CronExpression = "0 2 * * *",
            Enabled = true,
            Trigger = (_, _) => Task.CompletedTask,
        };
        var disabled = new RecurringJobRegistration
        {
            Id = "off",
            CronExpression = "0 2 * * *",
            Enabled = false,
            Trigger = (_, _) => Task.CompletedTask,
        };

        var services = new ServiceCollection();
        services.AddSingleton(Mock.Of<ISettingsManager>());
        using var provider = services.BuildServiceProvider();

        // The applier is a BackgroundService: the runtime may schedule ExecuteAsync on the thread pool rather than
        // run it inline in StartAsync (this differs by OS/runtime). So record the scheduler calls and signal once
        // both registrations have been applied, then WAIT for that signal — don't assume StartAsync finished the work.
        var calls = new ConcurrentQueue<string>();
        var applied = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        void Record(string entry)
        {
            calls.Enqueue(entry);
            if (calls.Count >= 2)
            {
                applied.TrySetResult();
            }
        }

        var scheduler = new Mock<IRecurringJobScheduler>();
        scheduler
            .Setup(x => x.AddOrUpdate(It.IsAny<RecurringJobRegistration>(), It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .Returns((RecurringJobRegistration r, string cron, CancellationToken _) => { Record($"add:{r.Id}:{cron}"); return Task.CompletedTask; });
        scheduler
            .Setup(x => x.Remove(It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .Returns((string id, CancellationToken _) => { Record($"remove:{id}"); return Task.CompletedTask; });

        var applier = new RecurringJobsApplier(
            [enabled, disabled], provider, NullLogger<RecurringJobsApplier>.Instance, scheduler.Object);

        await applier.StartAsync(CancellationToken.None);
        await applied.Task.WaitAsync(TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken);
        await applier.StopAsync(CancellationToken.None);

        // Enabled fixed-cron job is scheduled; disabled one is removed (clears any leftover from a previous run).
        Assert.Contains("add:on:0 2 * * *", calls);
        Assert.Contains("remove:off", calls);
        Assert.DoesNotContain(calls, c => c.StartsWith("add:off", StringComparison.Ordinal));
    }

    [Fact]
    public async Task Scheduler_EnqueueRefusedForSize_DoesNotRetryWithoutAPause()
    {
        var attempts = 0;
        var attempted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var registration = new RecurringJobRegistration
        {
            Id = "too-large",
            Trigger = (_, _) =>
            {
                Interlocked.Increment(ref attempts);
                attempted.TrySetResult();

                return Task.FromException(new JobPayloadTooLargeException(1, new InvalidOperationException()));
            },
        };

        var services = new ServiceCollection();
        services.AddSingleton<IRecurringJobStateStore, InMemoryRecurringJobStateStore>();
        services.AddSingleton(Mock.Of<IBackgroundJob>());
        services.AddSingleton(Mock.Of<IUserNameResolver>());
        using var provider = services.BuildServiceProvider();
        using var scheduler = new GenericRecurringJobScheduler(
            provider, new ConformanceNoLockService(), NullLogger<GenericRecurringJobScheduler>.Instance);

        // Due every second, while a failed enqueue waits 10 s: a second attempt within 500 ms is a retry without a pause.
        await scheduler.AddOrUpdate(registration, "* * * * * *", TestContext.Current.CancellationToken);
        await scheduler.StartAsync(CancellationToken.None);
        await attempted.Task.WaitAsync(TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken);
        await Task.Delay(TimeSpan.FromMilliseconds(500), TestContext.Current.CancellationToken);
        await scheduler.StopAsync(CancellationToken.None);

        Assert.Equal(1, attempts);
    }

    [Fact]
    public async Task Scheduler_LockStoreUnavailable_DoesNotRetryWithoutAPause()
    {
        var attempts = 0;
        var attempted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var registration = new RecurringJobRegistration
        {
            Id = "no-lock-store",
            Trigger = (_, _) => Task.CompletedTask,
        };

        var distributedLock = new Mock<IDistributedLockService>();
        distributedLock
            .Setup(x => x.ExecuteAsync(It.IsAny<string>(), It.IsAny<Func<Task<bool>>>(), It.IsAny<TimeSpan?>(), It.IsAny<TimeSpan?>(),
                It.IsAny<TimeSpan?>(), It.IsAny<CancellationToken?>()))
            .Callback(() =>
            {
                Interlocked.Increment(ref attempts);
                attempted.TrySetResult();
            })
            .ThrowsAsync(new DistributedLockUnavailableException());

        using var provider = new ServiceCollection().BuildServiceProvider();
        using var scheduler = new GenericRecurringJobScheduler(
            provider, distributedLock.Object, NullLogger<GenericRecurringJobScheduler>.Instance);

        // Due every second, while an unavailable lock store is retried after 10 s: a second attempt within 500 ms is a
        // retry without a pause.
        await scheduler.AddOrUpdate(registration, "* * * * * *", TestContext.Current.CancellationToken);
        await scheduler.StartAsync(CancellationToken.None);
        await attempted.Task.WaitAsync(TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken);
        await Task.Delay(TimeSpan.FromMilliseconds(500), TestContext.Current.CancellationToken);
        await scheduler.StopAsync(CancellationToken.None);

        Assert.Equal(1, attempts);
    }

    [Fact]
    public async Task InMemoryStateStore_Tracks_LastOccurrence()
    {
        var store = new InMemoryRecurringJobStateStore();

        Assert.Null(await store.GetLastOccurrence("job", TestContext.Current.CancellationToken));

        var occurrence = new DateTime(2026, 6, 18, 2, 0, 0, DateTimeKind.Utc);
        await store.SetLastOccurrence("job", occurrence, TestContext.Current.CancellationToken);

        Assert.Equal(occurrence, await store.GetLastOccurrence("job", TestContext.Current.CancellationToken));
    }
}
