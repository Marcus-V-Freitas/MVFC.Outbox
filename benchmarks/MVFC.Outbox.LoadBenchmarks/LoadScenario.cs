using System.Diagnostics;
using System.Globalization;
using System.Text.Json;
using Google.Api.Gax;
using Google.Cloud.PubSub.V1;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using MVFC.Outbox.Extensions;
using MVFC.Outbox.Messages;
using MVFC.Outbox.Persistence;
using MVFC.Outbox.Publishing;
using Testcontainers.PubSub;

namespace MVFC.Outbox.LoadBenchmarks;

internal static class LoadScenario
{
    private static readonly JsonSerializerOptions ReportJson = new JsonSerializerOptions { WriteIndented = true };

    internal static async Task RunAsync(int count, int trials, CancellationToken cancellationToken)
    {
        var infrastructure = new LoadInfrastructure();
        await using (infrastructure.ConfigureAwait(false))
        {
            var pubsub = new PubSubBuilder("gcr.io/google.com/cloudsdktool/google-cloud-cli:emulators").Build();
            await using (pubsub.ConfigureAwait(false))
            {
                await Task.WhenAll(infrastructure.StartAsync(cancellationToken), pubsub.StartAsync(cancellationToken)).ConfigureAwait(false);

                Environment.SetEnvironmentVariable("PUBSUB_EMULATOR_HOST", pubsub.GetEmulatorEndpoint());

                var publisher = await new PublisherServiceApiClientBuilder { EmulatorDetection = EmulatorDetection.EmulatorOnly }.BuildAsync(cancellationToken).ConfigureAwait(false);

                await publisher.CreateTopicAsync(TopicName.FromProjectTopic("outbox-load", "load-benchmark"), cancellationToken).ConfigureAwait(false);

                using var producer = LoadWorker.CreateHost(worker: false);

                var scope = producer.Services.CreateAsyncScope();
                await using (scope.ConfigureAwait(false))
                {
                    await scope.ServiceProvider.GetRequiredService<IOutboxSchemaInitializer>().InitializeAsync(cancellationToken).ConfigureAwait(false);
                }

                var directory = Path.GetFullPath(Path.Combine("benchmarks", "results", "load", DateTimeOffset.UtcNow.ToString("yyyyMMdd-HHmmss", CultureInfo.InvariantCulture)));

                Directory.CreateDirectory(directory);

                await File.WriteAllTextAsync(Path.Combine(directory, "environment.json"), JsonSerializer.Serialize(new
                {
                    Runtime = System.Runtime.InteropServices.RuntimeInformation.FrameworkDescription,
                    OS = System.Runtime.InteropServices.RuntimeInformation.OSDescription,
                    ProcessorCount = Environment.ProcessorCount,
                    SourceSha256 = SourceSnapshot.Compute(),
                    Provider = LoadDatabase.Provider,
                    DatabaseImage = LoadDatabase.Provider switch { "mysql" => "mysql:8.0", "mongo" or "mongoef" => "mongo:8.0", _ => "postgres:18.3" },
                    Broker = "Pub/Sub emulator (not production)",
                    SlotsPerReplica = Environment.GetEnvironmentVariable("OUTBOX_LOAD_SLOTS") ?? "4",
                    DiagnosticCase = Environment.GetEnvironmentVariable("OUTBOX_LOAD_CASE") ?? "default",
                    Transport = Environment.GetEnvironmentVariable("OUTBOX_LOAD_TRANSPORT") ?? "pubsub",
                    LeaseRenewal = Environment.GetEnvironmentVariable("OUTBOX_LOAD_RENEWAL") ?? "true",
                    QueryPlanCapture = Environment.GetEnvironmentVariable("OUTBOX_LOAD_EXPLAIN") == "true",
                    Messages = count,
                    Trials = trials,
                    Timing = "Fixed backlog; includes worker host startup, polling and confirmation; excludes container startup and seeding"
                }, ReportJson), cancellationToken).ConfigureAwait(false);

                await RunTrialsAsync(producer.Services, directory, count, trials, cancellationToken).ConfigureAwait(false);

                Console.WriteLine($"Reports: {directory}");
            }
        }
    }

    private static async Task RunTrialsAsync(IServiceProvider services, string directory, int count, int trials, CancellationToken cancellationToken)
    {
        if (string.Equals(Environment.GetEnvironmentVariable("OUTBOX_LOAD_INTERLEAVED"), "true", StringComparison.Ordinal))
        {
            await InterleavedTrials.RunAsync(directory, trials,
                (caseDirectory, trial, token) => RunTrialAsync(services, caseDirectory, new Trial(count, 4, trial), token), cancellationToken).ConfigureAwait(false);

            return;
        }

        foreach (var replicas in new[] { 1, 2, 4 })
        {
            for (var trial = 1; trial <= trials; trial++)
            {
                await RunTrialAsync(services, directory, new Trial(count, replicas, trial), cancellationToken).ConfigureAwait(false);
            }
        }
    }

    private static async Task RunTrialAsync(IServiceProvider services, string directory, Trial trial, CancellationToken cancellationToken)
    {
        var scope = services.CreateAsyncScope();
        await using (scope.ConfigureAwait(false))
        {
            var database = new LoadDatabase(scope.ServiceProvider);

            await database.ClearAsync(cancellationToken).ConfigureAwait(false);

            var messages = Enumerable.Range(0, trial.Count).Select(_ => new LoadMessage(Guid.NewGuid(), new string('x', 256))).ToArray();

            await scope.ServiceProvider.GetRequiredService<IOutboxPublisher>().ForEach(messages).To(LoadWorker.TopicId).EnqueueAsync(cancellationToken).ConfigureAwait(false);
            await database.CommitAsync(cancellationToken).ConfigureAwait(false);
            await database.ExplainClaimAsync(directory, trial, cancellationToken).ConfigureAwait(false);

            var workers = new List<(Process Process, string Directory)>();

            try
            {
                await StartWorkersAsync(workers, directory, trial, cancellationToken).ConfigureAwait(false);

                var initialDeadlocks = await database.DeadlocksAsync(cancellationToken).ConfigureAwait(false);

                var measurement = await MeasureAsync(database, workers, trial, cancellationToken).ConfigureAwait(false);
                var observation = new TrialObservation(directory, trial, measurement.Elapsed, measurement.LockSamples, initialDeadlocks, workers);

                await WriteReportAsync(database, observation, cancellationToken).ConfigureAwait(false);
            }
            finally
            {
                foreach (var process in workers.Select(worker => worker.Process))
                {
                    if (!process.HasExited)
                    {
                        process.Kill(entireProcessTree: true);
                        await process.WaitForExitAsync(CancellationToken.None).ConfigureAwait(false);
                    }

                    process.Dispose();
                }
            }
        }
    }

    private static async Task<(TimeSpan Elapsed, List<long> LockSamples)> MeasureAsync(LoadDatabase database, List<(Process Process, string Directory)> workers, Trial trial, CancellationToken cancellationToken)
    {
        var stopwatch = Stopwatch.StartNew();

        foreach (var worker in workers)
        {
            await File.WriteAllTextAsync(Path.Combine(worker.Directory, "start"), "start", cancellationToken);
        }

        var lockSamples = new List<long>();

        using var trialBudget = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);

        trialBudget.CancelAfter(TimeSpan.FromMinutes(2));

        while (await database.CountProcessedAsync(trialBudget.Token).ConfigureAwait(false) < trial.Count)
        {
            if (workers.Any(worker => worker.Process.HasExited))
            {
                throw new InvalidOperationException("A replica exited before the backlog was confirmed.");
            }

            var waiting = await database.LockWaitsAsync(trialBudget.Token).ConfigureAwait(false);

            if (waiting is { } value)
            {
                lockSamples.Add(value);
            }
            await Task.Delay(100, trialBudget.Token);
        }

        stopwatch.Stop();

        foreach (var worker in workers)
        {
            await File.WriteAllTextAsync(Path.Combine(worker.Directory, "stop"), "stop", cancellationToken);
            await worker.Process.WaitForExitAsync(trialBudget.Token);

            if (worker.Process.ExitCode != 0)
            {
                throw new InvalidOperationException($"Replica exited with {worker.Process.ExitCode}.");
            }
        }

        return (stopwatch.Elapsed, lockSamples);
    }

    private static async Task StartWorkersAsync(List<(Process Process, string Directory)> workers, string directory, Trial trial, CancellationToken cancellationToken)
    {
        for (var index = 0; index < trial.Replicas; index++)
        {
            var workerDirectory = Path.Combine(directory, $"{trial.Replicas}-{trial.Number}-{index}");

            Directory.CreateDirectory(workerDirectory);

            var start = new ProcessStartInfo(Path.GetFullPath(Path.Combine(System.Runtime.InteropServices.RuntimeEnvironment.GetRuntimeDirectory(), "..", "..", "..", OperatingSystem.IsWindows() ? "dotnet.exe" : "dotnet"))) { UseShellExecute = false, CreateNoWindow = true };

            start.ArgumentList.Add(typeof(LoadScenario).Assembly.Location);
            start.ArgumentList.Add("worker");
            start.ArgumentList.Add(workerDirectory);
            workers.Add((Process.Start(start) ?? throw new InvalidOperationException("Worker did not start."), workerDirectory));
        }

        using var readinessBudget = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);

        readinessBudget.CancelAfter(TimeSpan.FromSeconds(45));

        foreach (var worker in workers)
        {
            while (!File.Exists(Path.Combine(worker.Directory, "ready")))
            {
                if (worker.Process.HasExited)
                {
                    throw new InvalidOperationException($"Replica exited before readiness with {worker.Process.ExitCode}.");
                }

                await Task.Delay(25, readinessBudget.Token).ConfigureAwait(false);
            }
        }
    }

    private static async Task WriteReportAsync(LoadDatabase database, TrialObservation observation, CancellationToken cancellationToken)
    {
        var trial = observation.Trial;

        var records = await database.ReadAsync(cancellationToken).ConfigureAwait(false);

        var workers = observation.Workers.Select(worker => JsonSerializer.Deserialize<JsonElement>(File.ReadAllText(Path.Combine(worker.Directory, "metrics.json")))).ToArray();

        if (records.Count != trial.Count || records.Any(message => message.Status != OutboxStatus.Processed) ||
            workers.Sum(worker => worker.GetProperty("Processed").GetInt64()) != trial.Count)
        {
            throw new InvalidOperationException("Processed rows and worker confirmations do not match the seeded backlog.");
        }

        var latency = records.Select(message => (message.ProcessedAtUtc!.Value - message.CreatedAtUtc).TotalMilliseconds).Order().ToArray();

        var report = new
        {
            Provider = LoadDatabase.Provider,
            trial.Replicas,
            trial.Number,
            trial.Count,
            ElapsedSeconds = observation.Elapsed.TotalSeconds,
            ConfirmedPerSecond = trial.Count / observation.Elapsed.TotalSeconds,
            CreatedToProcessedMs = new { P50 = Percentile(latency, .50), P95 = Percentile(latency, .95), P99 = Percentile(latency, .99) },
            LockSamples = observation.LockSamples.Count,
            DatabaseLockSamplingSupported = observation.LockSamples.Count > 0,
            SamplesWithLockWait = observation.LockSamples.Count(value => value > 0),
            PeakWaitingSessions = observation.LockSamples.DefaultIfEmpty().Max(),
            Deadlocks = await database.DeadlocksAsync(cancellationToken).ConfigureAwait(false) - observation.InitialDeadlocks,
            PersistedFailureAttempts = records.Sum(message => message.RetryCount),
            WorkerMetrics = workers
        };

        var json = JsonSerializer.Serialize(report, ReportJson);

        await File.WriteAllTextAsync(Path.Combine(observation.Directory, $"replicas-{trial.Replicas}-trial-{trial.Number}.json"), json, cancellationToken).ConfigureAwait(false);
        Console.WriteLine(json);

    }
    private static double Percentile(double[] sorted, double percentile) => sorted[(int)Math.Ceiling(sorted.Length * percentile) - 1];

}
