using System.Text.Json;

namespace MVFC.Outbox.LoadBenchmarks;

internal static class InterleavedTrials
{
    private static readonly DiagnosticCase[] _cases =
    [
        new DiagnosticCase("baseline", "pubsub", "true"),
        new DiagnosticCase("noop", "noop", "true"),
        new DiagnosticCase("renewal-off", "pubsub", "false")
    ];

    internal static async Task RunAsync(string directory, int trials, Func<string, int, CancellationToken, Task> run, CancellationToken cancellationToken)
    {
        var environmentPath = Path.Combine(directory, "environment.json");

        var environment = JsonSerializer.Deserialize<Dictionary<string, object?>>(await File.ReadAllTextAsync(environmentPath, cancellationToken).ConfigureAwait(false))!;

        for (var trial = 1; trial <= trials; trial++)
        {
            for (var index = 0; index < _cases.Length; index++)
            {
                var scenario = _cases[(index + trial - 1) % _cases.Length];

                Environment.SetEnvironmentVariable("OUTBOX_LOAD_CASE", scenario.Name);
                Environment.SetEnvironmentVariable("OUTBOX_LOAD_TRANSPORT", scenario.Transport);
                Environment.SetEnvironmentVariable("OUTBOX_LOAD_RENEWAL", scenario.Renewal);

                var caseDirectory = Path.Combine(directory, scenario.Name);

                Directory.CreateDirectory(caseDirectory);
                environment["DiagnosticCase"] = scenario.Name;
                environment["Transport"] = scenario.Transport;
                environment["LeaseRenewal"] = scenario.Renewal;
                environment["SharedContainers"] = true;
                environment["Order"] = "Rotating baseline/noop/renewal-off; four replicas, four slots each";

                await File.WriteAllTextAsync(Path.Combine(caseDirectory, "environment.json"), JsonSerializer.Serialize(environment), cancellationToken).ConfigureAwait(false);
                await run(caseDirectory, trial, cancellationToken).ConfigureAwait(false);
            }
        }
    }
}
