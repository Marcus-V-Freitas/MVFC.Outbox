using MVFC.Outbox.LoadBenchmarks;

using var budget = new CancellationTokenSource(TimeSpan.FromMinutes(15));

Console.CancelKeyPress += (_, signal) =>
{
    signal.Cancel = true;
    budget.Cancel();
};

if (args is ["worker", var directory])
{
    await LoadWorker.RunAsync(directory, budget.Token).ConfigureAwait(false);
}
else
{
    var messages = args.Length > 0 ? int.Parse(args[0], System.Globalization.CultureInfo.InvariantCulture) : 1000;

    var trials = args.Length > 1 ? int.Parse(args[1], System.Globalization.CultureInfo.InvariantCulture) : 3;

    if (messages < 100 || trials < 1)
    {
        throw new ArgumentOutOfRangeException(nameof(args), "Use at least 100 messages and one trial.");
    }

    await LoadScenario.RunAsync(messages, trials, budget.Token).ConfigureAwait(false);
}
