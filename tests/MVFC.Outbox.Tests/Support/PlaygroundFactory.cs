using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.AspNetCore.Mvc.Testing;

namespace MVFC.Outbox.Tests.Support;

/// <summary>Configuration is read by the application before Build(), so set it before the entrypoint runs. All database playground tests belong to the serial Infrastructure collection.</summary>
public sealed class PlaygroundFactory<TProgram> : WebApplicationFactory<TProgram> where TProgram : class
{
    private readonly Dictionary<string, string?> previous = new();

    public PlaygroundFactory(string connection, string database, string mode = "ProducerOnly")
    {
        Dictionary<string, string> settings = new()
        {
            ["ConnectionStrings__Application"] = connection,
            ["Outbox__Database"] = database,
            ["Outbox__Mode"] = mode,
            ["Outbox__PubSub__ProjectId"] = "outbox-tests",
            ["Outbox__PubSub__EmulatorDetection"] = "EmulatorOnly",
            ["Outbox__PubSub__AutoProvision"] = "true"
        };
        foreach (var setting in settings)
        {
            previous[setting.Key] = Environment.GetEnvironmentVariable(setting.Key);
            Environment.SetEnvironmentVariable(setting.Key, setting.Value);
        }
    }

    protected override void ConfigureWebHost(IWebHostBuilder builder) =>
        builder.UseContentRoot(AppContext.BaseDirectory).UseEnvironment("Development").ConfigureLogging(logging => logging.ClearProviders());

    protected override void Dispose(bool disposing)
    {
        base.Dispose(disposing);
        foreach (var setting in previous)
        {
            Environment.SetEnvironmentVariable(setting.Key, setting.Value);
        }
    }
}
