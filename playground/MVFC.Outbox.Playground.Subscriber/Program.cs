using MVFC.Outbox.Playground.Subscriber.Endpoints;
using MVFC.Outbox.Playground.Subscriber.Extensions;
using Scalar.AspNetCore;

namespace MVFC.Outbox.Playground.Subscriber;

public partial class Program
{
    public static async Task Main(string[] args)
    {
        var builder = WebApplication.CreateBuilder(args);

        builder.AddPlayground();

        var app = builder.Build();

        app.MapHealthChecks("/health/ready");
        app.MapOpenApi();
        app.MapScalarApiReference();
        app.MapSubscriberEndpoints();

        await app.RunAsync();
    }
}
