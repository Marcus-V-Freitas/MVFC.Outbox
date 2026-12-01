using MVFC.Outbox.Playground.MongoDB.Endpoints;
using MVFC.Outbox.Playground.MongoDB.Extensions;
using Scalar.AspNetCore;

namespace MVFC.Outbox.Playground.MongoDB;

public partial class Program
{
    public static async Task Main(string[] args)
    {
        var builder = WebApplication.CreateBuilder(args);

        builder.AddPlayground(args);

        var app = builder.Build();

        await app.InitializePlaygroundAsync().ConfigureAwait(false);

        app.MapHealthChecks("/health/ready");
        app.MapOpenApi();
        app.MapScalarApiReference();
        app.MapOrderEndpoints();
        app.MapCustomerEndpoints();
        app.MapOutboxEndpoints();

        await app.RunAsync().ConfigureAwait(false);
    }
}
