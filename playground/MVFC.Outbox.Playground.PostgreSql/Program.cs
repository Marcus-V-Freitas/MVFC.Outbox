using MVFC.Outbox.Playground.PostgreSql.Endpoints;
using MVFC.Outbox.Playground.PostgreSql.Extensions;
using Scalar.AspNetCore;

namespace MVFC.Outbox.Playground.PostgreSql;

public partial class Program
{
    public static async Task Main(string[] args)
    {
        var builder = WebApplication.CreateBuilder(args);

        builder.AddPlayground(args);

        var app = builder.Build();

        await app.InitializePlaygroundAsync();

        app.MapHealthChecks("/health/ready");
        app.MapOpenApi();
        app.MapScalarApiReference();
        app.MapOrderEndpoints();
        app.MapCustomerEndpoints();
        app.MapOutboxEndpoints();

        await app.RunAsync();
    }
}
