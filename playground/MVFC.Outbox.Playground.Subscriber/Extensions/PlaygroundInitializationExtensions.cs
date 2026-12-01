namespace MVFC.Outbox.Playground.Subscriber.Extensions;

public static class PlaygroundInitializationExtensions
{
    public static WebApplicationBuilder AddPlayground(this WebApplicationBuilder builder)
    {
        builder.Services.AddHealthChecks();
        builder.Services.AddOpenApi();

        return builder;
    }
}
