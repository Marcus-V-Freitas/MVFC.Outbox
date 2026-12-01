using System.Globalization;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;
using Microsoft.EntityFrameworkCore.Migrations.Operations;
using MVFC.Outbox.Persistence;

namespace MVFC.Outbox.EntityFrameworkCore;

/// <summary>Creates only the Outbox table and repairs missing indexes, without migrating application tables.</summary>
public sealed class RelationalOutboxSchemaInitializer(
    OutboxDbContext context, RelationalOutboxSchemaQueries queries) : IOutboxSchemaInitializer
{
    public async ValueTask InitializeAsync(CancellationToken cancellationToken = default)
    {
        var exists = await context.Database.SqlQueryRaw<int>(queries.TableExistsSql).SingleAsync(cancellationToken).ConfigureAwait(false);

        if (exists == 0)
        {
            await context.Database.ExecuteSqlRawAsync(context.Database.GenerateCreateScript(), cancellationToken).ConfigureAwait(false);

            return;
        }

        var differ = context.GetService<IMigrationsModelDiffer>();

        var designModel = context.GetService<Microsoft.EntityFrameworkCore.Metadata.IDesignTimeModel>().Model;

        var indexOperations = differ.GetDifferences(source: null, designModel.GetRelationalModel()).OfType<CreateIndexOperation>().ToArray();

        var generator = context.GetService<IMigrationsSqlGenerator>();

        foreach (var operation in indexOperations)
        {
            var sql = string.Format(CultureInfo.InvariantCulture, queries.IndexExistsSql, operation.Name);

            var indexExists = await context.Database.SqlQueryRaw<int>(sql)
                                                    .SingleAsync(cancellationToken).ConfigureAwait(false);

            if (indexExists != 0)
            {
                continue;
            }

            foreach (var command in generator.Generate([operation], designModel))
            {
                await context.Database.ExecuteSqlRawAsync(command.CommandText, cancellationToken).ConfigureAwait(false);
            }
        }
    }
}
