using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Metadata;
using Microsoft.EntityFrameworkCore.Storage;
using Microsoft.EntityFrameworkCore.Storage.ValueConversion;
using MVFC.Outbox.Messages;

namespace MVFC.Outbox.EntityFrameworkCore;

/// <summary>Resolves and quotes identifiers from the application's EF model. Values remain command parameters.</summary>
public sealed class RelationalOutboxSql
{
    private readonly IEntityType _entity;

    private readonly StoreObjectIdentifier _table;

    private readonly ISqlGenerationHelper _sql;

    public RelationalOutboxSql(DbContext context)
    {
        _entity = context.Model.FindEntityType(typeof(OutboxMessage))!;
        _table = StoreObjectIdentifier.Table(_entity.GetTableName()!, _entity.GetSchema());
        _sql = context.GetService<ISqlGenerationHelper>();
    }

    public string Table => _sql.DelimitIdentifier(_table.Name, _table.Schema);

    public bool SupportsAtomicClaim => _entity.GetDeclaredQueryFilters().Count == 0 &&
        _entity.GetProperties().All(property => property.GetValueConverter() is null or
            EnumToNumberConverter<OutboxStatus, int> or EnumToNumberConverter<OutboxDestinationKind, int>);

    public string Column(string property) => _sql.DelimitIdentifier(_entity.FindProperty(property)!.GetColumnName(_table)!);

    public string Eligible => $"{Column(nameof(OutboxMessage.Status))} <> {{0}} AND {Column(nameof(OutboxMessage.IsTerminal))} = {{1}} " +
        $"AND {Column(nameof(OutboxMessage.NextAttemptAtUtc))} <= {{2}} " +
        $"AND ({Column(nameof(OutboxMessage.LeaseUntilUtc))} IS NULL OR {Column(nameof(OutboxMessage.LeaseUntilUtc))} <= {{2}})";

    public string Order(bool retriesFirst) =>
        $"{Column(nameof(OutboxMessage.Status))} {(retriesFirst ? "DESC" : "ASC")}, " +
        $"{Column(nameof(OutboxMessage.Priority))} DESC, {Column(nameof(OutboxMessage.QueuedAtUtc))} ASC, {Column(nameof(OutboxMessage.Id))} ASC";
}
