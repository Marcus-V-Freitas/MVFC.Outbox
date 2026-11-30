namespace MVFC.Outbox.EntityFrameworkCore;

public sealed record RelationalOutboxSchemaQueries(string TableExistsSql, string IndexExistsSql);
