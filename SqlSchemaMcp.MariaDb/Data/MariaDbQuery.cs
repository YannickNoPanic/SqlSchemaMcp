using System.Text;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using MySqlConnector;
using SqlSchemaMcp.Abstractions.Capabilities;
using SqlSchemaMcp.MariaDb.Configuration;

namespace SqlSchemaMcp.MariaDb.Data;

public sealed class MariaDbQuery(IOptions<MariaDbEngineOptions> options, ILogger<MariaDbQuery> logger)
    : MariaDbQueryBase(options, logger), IReadOnlyQueryCapability
{
    private const int MaxRows = 500;
    private const int MaxColumnWidth = 50;
    private const int CommandTimeoutSeconds = 30;

    public async Task<string> ExecuteQuery(string database, string sql, CancellationToken ct)
    {
        if (!Databases.ContainsKey(database))
            return UnknownDatabase(database);

        var validation = MariaDbStatementValidator.Validate(sql);
        if (!validation.IsAllowed)
            return $"ERROR: {validation.Reason}";

        var open = await OpenReadOnlyConnection(database, ct);
        if (open.Error is not null)
            return open.Error;
        await using var conn = open.Connection!;

        try
        {
            await using var cmd = new MySqlCommand(sql, conn) { CommandTimeout = CommandTimeoutSeconds };
            await using var reader = await cmd.ExecuteReaderAsync(ct);
            var table = await MariaDbResultTable.ReadAsync(reader, MaxRows, MaxColumnWidth, ct);

            var sb = new StringBuilder();
            table.AppendTo(sb);
            sb.Append(table.Truncated
                ? $"  {MaxRows} row(s) shown — result truncated (result set exceeds {MaxRows} rows)"
                : $"  {table.Rows.Count} row(s)");
            return sb.ToString();
        }
        catch (Exception ex)
        {
            return SafeError(ex, nameof(ExecuteQuery));
        }
    }
}
