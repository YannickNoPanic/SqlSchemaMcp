using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using MySqlConnector;
using SqlSchemaMcp.MariaDb.Configuration;

namespace SqlSchemaMcp.MariaDb.Data;

public abstract class MariaDbQueryBase
{
    protected readonly IReadOnlyDictionary<string, string> Databases;
    private readonly ILogger _logger;

    protected MariaDbQueryBase(IOptions<MariaDbEngineOptions> options, ILogger logger)
    {
        Databases = options.Value.Databases;
        _logger = logger;
    }

    protected string UnknownDatabase(string database) =>
        $"ERROR: Unknown database '{database}'. Available: {string.Join(", ", Databases.Keys)}";

    protected string SafeError(Exception ex, string? operation = null)
    {
        if (!string.IsNullOrWhiteSpace(operation))
            _logger.LogWarning(ex, "MariaDB operation {Operation} failed", operation);
        else
            _logger.LogWarning(ex, "MariaDB operation failed");

        return "ERROR: the query failed. Check the server log for details.";
    }

    protected async Task<(MySqlConnection? Connection, string? Error)> OpenConnection(string database, CancellationToken ct)
    {
        if (!Databases.TryGetValue(database, out var connectionString))
            return (null, UnknownDatabase(database));

        try
        {
            var conn = new MySqlConnection(connectionString);
            await conn.OpenAsync(ct);
            return (conn, null);
        }
        catch (Exception ex)
        {
            return (null, SafeError(ex, nameof(OpenConnection)));
        }
    }

    /// <summary>Opens a connection inside a never-committed READ ONLY transaction, so the server rejects writes.</summary>
    protected async Task<(MySqlConnection? Connection, string? Error)> OpenReadOnlyConnection(string database, CancellationToken ct)
    {
        var open = await OpenConnection(database, ct);
        if (open.Error is not null)
            return open;

        var conn = open.Connection!;
        try
        {
            await using var cmd = new MySqlCommand("SET SESSION TRANSACTION READ ONLY", conn);
            await cmd.ExecuteNonQueryAsync(ct);
            cmd.CommandText = "START TRANSACTION READ ONLY";
            await cmd.ExecuteNonQueryAsync(ct);
            return (conn, null);
        }
        catch (Exception ex)
        {
            await conn.DisposeAsync();
            return (null, SafeError(ex, nameof(OpenReadOnlyConnection)));
        }
    }

    protected static string QuoteIdentifier(string name) => $"`{name.Replace("`", "``", StringComparison.Ordinal)}`";

    protected static (string? Schema, string Name) ParseSchemaObject(string objectName)
    {
        var trimmed = objectName.Trim().Trim('`');
        if (!trimmed.Contains('.'))
            return (null, trimmed);

        var parts = trimmed.Split('.', 2);
        return (parts[0].Trim('`'), parts[1].Trim('`'));
    }
}
