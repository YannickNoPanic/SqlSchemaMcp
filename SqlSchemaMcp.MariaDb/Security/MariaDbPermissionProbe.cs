using MySqlConnector;
using SqlSchemaMcp.Abstractions.Security;

namespace SqlSchemaMcp.MariaDb.Security;

/// <summary>Probes a MariaDB login's write capability from SHOW GRANTS. Read intent only.</summary>
public sealed class MariaDbPermissionProbe : IPermissionProbe
{
    public async Task<LoginPermissionResult> ProbeAsync(string database, string connectionString, CancellationToken ct)
    {
        try
        {
            await using var conn = new MySqlConnection(connectionString);
            await conn.OpenAsync(ct);
            await using var cmd = new MySqlCommand("SHOW GRANTS", conn);
            await using var reader = await cmd.ExecuteReaderAsync(ct);

            var lines = new List<string>();
            while (await reader.ReadAsync(ct))
                lines.Add(reader.GetString(0));

            var writes = MariaDbGrantParser.FindWritePrivileges(lines);
            return new LoginPermissionResult(database, Reachable: true, CanWrite: writes.Count > 0, writes);
        }
        catch (Exception)
        {
            // Unreachable or auth failure: the gate reports this as unverified, not writable.
            return new LoginPermissionResult(database, Reachable: false, CanWrite: false, []);
        }
    }
}
