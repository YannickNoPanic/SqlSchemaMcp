using System.Globalization;
using System.Text;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using MySqlConnector;
using SqlSchemaMcp.Abstractions.Capabilities;
using SqlSchemaMcp.MariaDb.Configuration;

namespace SqlSchemaMcp.MariaDb.Data;

public sealed class MariaDbDataSampling(IOptions<MariaDbEngineOptions> options, ILogger<MariaDbDataSampling> logger)
    : MariaDbQueryBase(options, logger), IDataSamplingCapability
{
    private const int AnalysisTimeoutSeconds = 120;
    private const int DuplicateColumnWidth = 25;
    private const int SampleColumnWidth = 30;

    public Task<string> SampleTableData(string database, string tableName, int rows, CancellationToken ct) =>
        WithTable(database, tableName, nameof(SampleTableData), async (conn, table) =>
        {
            rows = Math.Clamp(rows, 1, 100);
            await using var cmd = new MySqlCommand($"SELECT * FROM {table.Quoted} LIMIT {rows}", conn);
            await using var reader = await cmd.ExecuteReaderAsync(ct);
            var result = await MariaDbResultTable.ReadAsync(reader, rows, SampleColumnWidth, ct);

            var sb = new StringBuilder();
            sb.AppendLine($"SAMPLE DATA: {table.Display} in [{database}]  (top {rows} rows)");
            result.AppendTo(sb);
            sb.AppendLine($"  {result.Rows.Count} row(s)");
            return sb.ToString();
        }, ct);

    public Task<string> AnalyzeColumnDistribution(string database, string tableName, string columnName, CancellationToken ct) =>
        WithTable(database, tableName, nameof(AnalyzeColumnDistribution), async (conn, table) =>
        {
            var column = await GetColumn(conn, table, columnName, ct);
            if (column is null)
                return $"ERROR: Column '{columnName}' not found in {table.Display}.";

            string col = QuoteIdentifier(column.Name);
            bool isText = column.DataType is "varchar" or "char" or "text" or "tinytext" or "mediumtext" or "longtext";
            string lengthSql = isText ? $"MAX(CHAR_LENGTH({col})), AVG(CHAR_LENGTH({col}))" : "NULL, NULL";
            string sql = $"""
                SELECT COUNT(*), COUNT({col}), COUNT(DISTINCT {col}),
                       CAST(MIN({col}) AS CHAR(255)), CAST(MAX({col}) AS CHAR(255)), {lengthSql}
                FROM {table.Quoted}
                """;

            await using var cmd = new MySqlCommand(sql, conn) { CommandTimeout = AnalysisTimeoutSeconds };
            await using var reader = await cmd.ExecuteReaderAsync(ct);
            await reader.ReadAsync(ct);

            long total = Convert.ToInt64(reader.GetValue(0), CultureInfo.InvariantCulture);
            long nonNull = Convert.ToInt64(reader.GetValue(1), CultureInfo.InvariantCulture);
            long nulls = total - nonNull;
            double nullPct = total == 0 ? 0 : Math.Round(nulls * 100.0 / total, 1);

            var sb = new StringBuilder();
            sb.AppendLine($"COLUMN DISTRIBUTION: {table.Display}.[{column.Name}] in [{database}]");
            sb.AppendLine(new string('─', 70));
            sb.AppendLine($"  Declared type: {column.ColumnType}  Nullable: {(column.IsNullable ? "YES" : "NO")}");
            sb.AppendLine();
            sb.AppendLine(string.Create(CultureInfo.InvariantCulture, $"  Total rows:      {total:N0}"));
            sb.AppendLine(string.Create(CultureInfo.InvariantCulture, $"  Non-null:        {nonNull:N0}"));
            sb.AppendLine(string.Create(CultureInfo.InvariantCulture, $"  Null:            {nulls:N0}  ({nullPct}%)"));
            sb.AppendLine(string.Create(CultureInfo.InvariantCulture, $"  Distinct values: {Convert.ToInt64(reader.GetValue(2), CultureInfo.InvariantCulture):N0}"));
            sb.AppendLine($"  Min value:       {(reader.IsDBNull(3) ? "NULL" : reader.GetString(3))}");
            sb.AppendLine($"  Max value:       {(reader.IsDBNull(4) ? "NULL" : reader.GetString(4))}");

            if (isText)
            {
                string maxLen = reader.IsDBNull(5) ? "N/A" : Convert.ToString(reader.GetValue(5), CultureInfo.InvariantCulture)!;
                string avgLen = reader.IsDBNull(6) ? "N/A" : Convert.ToDecimal(reader.GetValue(6), CultureInfo.InvariantCulture).ToString("0.0", CultureInfo.InvariantCulture);
                sb.AppendLine($"  Max actual len:  {maxLen}  (declared: {column.MaxLength?.ToString(CultureInfo.InvariantCulture) ?? "n/a"})");
                sb.AppendLine($"  Avg actual len:  {avgLen}");
            }

            return sb.ToString();
        }, ct);

    public Task<string> FindNullableColumnsWithNoNulls(string database, string tableName, CancellationToken ct) =>
        WithTable(database, tableName, nameof(FindNullableColumnsWithNoNulls), async (conn, table) =>
        {
            var nullable = (await GetColumns(conn, table, ct)).Where(c => c.IsNullable).Select(c => c.Name).ToList();

            var sb = new StringBuilder();
            sb.AppendLine($"NULLABLE COLUMNS WITH NO NULLS: {table.Display} in [{database}]");
            sb.AppendLine(new string('─', 70));
            if (nullable.Count == 0)
            {
                sb.Append("  (no nullable columns in this table)");
                return sb.ToString();
            }

            string checks = string.Join(", ", nullable.Select((c, i) =>
                $"NOT EXISTS (SELECT 1 FROM {table.Quoted} WHERE {QuoteIdentifier(c)} IS NULL) AS c{i}"));
            await using var cmd = new MySqlCommand($"SELECT {checks}", conn) { CommandTimeout = AnalysisTimeoutSeconds };
            await using var reader = await cmd.ExecuteReaderAsync(ct);
            await reader.ReadAsync(ct);

            var candidates = nullable.Where((_, i) => Convert.ToInt32(reader.GetValue(i), CultureInfo.InvariantCulture) == 1).ToList();

            sb.AppendLine($"  Nullable columns checked: {nullable.Count}");
            sb.AppendLine();
            if (candidates.Count == 0)
                sb.AppendLine("  (all nullable columns contain at least one NULL — no candidates found)");
            else
            {
                sb.AppendLine($"  Candidates for NOT NULL constraint ({candidates.Count}):");
                foreach (var col in candidates)
                    sb.AppendLine($"    {col}");
            }

            return sb.ToString();
        }, ct);

    public Task<string> FindDuplicateRows(string database, string tableName, string columns, int top, CancellationToken ct)
    {
        var requested = columns
            .Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
            .Select(c => c.Trim('`', '[', ']'))
            .ToList();
        if (requested.Count == 0)
            return Task.FromResult("ERROR: No columns specified.");

        return WithTable(database, tableName, nameof(FindDuplicateRows), async (conn, table) =>
        {
            var valid = (await GetColumns(conn, table, ct)).Select(c => c.Name).ToHashSet(StringComparer.OrdinalIgnoreCase);
            var invalid = requested.Where(c => !valid.Contains(c)).ToList();
            if (invalid.Count > 0)
                return $"ERROR: Column(s) not found in {table.Display}: {string.Join(", ", invalid)}";

            top = Math.Clamp(top, 1, 200);
            string colList = string.Join(", ", requested.Select(QuoteIdentifier));
            string sql = $"""
                SELECT {colList}, COUNT(*) AS DuplicateCount
                FROM {table.Quoted}
                GROUP BY {colList}
                HAVING COUNT(*) > 1
                ORDER BY DuplicateCount DESC
                LIMIT {top}
                """;

            await using var cmd = new MySqlCommand(sql, conn) { CommandTimeout = AnalysisTimeoutSeconds };
            await using var reader = await cmd.ExecuteReaderAsync(ct);
            var result = await MariaDbResultTable.ReadAsync(reader, top, DuplicateColumnWidth, ct);

            var sb = new StringBuilder();
            sb.AppendLine($"DUPLICATE ROWS: {table.Display} in [{database}]");
            sb.AppendLine($"  Grouped by: {string.Join(", ", requested)}");
            if (result.Rows.Count == 0)
            {
                sb.AppendLine(new string('─', 90));
                sb.Append("  (no duplicate rows found — column combination is unique)");
                return sb.ToString();
            }

            result.AppendTo(sb, 90);
            sb.Append($"  {result.Rows.Count} duplicate group(s) found");
            return sb.ToString();
        }, ct);
    }

    private async Task<string> WithTable(
        string database,
        string tableName,
        string operation,
        Func<MySqlConnection, TableRef, Task<string>> body,
        CancellationToken ct)
    {
        if (!Databases.ContainsKey(database))
            return UnknownDatabase(database);

        var open = await OpenReadOnlyConnection(database, ct);
        if (open.Error is not null)
            return open.Error;
        await using var conn = open.Connection!;

        try
        {
            var table = await ResolveTable(conn, tableName, ct);
            if (table is null)
                return $"ERROR: Table '{tableName}' not found in [{database}].";

            return await body(conn, table);
        }
        catch (Exception ex)
        {
            return SafeError(ex, operation);
        }
    }

    private static async Task<TableRef?> ResolveTable(MySqlConnection conn, string tableName, CancellationToken ct)
    {
        var (schema, name) = ParseSchemaObject(tableName);
        const string sql = """
            SELECT TABLE_SCHEMA, TABLE_NAME
            FROM information_schema.TABLES
            WHERE TABLE_SCHEMA = COALESCE(@schema, DATABASE()) AND TABLE_NAME = @table
            """;

        await using var cmd = new MySqlCommand(sql, conn);
        cmd.Parameters.AddWithValue("@schema", (object?)schema ?? DBNull.Value);
        cmd.Parameters.AddWithValue("@table", name);
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        if (!await reader.ReadAsync(ct))
            return null;

        return new TableRef(reader.GetString(0), reader.GetString(1));
    }

    private static async Task<ColumnInfo?> GetColumn(MySqlConnection conn, TableRef table, string columnName, CancellationToken ct) =>
        (await GetColumns(conn, table, ct)).FirstOrDefault(c => c.Name.Equals(columnName.Trim('`', '[', ']'), StringComparison.OrdinalIgnoreCase));

    private static async Task<List<ColumnInfo>> GetColumns(MySqlConnection conn, TableRef table, CancellationToken ct)
    {
        const string sql = """
            SELECT COLUMN_NAME, DATA_TYPE, COLUMN_TYPE, IS_NULLABLE, CHARACTER_MAXIMUM_LENGTH
            FROM information_schema.COLUMNS
            WHERE TABLE_SCHEMA = @schema AND TABLE_NAME = @table
            ORDER BY ORDINAL_POSITION
            """;

        await using var cmd = new MySqlCommand(sql, conn);
        cmd.Parameters.AddWithValue("@schema", table.Schema);
        cmd.Parameters.AddWithValue("@table", table.Name);
        await using var reader = await cmd.ExecuteReaderAsync(ct);

        var columns = new List<ColumnInfo>();
        while (await reader.ReadAsync(ct))
        {
            columns.Add(new ColumnInfo(
                reader.GetString(0),
                reader.GetString(1).ToLowerInvariant(),
                reader.GetString(2),
                reader.GetString(3) == "YES",
                reader.IsDBNull(4) ? null : Convert.ToInt64(reader.GetValue(4), CultureInfo.InvariantCulture)));
        }

        return columns;
    }

    private sealed record TableRef(string Schema, string Name)
    {
        public string Quoted => $"{QuoteIdentifier(Schema)}.{QuoteIdentifier(Name)}";
        public string Display => $"[{Schema}].[{Name}]";
    }

    private sealed record ColumnInfo(string Name, string DataType, string ColumnType, bool IsNullable, long? MaxLength);
}
