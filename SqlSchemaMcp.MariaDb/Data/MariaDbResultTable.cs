using System.Data.Common;
using System.Globalization;
using System.Text;

namespace SqlSchemaMcp.MariaDb.Data;

/// <summary>Buffers a result set and renders it as a fixed-width ASCII table.</summary>
public sealed class MariaDbResultTable
{
    private MariaDbResultTable(string[] headers, List<string[]> rows, bool truncated, int maxWidth)
    {
        Headers = headers;
        Rows = rows;
        Truncated = truncated;
        MaxWidth = maxWidth;
    }

    public string[] Headers { get; }
    public IReadOnlyList<string[]> Rows { get; }
    public bool Truncated { get; }
    private int MaxWidth { get; }

    public static async Task<MariaDbResultTable> ReadAsync(DbDataReader reader, int maxRows, int maxWidth, CancellationToken ct)
    {
        var headers = new string[reader.FieldCount];
        for (int i = 0; i < headers.Length; i++)
            headers[i] = reader.GetName(i);

        var rows = new List<string[]>();
        while (rows.Count <= maxRows && await reader.ReadAsync(ct))
        {
            var values = new string[headers.Length];
            for (int i = 0; i < values.Length; i++)
                values[i] = Truncate(FormatValue(reader, i), maxWidth);
            rows.Add(values);
        }

        bool truncated = rows.Count > maxRows;
        if (truncated)
            rows.RemoveAt(rows.Count - 1);

        return new MariaDbResultTable(headers, rows, truncated, maxWidth);
    }

    public void AppendTo(StringBuilder sb, int ruleWidth = 100)
    {
        var widths = new int[Headers.Length];
        for (int i = 0; i < widths.Length; i++)
        {
            widths[i] = Math.Min(MaxWidth, Headers[i].Length);
            foreach (var row in Rows)
                widths[i] = Math.Max(widths[i], row[i].Length);
        }

        sb.AppendLine(new string('─', ruleWidth));
        sb.AppendLine(string.Join("  ", Headers.Select((h, i) => Truncate(h, widths[i]).PadRight(widths[i]))));
        sb.AppendLine(new string('-', ruleWidth));

        if (Rows.Count == 0)
            sb.AppendLine("  (no rows)");
        foreach (var row in Rows)
            sb.AppendLine(string.Join("  ", row.Select((v, i) => v.PadRight(widths[i]))));

        sb.AppendLine(new string('─', ruleWidth));
    }

    private static string FormatValue(DbDataReader reader, int ordinal)
    {
        if (reader.IsDBNull(ordinal))
            return "NULL";

        try
        {
            return reader.GetValue(ordinal) switch
            {
                byte[] bytes => $"0x{Convert.ToHexString(bytes.AsSpan(0, Math.Min(bytes.Length, 16)))}{(bytes.Length > 16 ? "..." : "")}",
                var value => Convert.ToString(value, CultureInfo.InvariantCulture) ?? ""
            };
        }
        catch (Exception)
        {
            // Zero dates and similar values the driver cannot convert.
            return "(unreadable)";
        }
    }

    private static string Truncate(string value, int maxWidth) =>
        value.Length > maxWidth ? value[..(maxWidth - 3)] + "..." : value;
}
