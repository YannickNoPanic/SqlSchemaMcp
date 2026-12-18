namespace SqlSchemaMcp.MariaDb.Security;

/// <summary>Reports every SHOW GRANTS privilege outside the read-only allowlist; role grants are not expanded.</summary>
public static class MariaDbGrantParser
{
    private static readonly HashSet<string> ReadOnlyPrivileges = new(StringComparer.OrdinalIgnoreCase)
    {
        "USAGE", "SELECT", "SHOW VIEW", "SHOW DATABASES", "PROCESS", "REPLICATION CLIENT",
        "BINLOG MONITOR", "SLAVE MONITOR", "REPLICA MONITOR"
    };

    public static IReadOnlyList<string> FindWritePrivileges(IEnumerable<string> grantLines)
    {
        var writes = new List<string>();

        foreach (var line in grantLines)
        {
            if (!line.StartsWith("GRANT ", StringComparison.OrdinalIgnoreCase))
                continue;

            int onIndex = line.IndexOf(" ON ", StringComparison.OrdinalIgnoreCase);
            if (onIndex < 0)
                continue;

            int toIndex = line.IndexOf(" TO ", onIndex, StringComparison.OrdinalIgnoreCase);
            string scope = (toIndex < 0 ? line[(onIndex + 4)..] : line[(onIndex + 4)..toIndex]).Trim();
            string privilegeList = line["GRANT ".Length..onIndex];

            foreach (var privilege in SplitPrivileges(privilegeList))
            {
                if (!ReadOnlyPrivileges.Contains(privilege))
                    writes.Add($"{privilege} ON {scope}");
            }

            if (line.Contains("WITH GRANT OPTION", StringComparison.OrdinalIgnoreCase))
                writes.Add($"GRANT OPTION ON {scope}");
        }

        return writes;
    }

    // Splits "SELECT (a, b), UPDATE (c)" on top-level commas and drops column lists.
    private static IEnumerable<string> SplitPrivileges(string privilegeList)
    {
        int depth = 0;
        int start = 0;
        var parts = new List<string>();

        for (int i = 0; i <= privilegeList.Length; i++)
        {
            char c = i < privilegeList.Length ? privilegeList[i] : ',';
            if (c == '(') depth++;
            else if (c == ')') depth--;
            else if (c == ',' && depth == 0)
            {
                parts.Add(privilegeList[start..i]);
                start = i + 1;
            }
        }

        foreach (var part in parts)
        {
            int paren = part.IndexOf('(');
            var name = (paren < 0 ? part : part[..paren]).Trim().ToUpperInvariant();
            if (name.Length > 0)
                yield return name;
        }
    }
}
