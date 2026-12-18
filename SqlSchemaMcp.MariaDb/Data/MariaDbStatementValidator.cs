using System.Text;

namespace SqlSchemaMcp.MariaDb.Data;

/// <summary>Allowlist validator for MariaDB execute_query: one SELECT/CTE without side effects.</summary>
public static class MariaDbStatementValidator
{
    private static readonly HashSet<string> ForbiddenKeywords = new(StringComparer.OrdinalIgnoreCase)
    {
        "INTO", "OUTFILE", "DUMPFILE", "UPDATE", "DELETE", "DROP", "ALTER", "CREATE", "TRUNCATE",
        "RENAME", "GRANT", "REVOKE", "CALL", "LOAD", "LOCK", "UNLOCK", "HANDLER", "PROCEDURE"
    };

    // Allowed only as a function call, e.g. REPLACE(str, from, to).
    private static readonly HashSet<string> FunctionOnlyKeywords = new(StringComparer.OrdinalIgnoreCase)
    {
        "INSERT", "REPLACE"
    };

    private static readonly HashSet<string> ForbiddenFunctions = new(StringComparer.OrdinalIgnoreCase)
    {
        "LOAD_FILE", "SLEEP", "BENCHMARK", "GET_LOCK", "RELEASE_LOCK", "RELEASE_ALL_LOCKS",
        "IS_FREE_LOCK", "IS_USED_LOCK", "MASTER_POS_WAIT", "MASTER_GTID_WAIT", "NEXTVAL", "SETVAL", "LASTVAL"
    };

    public static MariaDbValidationResult Validate(string sql)
    {
        if (string.IsNullOrWhiteSpace(sql))
            return MariaDbValidationResult.Reject("Empty query is not permitted.");

        var stripped = Strip(sql, out var stripError);
        if (stripError is not null)
            return MariaDbValidationResult.Reject(stripError);

        var code = stripped.TrimEnd();
        if (code.EndsWith(';'))
            code = code[..^1];

        if (code.Contains(';'))
            return MariaDbValidationResult.Reject("Only a single SELECT statement is permitted.");

        var tokens = Tokenize(code);
        if (tokens.Count == 0)
            return MariaDbValidationResult.Reject("No statement found.");

        var first = tokens.FirstOrDefault(t => t != "(") ?? "";
        if (!first.Equals("SELECT", StringComparison.OrdinalIgnoreCase) && !first.Equals("WITH", StringComparison.OrdinalIgnoreCase))
            return MariaDbValidationResult.Reject("Only SELECT statements (optionally with a CTE) are permitted. This server is read-only.");

        for (int i = 0; i < tokens.Count; i++)
        {
            var token = tokens[i];
            bool followedByParen = i + 1 < tokens.Count && tokens[i + 1] == "(";

            if (ForbiddenKeywords.Contains(token))
                return MariaDbValidationResult.Reject($"'{token.ToUpperInvariant()}' is not permitted in a read-only query.");

            if (FunctionOnlyKeywords.Contains(token) && !followedByParen)
                return MariaDbValidationResult.Reject($"'{token.ToUpperInvariant()}' is only permitted as a string function.");

            if (ForbiddenFunctions.Contains(token))
                return MariaDbValidationResult.Reject($"Function '{token.ToUpperInvariant()}' is not permitted.");

            if (token.StartsWith('@'))
                return MariaDbValidationResult.Reject("User and system variables are not permitted.");
        }

        return MariaDbValidationResult.Allow();
    }

    // Replaces string literals and quoted identifiers with placeholders and removes comments.
    private static string Strip(string sql, out string? error)
    {
        error = null;
        var sb = new StringBuilder(sql.Length);
        int i = 0;

        while (i < sql.Length)
        {
            char c = sql[i];
            char next = i + 1 < sql.Length ? sql[i + 1] : '\0';

            if (c == '/' && next == '*')
            {
                if (i + 2 < sql.Length && (sql[i + 2] == '!' || (sql[i + 2] == 'M' && i + 3 < sql.Length && sql[i + 3] == '!')))
                {
                    error = "Executable comments (/*! ... */) are not permitted.";
                    return "";
                }

                int end = sql.IndexOf("*/", i + 2, StringComparison.Ordinal);
                if (end < 0)
                {
                    error = "Unterminated block comment.";
                    return "";
                }

                sb.Append(' ');
                i = end + 2;
            }
            else if (c == '#' || (c == '-' && next == '-' && (i + 2 >= sql.Length || char.IsWhiteSpace(sql[i + 2]))))
            {
                int end = sql.IndexOf('\n', i);
                sb.Append(' ');
                i = end < 0 ? sql.Length : end + 1;
            }
            else if (c is '\'' or '"' or '`')
            {
                int end = FindClosingQuote(sql, i, c, out error);
                if (error is not null)
                    return "";

                sb.Append(c == '`' ? " ident " : " 'str' ");
                i = end + 1;
            }
            else
            {
                sb.Append(c);
                i++;
            }
        }

        return sb.ToString();
    }

    private static int FindClosingQuote(string sql, int start, char quote, out string? error)
    {
        error = null;
        int i = start + 1;

        while (i < sql.Length)
        {
            if (sql[i] == '\\' && quote != '`')
            {
                error = "Backslash escapes in string literals are not permitted; double the quote character instead.";
                return -1;
            }

            if (sql[i] == quote)
            {
                if (i + 1 < sql.Length && sql[i + 1] == quote)
                {
                    i += 2;
                    continue;
                }

                return i;
            }

            i++;
        }

        error = "Unterminated quoted string or identifier.";
        return -1;
    }

    private static List<string> Tokenize(string code)
    {
        var tokens = new List<string>();
        int i = 0;

        while (i < code.Length)
        {
            char c = code[i];
            if (char.IsLetterOrDigit(c) || c is '_' or '@' or '$')
            {
                int start = i;
                while (i < code.Length && (char.IsLetterOrDigit(code[i]) || code[i] is '_' or '@' or '$'))
                    i++;
                tokens.Add(code[start..i]);
            }
            else
            {
                if (c == '(')
                    tokens.Add("(");
                i++;
            }
        }

        return tokens;
    }
}

public readonly record struct MariaDbValidationResult(bool IsAllowed, string? Reason)
{
    public static MariaDbValidationResult Allow() => new(true, null);
    public static MariaDbValidationResult Reject(string reason) => new(false, reason);
}
