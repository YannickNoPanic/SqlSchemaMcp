using FluentAssertions;
using SqlSchemaMcp.MariaDb.Data;
using Xunit;

namespace SqlSchemaMcp.Tests.MariaDb;

public sealed class MariaDbStatementValidatorTests
{
    [Theory]
    [InlineData("SELECT * FROM devices")]
    [InlineData("select id, naam from `reporting`.customers where actief = 1 limit 10")]
    [InlineData("WITH cte AS (SELECT id FROM orders) SELECT * FROM cte")]
    [InlineData("(SELECT 1) UNION ALL (SELECT 2)")]
    [InlineData("SELECT REPLACE(naam, 'a', 'b') FROM t")]
    [InlineData("SELECT INSERT(naam, 1, 2, 'x') FROM t")]
    [InlineData("SELECT 'update; drop table x' AS tekst")]
    [InlineData("SELECT `update`, `into` FROM t")]
    [InlineData("SELECT * FROM t -- trailing comment with DELETE")]
    [InlineData("SELECT * FROM t # hash comment with DROP")]
    [InlineData("SELECT /* block comment INTO */ * FROM t")]
    [InlineData("SELECT * FROM t;")]
    [InlineData("SELECT * FROM t;  \n ")]
    [InlineData("SELECT 'it''s' AS quoted")]
    [InlineData("SELECT kolom FROM t GROUP BY kolom WITH ROLLUP")]
    public void Validate_ReadOnlySelect_IsAllowed(string sql)
    {
        var result = MariaDbStatementValidator.Validate(sql);

        result.IsAllowed.Should().BeTrue(because: result.Reason ?? sql);
        result.Reason.Should().BeNull();
    }

    [Theory]
    [InlineData("INSERT INTO t (id) VALUES (1)")]
    [InlineData("UPDATE t SET naam = 'x'")]
    [InlineData("DELETE FROM t")]
    [InlineData("REPLACE INTO t VALUES (1)")]
    [InlineData("DROP TABLE t")]
    [InlineData("TRUNCATE TABLE t")]
    [InlineData("ALTER TABLE t ADD x int")]
    [InlineData("CREATE TABLE x (id int)")]
    [InlineData("CALL do_something()")]
    [InlineData("SET @a = 1")]
    [InlineData("LOAD DATA INFILE '/etc/passwd' INTO TABLE t")]
    [InlineData("HANDLER t OPEN")]
    [InlineData("GRANT SELECT ON *.* TO x")]
    [InlineData("SHOW TABLES")]
    public void Validate_NonSelectStatement_IsRejected(string sql)
    {
        var result = MariaDbStatementValidator.Validate(sql);

        result.IsAllowed.Should().BeFalse(because: sql);
        result.Reason.Should().NotBeNullOrEmpty();
    }

    [Theory]
    [InlineData("SELECT * FROM t INTO OUTFILE '/tmp/x'")]
    [InlineData("SELECT * INTO DUMPFILE '/tmp/x' FROM t")]
    [InlineData("SELECT id INTO @var FROM t")]
    [InlineData("SELECT * FROM t FOR UPDATE")]
    [InlineData("SELECT * FROM t LOCK IN SHARE MODE")]
    [InlineData("SELECT LOAD_FILE('/etc/passwd')")]
    [InlineData("SELECT SLEEP(100)")]
    [InlineData("SELECT BENCHMARK(100000000, MD5('x'))")]
    [InlineData("SELECT GET_LOCK('x', 10)")]
    [InlineData("SELECT NEXTVAL(seq)")]
    [InlineData("SELECT * FROM t PROCEDURE ANALYSE()")]
    [InlineData("WITH x AS (SELECT 1) DELETE FROM t")]
    [InlineData("WITH x AS (SELECT 1) UPDATE t SET a = 1")]
    public void Validate_SelectWithSideEffects_IsRejected(string sql)
    {
        var result = MariaDbStatementValidator.Validate(sql);

        result.IsAllowed.Should().BeFalse(because: sql);
        result.Reason.Should().NotBeNullOrEmpty();
    }

    [Theory]
    [InlineData("SELECT 1; DROP TABLE t")]
    [InlineData("SELECT 1; SELECT 2")]
    [InlineData("SELECT 1;DELETE FROM t;")]
    public void Validate_MultipleStatements_IsRejected(string sql)
    {
        var result = MariaDbStatementValidator.Validate(sql);

        result.IsAllowed.Should().BeFalse(because: sql);
        result.Reason.Should().Contain("single");
    }

    [Theory]
    [InlineData("SELECT /*! 1; DROP TABLE t */ 1")]
    [InlineData("SELECT /*!50000 SLEEP(10) */ 1")]
    [InlineData("SELECT /*M! 1 */ 1")]
    public void Validate_ExecutableComment_IsRejected(string sql)
    {
        var result = MariaDbStatementValidator.Validate(sql);

        result.IsAllowed.Should().BeFalse(because: sql);
        result.Reason.Should().Contain("comment");
    }

    [Theory]
    [InlineData(@"SELECT 'abc\'; DROP TABLE t; -- '")]
    [InlineData(@"SELECT ""x\"""" AS y")]
    public void Validate_BackslashInStringLiteral_IsRejected(string sql)
    {
        var result = MariaDbStatementValidator.Validate(sql);

        result.IsAllowed.Should().BeFalse(because: sql);
        result.Reason.Should().Contain("Backslash");
    }

    [Theory]
    [InlineData("SELECT 'unterminated")]
    [InlineData("SELECT `unterminated")]
    [InlineData("SELECT /* unterminated")]
    public void Validate_UnterminatedToken_IsRejected(string sql)
    {
        var result = MariaDbStatementValidator.Validate(sql);

        result.IsAllowed.Should().BeFalse(because: sql);
    }

    [Theory]
    [InlineData("")]
    [InlineData("   ")]
    [InlineData("-- only a comment")]
    public void Validate_EmptyQuery_IsRejected(string sql)
    {
        var result = MariaDbStatementValidator.Validate(sql);

        result.IsAllowed.Should().BeFalse();
    }
}
