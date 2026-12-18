using FluentAssertions;
using SqlSchemaMcp.MariaDb.Security;
using Xunit;

namespace SqlSchemaMcp.Tests.MariaDb;

public sealed class MariaDbGrantParserTests
{
    [Fact]
    public void FindWritePrivileges_SelectOnly_ReturnsEmpty()
    {
        string[] grants =
        [
            "GRANT USAGE ON *.* TO `readonly`@`%` IDENTIFIED BY PASSWORD '*ABC'",
            "GRANT SELECT, SHOW VIEW ON `legacy`.* TO `readonly`@`%`"
        ];

        var result = MariaDbGrantParser.FindWritePrivileges(grants);

        result.Should().BeEmpty();
    }

    [Fact]
    public void FindWritePrivileges_InsertAndUpdate_ReturnsBothWithScope()
    {
        string[] grants = ["GRANT SELECT, INSERT, UPDATE ON `legacy`.* TO `app`@`%`"];

        var result = MariaDbGrantParser.FindWritePrivileges(grants);

        result.Should().Equal("INSERT ON `legacy`.*", "UPDATE ON `legacy`.*");
    }

    [Fact]
    public void FindWritePrivileges_AllPrivileges_IsReported()
    {
        string[] grants = ["GRANT ALL PRIVILEGES ON *.* TO `root`@`localhost` WITH GRANT OPTION"];

        var result = MariaDbGrantParser.FindWritePrivileges(grants);

        result.Should().Contain("ALL PRIVILEGES ON *.*");
        result.Should().Contain("GRANT OPTION ON *.*");
    }

    [Fact]
    public void FindWritePrivileges_ColumnLevelUpdate_IsReported()
    {
        string[] grants = ["GRANT SELECT (id, naam), UPDATE (naam) ON `legacy`.`customers` TO `app`@`%`"];

        var result = MariaDbGrantParser.FindWritePrivileges(grants);

        result.Should().Equal("UPDATE ON `legacy`.`customers`");
    }

    [Fact]
    public void FindWritePrivileges_ExecuteIsTreatedAsWrite()
    {
        string[] grants = ["GRANT SELECT, EXECUTE ON `legacy`.* TO `app`@`%`"];

        var result = MariaDbGrantParser.FindWritePrivileges(grants);

        result.Should().Equal("EXECUTE ON `legacy`.*");
    }

    [Fact]
    public void FindWritePrivileges_RoleGrantWithoutOn_IsIgnored()
    {
        string[] grants = ["GRANT `reporting_role` TO `app`@`%`"];

        var result = MariaDbGrantParser.FindWritePrivileges(grants);

        result.Should().BeEmpty();
    }
}
