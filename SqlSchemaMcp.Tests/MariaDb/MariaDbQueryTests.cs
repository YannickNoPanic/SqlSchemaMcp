using FluentAssertions;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using SqlSchemaMcp.MariaDb.Configuration;
using SqlSchemaMcp.MariaDb.Data;
using Xunit;

namespace SqlSchemaMcp.Tests.MariaDb;

public sealed class MariaDbQueryTests
{
    private const string Database = "legacy";
    private const string UnreachableConnectionString = "Server=127.0.0.1;Port=1;Database=legacy;User ID=ro;Password=x;Connection Timeout=1";

    [Fact]
    public async Task ExecuteQuery_UnknownDatabase_ReturnsUnknownDatabaseError()
    {
        var sut = CreateSut();

        var result = await sut.ExecuteQuery("missing", "SELECT 1", CancellationToken.None);

        result.Should().Be("ERROR: Unknown database 'missing'. Available: legacy");
    }

    [Fact]
    public async Task ExecuteQuery_WriteStatement_IsRejectedBeforeConnecting()
    {
        var sut = CreateSut();

        var result = await sut.ExecuteQuery(Database, "DELETE FROM customers", CancellationToken.None);

        result.Should().StartWith("ERROR: Only SELECT statements");
    }

    [Fact]
    public async Task ExecuteQuery_UnreachableServer_ReturnsGenericError()
    {
        var sut = CreateSut();

        var result = await sut.ExecuteQuery(Database, "SELECT 1", CancellationToken.None);

        result.Should().Be("ERROR: the query failed. Check the server log for details.");
    }

    [Fact]
    public async Task SampleTableData_UnreachableServer_ReturnsGenericError()
    {
        var sut = new MariaDbDataSampling(CreateOptions(), NullLogger<MariaDbDataSampling>.Instance);

        var result = await sut.SampleTableData(Database, "customers", 5, CancellationToken.None);

        result.Should().Be("ERROR: the query failed. Check the server log for details.");
    }

    private static MariaDbQuery CreateSut() => new(CreateOptions(), NullLogger<MariaDbQuery>.Instance);

    private static IOptions<MariaDbEngineOptions> CreateOptions() =>
        Options.Create(new MariaDbEngineOptions { Databases = { [Database] = UnreachableConnectionString } });
}
