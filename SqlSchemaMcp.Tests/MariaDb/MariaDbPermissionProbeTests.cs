using FluentAssertions;
using SqlSchemaMcp.MariaDb.Security;
using Xunit;

namespace SqlSchemaMcp.Tests.MariaDb;

public sealed class MariaDbPermissionProbeTests
{
    [Fact]
    public async Task ProbeAsync_UnreachableServer_ReportsUnreachableNotWritable()
    {
        var sut = new MariaDbPermissionProbe();

        var result = await sut.ProbeAsync("legacy", "Server=127.0.0.1;Port=1;User ID=ro;Password=x;Connection Timeout=1", CancellationToken.None);

        result.Reachable.Should().BeFalse();
        result.CanWrite.Should().BeFalse();
        result.Database.Should().Be("legacy");
    }
}
