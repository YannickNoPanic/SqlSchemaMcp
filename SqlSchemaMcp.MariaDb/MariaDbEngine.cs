using SqlSchemaMcp.Abstractions;
using SqlSchemaMcp.Abstractions.Capabilities;
using SqlSchemaMcp.MariaDb.Data;

namespace SqlSchemaMcp.MariaDb;

public sealed class MariaDbEngine(
    MariaDbSchema schema,
    MariaDbSchemaSnapshot schemaSnapshot,
    MariaDbQuery query,
    MariaDbDataSampling dataSampling)
    : IDatabaseEngine, ISchemaCapability, ISchemaSnapshotCapability, IReadOnlyQueryCapability, IDataSamplingCapability
{
    public DatabaseEngine Kind => DatabaseEngine.MariaDb;

    public Task<string> ListTables(string database, string? schemaFilter, string? nameFilter, CancellationToken ct) =>
        schema.ListTables(database, schemaFilter, nameFilter, ct);

    public Task<string> ListViews(string database, string? nameFilter, CancellationToken ct) =>
        schema.ListViews(database, nameFilter, ct);

    public Task<string> ListProcedures(string database, string? nameFilter, CancellationToken ct) =>
        schema.ListProcedures(database, nameFilter, ct);

    public Task<string> ListFunctions(string database, string? nameFilter, CancellationToken ct) =>
        schema.ListFunctions(database, nameFilter, ct);

    public Task<string> GetTableSchema(string database, string tableName, CancellationToken ct) =>
        schema.GetTableSchema(database, tableName, ct);

    public Task<string> GetViewDefinition(string database, string viewName, CancellationToken ct) =>
        schema.GetViewDefinition(database, viewName, ct);

    public Task<string> GetProcedureDefinition(string database, string procName, CancellationToken ct) =>
        schema.GetProcedureDefinition(database, procName, ct);

    public Task<string> GetFunctionDefinition(string database, string functionName, CancellationToken ct) =>
        schema.GetFunctionDefinition(database, functionName, ct);

    public Task<string> FindReferences(string database, string objectName, CancellationToken ct) =>
        schema.FindReferences(database, objectName, ct);

    public Task<string> SearchDefinitions(string database, string keyword, CancellationToken ct) =>
        schema.SearchDefinitions(database, keyword, ct);

    public Task<SchemaSnapshot> GetSchemaSnapshot(string database, CancellationToken ct) =>
        schemaSnapshot.GetSchemaSnapshot(database, ct);

    public Task<string> ExecuteQuery(string database, string sql, CancellationToken ct) =>
        query.ExecuteQuery(database, sql, ct);

    public Task<string> SampleTableData(string database, string tableName, int rows, CancellationToken ct) =>
        dataSampling.SampleTableData(database, tableName, rows, ct);

    public Task<string> AnalyzeColumnDistribution(string database, string tableName, string columnName, CancellationToken ct) =>
        dataSampling.AnalyzeColumnDistribution(database, tableName, columnName, ct);

    public Task<string> FindNullableColumnsWithNoNulls(string database, string tableName, CancellationToken ct) =>
        dataSampling.FindNullableColumnsWithNoNulls(database, tableName, ct);

    public Task<string> FindDuplicateRows(string database, string tableName, string columns, int top, CancellationToken ct) =>
        dataSampling.FindDuplicateRows(database, tableName, columns, top, ct);
}
