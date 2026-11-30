using System.Collections.Generic;
using System.Data;
using System.Globalization;
using System.Linq;
using System.Text;
using FAnsi;
using FAnsi.Discovery;
using NUnit.Framework;
using TypeGuesser;

namespace FAnsiTests.Table;

internal sealed class LongNamesTests : DatabaseTests
{
    [TestCaseSource(typeof(All), nameof(All.DatabaseTypes))]
    public void Test_LongTableName_CreateAndReadBack(DatabaseType dbType)
    {
        var db = GetTestDatabase(dbType);

        var tableName = new StringBuilder(db.Server.GetQuerySyntaxHelper().MaximumTableLength)
            .Append('a', db.Server.GetQuerySyntaxHelper().MaximumTableLength).ToString();
        var columnName = new StringBuilder(db.Server.GetQuerySyntaxHelper().MaximumColumnLength)
            .Append('b', db.Server.GetQuerySyntaxHelper().MaximumColumnLength).ToString();

        var tbl = db.CreateTable(tableName,
            [new DatabaseColumnRequest(columnName, new DatabaseTypeRequest(typeof(string), 100))]);

        Assert.Multiple(() =>
        {
            Assert.That(tbl.Exists());
            Assert.That(tbl.GetRuntimeName(), Is.EqualTo(tableName).IgnoreCase);
        });

        var col = tbl.DiscoverColumn(columnName);
        Assert.That(col, Is.Not.Null);
        Assert.That(col.GetRuntimeName(), Is.EqualTo(columnName).IgnoreCase);
    }

    /// <summary>
    ///     Creates tables with the names RDMP gives its query cache and its staging tables, which are longer than the 30
    ///     characters Oracle names were once held to, with a primary key (whose constraint is named after the table) and a
    ///     column with a long name, and checks that rows can be inserted, bulk inserted and read back.
    /// </summary>
    [TestCaseSource(typeof(LongNamesTests), nameof(NamesLongerThan30))]
    public void Test_NamesLongerThan30_CreateInsertAndReadBack(DatabaseType dbType, string tableName)
    {
        const string longColumnName = "AVeryLongColumnNameOfMoreThanThirtyCharacters";

        var db = GetTestDatabase(dbType);

        var tbl = db.CreateTable(tableName,
        [
            new DatabaseColumnRequest("Id", new DatabaseTypeRequest(typeof(int))) { IsPrimaryKey = true },
            new DatabaseColumnRequest(longColumnName, new DatabaseTypeRequest(typeof(string), 100))
        ]);

        try
        {
            Assert.Multiple(() =>
            {
                Assert.That(tbl.Exists());
                Assert.That(tbl.GetRuntimeName(), Is.EqualTo(tableName).IgnoreCase);
                Assert.That(db.DiscoverTables(false).Select(static t => t.GetRuntimeName()),
                    Has.Some.EqualTo(tableName).IgnoreCase);
            });

            var col = tbl.DiscoverColumn(longColumnName);
            Assert.Multiple(() =>
            {
                Assert.That(col.GetRuntimeName(), Is.EqualTo(longColumnName).IgnoreCase);
                Assert.That(tbl.DiscoverColumn("Id").IsPrimaryKey);
            });

            tbl.Insert(new Dictionary<string, object> { { "Id", 1 }, { longColumnName, "fish" } });

            // Insert and bulk insert name their parameters after the columns, so the long name is used there too
            using (var toUpload = new DataTable())
            {
                toUpload.Columns.Add("Id", typeof(int));
                toUpload.Columns.Add(longColumnName, typeof(string));
                toUpload.Rows.Add(2, "chips");

                using var bulk = tbl.BeginBulkInsert(CultureInfo.InvariantCulture);
                Assert.That(bulk.Upload(toUpload), Is.EqualTo(1));
            }

            using var dt = tbl.GetDataTable();
            Assert.That(dt.Rows.Cast<DataRow>().Select(r => r[col.GetRuntimeName()]),
                Is.EquivalentTo(new object[] { "fish", "chips" }));
        }
        finally
        {
            tbl.Drop();
        }
    }

    private static IEnumerable<TestCaseData> NamesLongerThan30()
    {
        foreach (var dbType in All.DatabaseTypes)
        {
            yield return new TestCaseData(dbType, "CachedAggregateConfigurationResults");
            yield return new TestCaseData(dbType, "TEST_SCRATCHAREA_MYTABLE_STAGING");
        }
    }

    [TestCaseSource(typeof(All), nameof(All.DatabaseTypes))]
    public void Test_LongDatabaseNames_CreateAndReadBack(DatabaseType dbType)
    {
        if (dbType == DatabaseType.Sqlite)
            Assert.Ignore("SQLite database names are file paths subject to OS path limits");

        AssertCanCreateDatabases();

        var db = GetTestDatabase(dbType);

        var sb = new StringBuilder();

        for (var i = 0; i < db.Server.GetQuerySyntaxHelper().MaximumDatabaseLength; i++)
            sb.Append('a');
        if (dbType == DatabaseType.PostgreSql)
            db.Server.CreateDatabase(sb.ToString());
        var db2 = db.Server.ExpectDatabase(sb.ToString());
        if (dbType != DatabaseType.PostgreSql)
            db2.Create(true);

        Assert.Multiple(() =>
        {
            Assert.That(db2.Exists());
            Assert.That(db2.GetRuntimeName(), Is.EqualTo(sb.ToString()).IgnoreCase);
        });

        db2.Drop();
    }
}
