package atlasreport_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/platform/capability"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/atlasreport"
)

// The SQL format ends each statement's batch where the dialect has batches. A
// SQL Server CREATE VIEW must open its batch, so a table and a view written
// without GO between them fail where the document runs; with GO after every
// statement the document runs as written. PostgreSQL has no batches and its
// document carries none.
func TestSchemaInspectSQLEndsEachBatch_HappyPath(t *testing.T) {
	rows := []struct {
		name, dialect string
		want          string
	}{
		{
			name: "SQL Server", dialect: "sqlserver",
			want: "CREATE TABLE [t] (\n  [id] INT CONSTRAINT [t_pkey] PRIMARY KEY\n);\nGO\n" +
				"CREATE VIEW [v] AS\nSELECT id FROM t\n;\nGO\n",
		},
		{
			name: "PostgreSQL", dialect: "postgres",
			want: "CREATE TABLE \"t\" (\n  \"id\" INTEGER PRIMARY KEY NOT NULL\n);\n\n" +
				"CREATE VIEW \"v\" AS\nSELECT id FROM t\n;\n",
		},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			schema := &schemamodel.Database{
				Tables: []schemamodel.Table{{StructName: "t", Name: "t"}},
				Fields: []schemamodel.Field{{StructName: "t", Name: "id", Type: "INTEGER", Primary: true}},
				Views:  []schemamodel.View{{Name: "v", Body: "SELECT id FROM t"}},
			}
			report, err := atlasreport.NewSchemaInspectReport(c.Context(), schema, &catalog.Database{},
				catalog.ServerInfo{Dialect: row.dialect, Capabilities: capability.ForDialect(row.dialect)}, nil, atlasreport.SchemaInspectReportOptions{}, inspectRuntime(c))
			c.Assert(err, qt.IsNil)

			sql, err := report.MarshalSQL()

			c.Assert(err, qt.IsNil)
			c.Assert(sql, qt.Equals, row.want)
		})
	}
}
