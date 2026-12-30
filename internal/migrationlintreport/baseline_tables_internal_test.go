package migrationlintreport

// White-box testing required: the report contains findings, so its output
// cannot show how many tables the baseline reader had to copy.

import (
	"fmt"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/internal/lintbaseline"
	"ptah.run/migration/lint"
)

func TestBaselineProjectionKeepsTouchedTablesAndFallsBack(t *testing.T) {
	c := qt.New(t)
	file := func(version int64, words ...string) lint.File {
		return lint.File{IsUp: true, Version: version, Statements: []lint.Statement{{Words: words}}}
	}
	files := []lint.File{
		file(1, "ALTER", "TABLE", "IF", "EXISTS", "\"orders\"", "DROP", "COLUMN", "note"),
		file(1, "ALTER", "TABLE", "customers", "ADD", "COLUMN", "name", "TEXT"),
		file(2, "ALTER", "TABLE", "orders", "DROP", "COLUMN", "note"),
		file(2, "DROP", "VIEW", "report"),
		file(3, "ALTER", "TABLE", "orders", "ADD", "COLUMN", "link", "INT", "REFERENCES", "customers", "(", "id", ")"),
		file(4, "ALTER", "TABLE", "[app]", ".", "[orders]", "ALTER", "COLUMN", "note", "SET", "NOT", "NULL"),
	}
	scopes := baselineTablesByVersion(files)
	c.Assert(scopes[1], qt.DeepEquals, baselineTables{"ORDERS": true, "CUSTOMERS": true})
	c.Assert(scopes[2], qt.IsNil)
	c.Assert(scopes[3], qt.IsNil)
	c.Assert(scopes[4], qt.DeepEquals, baselineTables{"ORDERS": true})

	source := &catalog.Database{}
	for _, name := range []string{"orders", "customers", "other"} {
		source.Tables = append(source.Tables, catalog.Table{Name: name, Columns: []catalog.Column{{Name: "id"}}})
		source.Indexes = append(source.Indexes, catalog.Index{TableName: name, Name: "ix"})
		source.Constraints = append(source.Constraints, catalog.Constraint{TableName: name, Name: "ck", Type: "CHECK"})
	}
	subset := scopes[1].project(source)
	c.Assert(baselineColumnsOf(subset, 1), qt.DeepEquals, baselineColumnsOf(source, 1)[:2])
	c.Assert(baselineIndexesOf(subset, 1), qt.DeepEquals, baselineIndexesOf(source, 1)[:2])
	c.Assert(lintbaseline.Constraints(subset, 1), qt.DeepEquals, lintbaseline.Constraints(source, 1)[:2])
	c.Assert(scopes[2].project(source), qt.Equals, source)
	source.Tables[2].Schema = "elsewhere"
	c.Assert(scopes[1].project(source), qt.Equals, source)
}

func BenchmarkBaselineColumns(b *testing.B) {
	schema := &catalog.Database{}
	for i := range 200 {
		table := catalog.Table{Name: fmt.Sprintf("t%d", i)}
		for j := range 21 {
			table.Columns = append(table.Columns, catalog.Column{Name: fmt.Sprintf("c%d", j)})
		}
		schema.Tables = append(schema.Tables, table)
	}
	scope := baselineTables{"T1": true}
	b.ReportAllocs()
	for b.Loop() {
		baselineColumnsOf(scope.project(schema), 1)
	}
}
