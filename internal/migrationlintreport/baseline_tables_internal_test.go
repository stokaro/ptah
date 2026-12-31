package migrationlintreport

// White-box testing required: the report contains findings, so its output
// cannot show how many tables the baseline reader had to copy, nor which storage
// it read for a table without a server that has one.

import (
	"fmt"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/mysql/mysqlschema"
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

// TestBaselineColumnsCarryTheStorageOfTheTable pins what a MySQL read says of a
// table beside its columns: the storage engine of an ordinary table, and whether
// the table is partitioned, in a form the model holds or not.
func TestBaselineColumnsCarryTheStorageOfTheTable(t *testing.T) {
	c := qt.New(t)
	storage, err := mysqlschema.ObserveStorage(schemaext.Facets{}, "utf8mb4", "InnoDB", "InnoDB")
	c.Assert(err, qt.IsNil)
	split, err := mysqlschema.WithObservedPartition(storage, &mysqlschema.ObservedPartition{Method: mysqlschema.PartitionHash, Expr: "id", Count: 2})
	c.Assert(err, qt.IsNil)
	unreadable := objectidentity.NewBuilder(identifier.ForDialect("mysql")).TableParts("", "nested")
	coverage, err := mysqlschema.PartitionCoverage(schemaext.Observed, schemaext.Knowledge{State: schemaext.Complete}, []schemaext.SubjectCoverage{{
		Kind: mysqlschema.PartitionKind, Subject: unreadable, Knowledge: schemaext.Knowledge{State: schemaext.Unrepresentable, Reason: "subpartitions"}}})
	c.Assert(err, qt.IsNil)
	id := []catalog.Column{{Name: "id"}}
	source := &catalog.Database{FeatureCoverage: coverage, Tables: []catalog.Table{
		{Name: "plain", Type: "BASE TABLE", Facets: storage, Columns: id},
		{Name: "split", Type: "BASE TABLE", Facets: split, Columns: id},
		{Name: "nested", Type: "BASE TABLE", Facets: storage, Columns: id},
		{Name: "history", Type: "SYSTEM VERSIONED", Facets: storage, Columns: id},
		{Name: "bare", Type: "BASE TABLE", Columns: id},
	}}

	type facts struct {
		Table, Engine string
		Partitioned   bool
	}
	var got []facts
	for _, column := range baselineColumnsOf(source, 1) {
		got = append(got, facts{Table: column.Table, Engine: column.TableEngine, Partitioned: column.TablePartitioned})
	}
	c.Assert(got, qt.DeepEquals, []facts{
		{Table: "plain", Engine: "InnoDB"},
		{Table: "split", Engine: "InnoDB", Partitioned: true},
		{Table: "nested", Engine: "InnoDB", Partitioned: true},
		{Table: "history"},
		{Table: "bare"},
	})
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
