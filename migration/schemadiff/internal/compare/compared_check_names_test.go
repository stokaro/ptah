package compare_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/migration/schemadiff/internal/compare"
)

// foreignKeyBesideACheck is zfkc: t.n_check references u, so its foreign key
// derives fk_t_n_check, and fk_t holds a CHECK nobody named on n, which
// derives the same name.
func foreignKeyBesideACheck() *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{
			{StructName: "U", Name: "u", PrimaryKey: []string{"id"}},
			{StructName: "T", Name: "t", PrimaryKey: []string{"id"}},
			{StructName: "F", Name: "fk_t", PrimaryKey: []string{"id"}},
		},
		Fields: []schemamodel.Field{
			{StructName: "U", Name: "id", Type: "int", Primary: true},
			{StructName: "T", Name: "id", Type: "int", Primary: true},
			{StructName: "T", Name: "n_check", Type: "int", Nullable: true, Foreign: "u(id)"},
			{StructName: "F", Name: "id", Type: "int", Primary: true},
			{StructName: "F", Name: "n", Type: "int", Nullable: true, Check: "n > 0"},
		},
	}
}

// heldTables is the database zfkc leaves after its up: the three tables with
// their columns. A column CHECK joins the compared set only where its column
// exists.
func heldTables() *catalog.Database {
	column := func(name string) catalog.Column {
		return catalog.Column{Name: name, DataType: "int", IsNullable: "YES"}
	}
	return &catalog.Database{Tables: []catalog.Table{
		{Name: "u", Columns: []catalog.Column{column("id")}},
		{Name: "t", Columns: []catalog.Column{column("id"), column("n_check")}},
		{Name: "fk_t", Columns: []catalog.Column{column("id"), column("n")}},
	}}
}

// TestComparedCheckConstraints_NamesTheForeignKeysFirst_HappyPath reads the
// CHECKs a comparison asks the server about under the names the plan gives
// them (zfkc). SQL Server keeps constraint names per schema, and the plan
// names the foreign keys before the CHECKs, so the CHECK on fk_t.n is
// fk_t_n_check1. Named before the foreign keys, the CHECK is asked about as
// fk_t_n_check, the comparison misses fk_t_n_check1 on the server, and every
// plan drops and adds it again. The input keeps its names.
func TestComparedCheckConstraints_NamesTheForeignKeysFirst_HappyPath(t *testing.T) {
	c := qt.New(t)
	desired := foreignKeyBesideACheck()

	checks := compare.ComparedCheckConstraints(desired, heldTables(), platform.SQLServer, identifier.ForDialect(platform.SQLServer))

	c.Assert(checks, qt.HasLen, 1)
	c.Assert(checks[0].Name, qt.Equals, "fk_t_n_check1")
	c.Assert(desired.Fields[2].ForeignKeyName, qt.Equals, "")
}
