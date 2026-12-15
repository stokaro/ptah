package generator_test

import (
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
)

// referencedFromOutside is dbo.u, keyed on id under the primary key PK_u, with
// a column j, a column k under the unique constraint u_k and a column m under the unique
// index ux_m, while
// the foreign key s2.fk_s2 of a schema the read leaves out references the
// columns of refs.
func referencedFromOutside(key string, extra ...catalog.Constraint) *catalog.Database {
	return &catalog.Database{
		Tables: []catalog.Table{{Name: "u", Schema: "dbo", Columns: []catalog.Column{
			{Name: "id", DataType: "int", IsNullable: "NO", IsPrimaryKey: true},
			{Name: "j", DataType: "int", IsNullable: "NO"},
			{Name: "k", DataType: "int", IsNullable: "NO"},
			{Name: "m", DataType: "int", IsNullable: "NO"},
		}}},
		Constraints: append([]catalog.Constraint{
			{Name: "PK_u", TableName: "u", Schema: "dbo", Type: "PRIMARY KEY", ColumnNames: []string{"id"}, ColumnName: "id"},
		}, extra...),
		Indexes: []catalog.Index{{Name: "ux_m", TableName: "u", Schema: "dbo", Columns: []string{"m"}, IsUnique: true}},
		RemovalBlockers: []catalog.RemovalBlocker{
			{Schema: "dbo", Table: "u", Kind: catalog.RemovalBlockerForeignKey, Name: "s2.fk_s2", Columns: []string{"id"}, Key: key},
		},
	}
}

// heldUniqueK is the unique constraint u_k on dbo.u (k).
var heldUniqueK = catalog.Constraint{Name: "u_k", TableName: "u", Schema: "dbo", Type: "UNIQUE", ColumnNames: []string{"k"}, ColumnName: "k"}

// declaredU declares dbo.u with the primary key on key, id or j, and the
// unique constraint u_k on k and the unique index ux_m on m where kept says
// so.
func declaredU(key string, keptUK, keptUXM bool) *schemamodel.Database {
	desired := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "u", Name: "u", PrimaryKey: []string{key}}},
		Fields: []schemamodel.Field{
			{StructName: "u", Name: "id", Type: "int", Primary: key == "id"},
			{StructName: "u", Name: "j", Type: "int", Primary: key == "j"},
			{StructName: "u", Name: "k", Type: "int"},
			{StructName: "u", Name: "m", Type: "int"},
		},
	}
	uk := schemamodel.Constraint{StructName: "u", Table: "u", Name: "u_k", Type: "UNIQUE", Columns: []string{"k"}}
	uxm := schemamodel.Index{StructName: "u", Name: "ux_m", Fields: []string{"m"}, Unique: true}
	desired.Constraints = slices.DeleteFunc([]schemamodel.Constraint{uk}, func(schemamodel.Constraint) bool { return !keptUK })
	desired.Indexes = slices.DeleteFunc([]schemamodel.Index{uxm}, func(schemamodel.Index) bool { return !keptUXM })
	return desired
}

// TestSQLServerDropUnderAForeignKeyFromOutside_FailurePath plans a change
// that drops a key or a table that a foreign key in a schema the read leaves
// out references. The plan never sees the key, so it cannot drop it first and
// add it back, and SQL Server refuses the drop after the plan has started:
// error 3725 for a key, error 3726 for the table, measured on SQL Server 2025
// (stokaro/ptah#7409). The plan is refused before anything runs, naming the
// foreign key and its schema.
func TestSQLServerDropUnderAForeignKeyFromOutside_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		key     string
		held    []catalog.Constraint
		desired *schemamodel.Database
		wantErr string
	}{
		{
			name: "the primary key moves", key: "PK_u", desired: declaredU("j", false, true),
			wantErr: `the plan drops primary key constraint "PK_u" of table "dbo.u"`,
		},
		{
			name: "the unique constraint goes", key: "U_K", held: []catalog.Constraint{heldUniqueK}, desired: declaredU("id", false, true),
			wantErr: `the plan drops unique constraint "u_k" of table "dbo.u"`,
		},
		{
			name: "the unique index goes", key: "ux_m", desired: declaredU("id", false, false),
			wantErr: `the plan drops unique index "ux_m" of table "dbo.u"`,
		},
		{
			name: "the table goes", key: "PK_u", desired: &schemamodel.Database{},
			wantErr: `the plan drops table "dbo.u"`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			names := []string{"PK_u", "dbo", "id", "j", "k", "m", "u", "u_pkey", "ux_m"}
			plan, err := planUnderClasses(c, test.desired, referencedFromOutside(test.key, test.held...), names, [][]string{{"U_K", "u_k"}})

			c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidSchemaDiff)
			c.Assert(err, qt.ErrorMatches, `(?s).*`+test.wantErr+`, which foreign key "s2\.fk_s2" references from schema "s2", `+
				`a schema this run does not read;.* add schema "s2" to the schemas the run reads with --schemas \(--schema in ptah-compat\)`)
			c.Assert(plan, qt.IsNil)
		})
	}
}

// TestSQLServerDropBesideAForeignKeyFromOutside_HappyPath is the control of
// [TestSQLServerDropUnderAForeignKeyFromOutside_FailurePath]: the foreign key
// of the schema the read leaves out references the unique index ux_m rather
// than the primary key the plan moves, so the plan runs.
func TestSQLServerDropBesideAForeignKeyFromOutside_HappyPath(t *testing.T) {
	c := qt.New(t)

	plan, err := planSQLServer(c, declaredU("j", false, true), referencedFromOutside("ux_m"))

	c.Assert(err, qt.IsNil)
	c.Assert(plan.Forward.Nodes, qt.Not(qt.HasLen), 0)
}

// SQL Server's catalog can distinguish index names that differ in case. A
// foreign key bound to one index leaves the other available to drop.
func TestSQLServerDropBesideACaseSensitiveForeignKeyFromOutside_HappyPath(t *testing.T) {
	c := qt.New(t)
	current := referencedFromOutside("UX_M")
	current.Indexes = append(current.Indexes, catalog.Index{Name: "UX_M", TableName: "u", Schema: "dbo", Columns: []string{"j"}, IsUnique: true})
	current.RemovalBlockers[0].Columns = []string{"j"}
	desired := declaredU("id", false, false)
	desired.Indexes = append(desired.Indexes, schemamodel.Index{StructName: "u", Name: "UX_M", Fields: []string{"j"}, Unique: true})

	names := []string{"PK_u", "dbo", "id", "j", "k", "m", "u", "u_pkey", "UX_M", "ux_m"}
	plan, err := planUnderClasses(c, desired, current, names, nil)

	c.Assert(err, qt.IsNil)
	c.Assert(plan.Forward.Diff.IndexesRemoved, qt.HasLen, 1)
	c.Assert(plan.Forward.Diff.IndexesRemoved[0].Name, qt.Equals, "ux_m")
	c.Assert(plan.Forward.Nodes, qt.Not(qt.HasLen), 0)
}
