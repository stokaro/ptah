package schemadiff_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/migration/schemadiff"
)

// sqlServerTables declares u, keyed by id, and t, whose u_id the database
// keys to u, with the constraints given. Neither names a schema, as a
// description of dbo does not.
func sqlServerTables(constraints ...schemamodel.Constraint) *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "u", Name: "u"}, {StructName: "t", Name: "t"}},
		Fields: []schemamodel.Field{
			{StructName: "u", Name: "id", Type: "int", Primary: true},
			{StructName: "t", Name: "id", Type: "int", Primary: true},
			{StructName: "t", Name: "u_id", Type: "int", Nullable: true},
		},
		Constraints: constraints,
	}
}

// sqlServerKey is the unnamed key from t.u_id to u a declaration states.
var sqlServerKey = schemamodel.Constraint{
	StructName: "t", Type: "FOREIGN KEY", Table: "t", Columns: []string{"u_id"}, ForeignTable: "u", ForeignColumns: []string{"id"},
}

// sqlServerHolding is a read of dbo that covers no particular schema, so it
// writes t, u and the key's target without dbo, as the SQL Server reader
// does. t holds a key to u the server named, enabled or disabled.
func sqlServerHolding(disabled bool) *catalog.Database {
	column := func(name string, key bool) catalog.Column {
		nullable := "YES"
		if key {
			nullable = "NO"
		}
		return catalog.Column{Name: name, DataType: "int", UDTName: "int", IsNullable: nullable, IsPrimaryKey: key}
	}
	return &catalog.Database{
		Tables: []catalog.Table{
			{Name: "u", Type: "BASE TABLE", Columns: []catalog.Column{column("id", true)}},
			{Name: "t", Type: "BASE TABLE", Columns: []catalog.Column{column("id", true), column("u_id", false)}},
		},
		Constraints: []catalog.Constraint{
			{Name: "PK__u__1", TableName: "u", Type: "PRIMARY KEY", ColumnName: "id", ColumnNames: []string{"id"}, GeneratedName: true},
			{Name: "PK__t__1", TableName: "t", Type: "PRIMARY KEY", ColumnName: "id", ColumnNames: []string{"id"}, GeneratedName: true},
			{
				Name: "FK__t__u_id__2", TableName: "t", Type: "FOREIGN KEY", GeneratedName: true,
				ColumnName: "u_id", ColumnNames: []string{"u_id"},
				ForeignTable: new("u"), ForeignColumn: new("id"), ForeignColumns: []string{"id"},
				DeleteRule: new("NO ACTION"), UpdateRule: new("NO ACTION"),
				Disabled: disabled, NotValid: disabled,
			},
		},
	}
}

// TestCompare_SQLServerServerNamedKeyNamesItsTargetAsTheReadDoes compares a
// read of dbo that wrote t and the table a server-named key of t references
// without a schema. The removal and the enabling find the key by its columns
// and that table, in a lookup the server resolves when it runs, so they name
// u as the read does, as every other statement of the plan names t: for a
// login whose default schema app holds both tables, [t] and [u] both resolve
// in app. A literal dbo.u would look for a key of app.t into dbo.u.
func TestCompare_SQLServerServerNamedKeyNamesItsTargetAsTheReadDoes(t *testing.T) {
	info := catalog.ServerInfo{Dialect: "sqlserver", Schema: "dbo"}

	t.Run("removed", func(t *testing.T) {
		c := qt.New(t)
		diff, err := schemadiff.CompareWithDatabaseInfo(t.Context(), sqlServerTables(), sqlServerHolding(false),
			info, nil, must.Must(builtin.New()))
		c.Assert(err, qt.IsNil)
		c.Assert(diff.ConstraintsRemoved, qt.HasLen, 1)
		c.Assert(diff.ConstraintsRemoved[0].ForeignTable, qt.Equals, "u")
		c.Assert(diff.ConstraintsRemoved[0].TableName, qt.Equals, "t")
	})

	t.Run("enabled", func(t *testing.T) {
		c := qt.New(t)
		diff, err := schemadiff.CompareWithDatabaseInfo(t.Context(), sqlServerTables(sqlServerKey), sqlServerHolding(true),
			info, nil, must.Must(builtin.New()))
		c.Assert(err, qt.IsNil)
		c.Assert(diff.ConstraintsValidated, qt.DeepEquals, []difftypes.ConstraintValidation{{
			TableName: "t", Name: "FK__t__u_id__2", Type: "FOREIGN KEY", GeneratedName: true, Columns: []string{"u_id"},
			ForeignTable: "u", HeldDisabled: true,
		}})
	})
}
