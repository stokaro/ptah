package schemadiff_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/migration/schemadiff"
)

// twoUnnamedChecks declares table t with columns id and v and two CHECKs at
// table level that name no constraint, as `//ptah:schema:constraint
// type="CHECK"` without a name declares them.
func twoUnnamedChecks() *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "t", Name: "t"}},
		Fields: []schemamodel.Field{
			{StructName: "t", Name: "id", Type: "INTEGER", Primary: true},
			{StructName: "t", Name: "v", Type: "INTEGER", Nullable: true},
		},
		Constraints: []schemamodel.Constraint{
			{StructName: "t", Type: "CHECK", Table: "t", CheckExpression: "v > 0"},
			{StructName: "t", Type: "CHECK", Table: "t", CheckExpression: "v < 100"},
		},
	}
}

// serverNamedChecksRead is the read of table t in schema holding the two CHECKs
// under the names given, with their conditions as the server prints them.
func serverNamedChecksRead(schema string, names [2]string, conditions [2]string) *catalog.Database {
	table := catalog.Table{Name: "t", Schema: schema, Type: "BASE TABLE", Columns: []catalog.Column{
		{Name: "id", DataType: "integer", UDTName: "int4", IsNullable: "NO", IsPrimaryKey: true},
		{Name: "v", DataType: "integer", UDTName: "int4", IsNullable: "YES"},
	}}
	database := &catalog.Database{Tables: []catalog.Table{table}}
	for i, name := range names {
		database.Constraints = append(database.Constraints, catalog.Constraint{
			Name: name, TableName: "t", Schema: schema, Type: "CHECK",
			ColumnName: "v", ColumnNames: []string{"v"}, CheckClause: new(conditions[i]),
		})
	}
	return database
}

// serverInfo is the server a live read of dialect reports, connected to schema.
func serverInfo(dialect, schema string) catalog.ServerInfo {
	semantics := identifier.ForDialect(dialect)
	semantics.DefaultSchema = schema
	return catalog.ServerInfo{Dialect: dialect, Schema: schema, IdentifierSemantics: semantics}
}

// TestCompare_ServerNamedCheck_HappyPath compares two unnamed table CHECKs
// with the CHECKs the server created for them, under the names it gave them.
// PostgreSQL and MySQL keep no record of who chose a name, so the name the
// server gives an unnamed CHECK of the condition is what pairs them, and
// nothing is planned. Keyed by name alone, each declaration is added again on
// every run and the server's CHECK dropped.
func TestCompare_ServerNamedCheck_HappyPath(t *testing.T) {
	tests := []struct {
		name       string
		dialect    string
		schema     string
		names      [2]string
		conditions [2]string
	}{
		{
			name: "PostgreSQL", dialect: "postgres", schema: "public",
			names: [2]string{"t_v_check", "t_v_check1"}, conditions: [2]string{"(v > 0)", "(v < 100)"},
		},
		{
			name: "PostgreSQL, numbered past a CHECK dropped earlier", dialect: "postgres", schema: "public",
			names: [2]string{"t_v_check2", "t_v_check3"}, conditions: [2]string{"(v > 0)", "(v < 100)"},
		},
		{
			name: "CockroachDB", dialect: "cockroachdb", schema: "public",
			names: [2]string{"check_v", "check_v1"}, conditions: [2]string{"v > 0", "v < 100"},
		},
		{
			name: "MySQL", dialect: "mysql", schema: "app",
			names: [2]string{"t_chk_1", "t_chk_2"}, conditions: [2]string{"(`v` > 0)", "(`v` < 100)"},
		},
		{
			name: "MariaDB", dialect: "mariadb", schema: "app",
			names: [2]string{"CONSTRAINT_1", "CONSTRAINT_2"}, conditions: [2]string{"`v` > 0", "`v` < 100"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			diff, err := schemadiff.CompareWithDatabaseInfo(t.Context(), twoUnnamedChecks(),
				serverNamedChecksRead(test.schema, test.names, test.conditions),
				serverInfo(test.dialect, test.schema), nil, must.Must(builtin.New()))

			c.Assert(err, qt.IsNil)
			c.Assert(diff.ConstraintsAdded, qt.HasLen, 0)
			c.Assert(diff.ConstraintsRemoved, qt.HasLen, 0)
		})
	}
}

// TestCompare_ServerNamedCheck_NotPaired holds the controls: a name the server
// does not give an unnamed CHECK of the condition is compared by its name, as
// any named constraint is, so the declaration is added and the held CHECK
// dropped; and a server-shaped name whose condition differs is a changed
// CHECK.
func TestCompare_ServerNamedCheck_NotPaired(t *testing.T) {
	tests := []struct {
		name       string
		dialect    string
		schema     string
		names      [2]string
		conditions [2]string
		removed    []string
	}{
		{
			name: "PostgreSQL, a name the author chose", dialect: "postgres", schema: "public",
			names: [2]string{"v_positive", "t_v_check1"}, conditions: [2]string{"(v > 0)", "(v < 100)"},
			removed: []string{"v_positive"},
		},
		{
			name: "PostgreSQL, another column's name", dialect: "postgres", schema: "public",
			names: [2]string{"t_w_check", "t_v_check1"}, conditions: [2]string{"(v > 0)", "(v < 100)"},
			removed: []string{"t_w_check"},
		},
		{
			name: "MySQL, a name the author chose", dialect: "mysql", schema: "app",
			names: [2]string{"t_chk_one", "t_chk_2"}, conditions: [2]string{"(`v` > 0)", "(`v` < 100)"},
			removed: []string{"t_chk_one"},
		},
		{
			name: "MySQL, another table's name", dialect: "mysql", schema: "app",
			names: [2]string{"u_chk_1", "t_chk_2"}, conditions: [2]string{"(`v` > 0)", "(`v` < 100)"},
			removed: []string{"u_chk_1"},
		},
		{
			name: "MariaDB, a name the author chose", dialect: "mariadb", schema: "app",
			names: [2]string{"CONSTRAINT_01", "CONSTRAINT_2"}, conditions: [2]string{"`v` > 0", "`v` < 100"},
			removed: []string{"CONSTRAINT_01"},
		},
		{
			name: "MySQL, another condition", dialect: "mysql", schema: "app",
			names: [2]string{"t_chk_1", "t_chk_2"}, conditions: [2]string{"(`v` > 1)", "(`v` < 100)"},
			removed: []string{"t_chk_1"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			diff, err := schemadiff.CompareWithDatabaseInfo(t.Context(), twoUnnamedChecks(),
				serverNamedChecksRead(test.schema, test.names, test.conditions),
				serverInfo(test.dialect, test.schema), nil, must.Must(builtin.New()))

			c.Assert(err, qt.IsNil)
			c.Assert(diff.ConstraintsAdded.Names(), qt.DeepEquals, []string{""})
			c.Assert(diff.ConstraintsRemoved.Names(), qt.DeepEquals, test.removed)
		})
	}
}
