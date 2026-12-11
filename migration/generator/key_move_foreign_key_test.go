package generator_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/migration/generator"
	"ptah.run/migration/schemadiff"
)

// planSQLServerBothWays is planBothWays on SQL Server over a catalog whose
// read resolved names: the rollback's projection reads an addition beside a
// held constraint as a conflict unless the server resolved both names.
func planSQLServerBothWays(c *qt.C, desired *schemamodel.Database, current *catalog.Database, names ...string) *generator.BidirectionalSchemaPlan {
	c.Helper()
	var resolved []identifier.ResolvedName
	for _, name := range append([]string{"dbo"}, names...) {
		resolved = append(resolved, identifier.ResolvedName{Name: name, Key: name})
	}
	runtime := must.Must(builtin.New())
	caps := capability.ForDialect(platform.SQLServer)
	diff, err := schemadiff.CompareWithDatabaseInfo(c.Context(), desired, current, catalog.ServerInfo{
		Dialect: platform.SQLServer, Capabilities: caps,
		IdentifierSemantics: identifier.ForSQLServerCatalog("SQL_Latin1_General_CP1_CI_AS").WithResolvedNames(resolved),
	}, nil, runtime)
	c.Assert(err, qt.IsNil)
	plan, err := generator.PlanBidirectionalSchemaDiff(c.Context(), generator.BidirectionalSchemaPlanOptions{
		Runtime: runtime, Diff: diff, DesiredSchema: desired, CurrentSchema: current, Dialect: platform.SQLServer, Capabilities: caps,
	})
	c.Assert(err, qt.IsNil)
	return plan
}

// TestSQLServerKeyMoveBesideAKeptForeignKey_HappyPath moves the primary key
// of u from id to k while the declaration keeps the foreign key c.fk_c over
// u (id) and adds a UNIQUE over id for it (p2). SQL Server refuses to drop a
// key a foreign key references with error 3725, so the foreign key leaves
// first and comes back, unchanged, after the keys. The rollback drops the
// UNIQUE ahead of the foreign key it adds back too: added beside it, the
// foreign key binds to the UNIQUE, and the drop of the UNIQUE after it fails
// with error 3725.
func TestSQLServerKeyMoveBesideAKeptForeignKey_HappyPath(t *testing.T) {
	c := qt.New(t)
	current := &catalog.Database{
		Tables: []catalog.Table{
			{Name: "u", Columns: []catalog.Column{
				{Name: "id", DataType: "int", IsNullable: "NO", IsPrimaryKey: true},
				{Name: "k", DataType: "int", IsNullable: "NO"},
			}},
			{Name: "c", Columns: []catalog.Column{
				{Name: "id", DataType: "int", IsNullable: "NO", IsPrimaryKey: true},
				{Name: "uid", DataType: "int", IsNullable: "YES"},
			}},
		},
		Constraints: []catalog.Constraint{
			{Name: "u_a", TableName: "u", Type: "PRIMARY KEY", ColumnName: "id", ColumnNames: []string{"id"}},
			{Name: "c_pk", TableName: "c", Type: "PRIMARY KEY", ColumnName: "id", ColumnNames: []string{"id"}},
			{
				Name: "fk_c", TableName: "c", Type: "FOREIGN KEY", ColumnName: "uid", ColumnNames: []string{"uid"},
				ForeignTable: new("u"), ForeignColumn: new("id"), ForeignColumns: []string{"id"},
				DeleteRule: new("NO ACTION"), UpdateRule: new("NO ACTION"),
			},
		},
	}
	desired := &schemamodel.Database{
		Tables: []schemamodel.Table{
			{StructName: "U", Name: "u", PrimaryKey: []string{"k"}, PrimaryKeyName: "u_b"},
			{StructName: "C", Name: "c", PrimaryKey: []string{"id"}, PrimaryKeyName: "c_pk"},
		},
		Fields: []schemamodel.Field{
			{StructName: "U", Name: "id", Type: "int"},
			{StructName: "U", Name: "k", Type: "int", Primary: true},
			{StructName: "C", Name: "id", Type: "int", Primary: true},
			{StructName: "C", Name: "uid", Type: "int", Nullable: true, Foreign: "u(id)", ForeignKeyName: "fk_c"},
		},
		Constraints: []schemamodel.Constraint{{StructName: "U", Table: "u", Name: "u_id_uq", Type: "UNIQUE", Columns: []string{"id"}}},
	}

	plan := planSQLServerBothWays(c, desired, current, "u", "c", "id", "k", "uid", "u_a", "u_b", "c_pk", "fk_c", "u_id_uq", "u_pkey", "c_pkey")

	c.Assert(columnChangeStatements(plan.Forward.Nodes), qt.DeepEquals, []string{
		"drop fk_c", "drop u_a", "add u_b", "add u_id_uq", "add fk_c",
	})
	c.Assert(columnChangeStatements(plan.Reverse.Nodes), qt.DeepEquals, []string{
		"drop fk_c", "drop u_b", "drop u_id_uq", "add u_a", "add fk_c",
	})
}

// TestSQLServerKeyRenameBesideAnAddedForeignKey_HappyPath renames the primary
// key of u from u_a to u_b in place while c gains fk_c over u (id) (zren).
// The key is renamed and stays: dropped ahead of the additions as a key the
// added foreign key references, u_a would be gone before the rename runs and
// u_b never added, and the ADD of fk_c fails with error 1750.
func TestSQLServerKeyRenameBesideAnAddedForeignKey_HappyPath(t *testing.T) {
	c := qt.New(t)
	current := &catalog.Database{
		Tables: []catalog.Table{
			{Name: "u", Columns: []catalog.Column{{Name: "id", DataType: "int", IsNullable: "NO", IsPrimaryKey: true}}},
			{Name: "c", Columns: []catalog.Column{
				{Name: "id", DataType: "int", IsNullable: "NO", IsPrimaryKey: true},
				{Name: "uid", DataType: "int", IsNullable: "YES"},
			}},
		},
		Constraints: []catalog.Constraint{
			{Name: "u_a", TableName: "u", Type: "PRIMARY KEY", ColumnName: "id", ColumnNames: []string{"id"}},
			{Name: "c_pk", TableName: "c", Type: "PRIMARY KEY", ColumnName: "id", ColumnNames: []string{"id"}},
		},
	}
	desired := &schemamodel.Database{
		Tables: []schemamodel.Table{
			{StructName: "U", Name: "u", PrimaryKey: []string{"id"}, PrimaryKeyName: "u_b"},
			{StructName: "C", Name: "c", PrimaryKey: []string{"id"}, PrimaryKeyName: "c_pk"},
		},
		Fields: []schemamodel.Field{
			{StructName: "U", Name: "id", Type: "int", Primary: true},
			{StructName: "C", Name: "id", Type: "int", Primary: true},
			{StructName: "C", Name: "uid", Type: "int", Nullable: true, Foreign: "u(id)", ForeignKeyName: "fk_c"},
		},
	}

	plan := planSQLServerBothWays(c, desired, current, "u", "c", "id", "uid", "u_a", "u_b", "c_pk", "fk_c", "u_pkey", "c_pkey")

	c.Assert(columnChangeStatements(plan.Forward.Nodes), qt.DeepEquals, []string{"rename u_a to u_b", "add fk_c"})
	c.Assert(columnChangeStatements(plan.Reverse.Nodes), qt.DeepEquals, []string{"rename u_b to u_a", "drop fk_c"})
}
