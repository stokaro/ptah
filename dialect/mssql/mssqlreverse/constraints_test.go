package mssqlreverse_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemaprojection"
	"ptah.run/dialect/mssql/mssqlreverse"
	"ptah.run/dialect/mssql/mssqlschema"
)

// keyChangeRequest renames the primary key of items from items_a to items_b
// beside a CHECK on n, as the forward plan leaves the table.
func keyChangeRequest(target string) schemaprojection.ConstraintRequest {
	before := schemaprojection.TableState{
		Table: catalog.Table{Name: "items", Schema: "dbo", Columns: []catalog.Column{
			{Name: "id", DataType: "int", IsNullable: "NO"},
			{Name: "n", DataType: "bigint", IsNullable: "YES"},
		}},
		Indexes: []catalog.Index{{Name: "items_n_idx", TableName: "items", Schema: "dbo", Columns: []string{"n"}}},
		Constraints: []catalog.Constraint{
			{Name: "items_a", TableName: "items", Schema: "dbo", Type: "PRIMARY KEY", ColumnName: "id", ColumnNames: []string{"id"}},
			{Name: "items_n_check", TableName: "items", Schema: "dbo", Type: "CHECK", CheckClause: new("([n]>(0))")},
		},
	}
	after := before.Clone()
	after.Constraints[0].Name = "items_b"
	return schemaprojection.ConstraintRequest{
		Target: target, Identifiers: identifier.ForDialect("sqlserver"), Before: before, After: after,
		Changes: []schemaprojection.ConstraintChange{
			{Before: new(before.Constraints[0].Clone())},
			{After: new(after.Constraints[0].Clone())},
		},
	}
}

// A key change leaves the captured indexes, columns and the other
// constraints as the request states them: without the projection the reverse
// plan has no table to start from and drops none of the CHECKs a column
// change of the rollback has to move.
func TestConstraints_ProjectConstraints_HappyPath(t *testing.T) {
	c := qt.New(t)
	request := keyChangeRequest("sqlserver")

	result, err := mssqlreverse.Constraints{}.ProjectConstraints(c.Context(), request)

	c.Assert(err, qt.IsNil)
	c.Assert(result.Unavailable, qt.Equals, "")
	c.Assert(result.State, qt.DeepEquals, &request.After)
}

func TestConstraints_ProjectConstraints_FailurePath(t *testing.T) {
	t.Run("another target", func(t *testing.T) {
		c := qt.New(t)

		result, err := mssqlreverse.Constraints{}.ProjectConstraints(c.Context(), keyChangeRequest("postgres"))

		c.Assert(err, qt.ErrorIs, schemaprojection.ErrInvalid)
		c.Assert(err, qt.ErrorMatches, `.*SQL Server constraint projection received target "postgres"`)
		c.Assert(result, qt.DeepEquals, schemaprojection.ConstraintResult{})
	})
	t.Run("a constraint with facets", func(t *testing.T) {
		c := qt.New(t)
		request := keyChangeRequest("sqlserver")
		facets, err := mssqlschema.WithObservedRoutineOptions(schemaext.Facets{}, mssqlschema.RoutineOptions{Recompile: true})
		c.Assert(err, qt.IsNil)
		request.Changes[1].After.Facets = facets

		result, err := mssqlreverse.Constraints{}.ProjectConstraints(c.Context(), request)

		c.Assert(err, qt.IsNil)
		c.Assert(result.State, qt.IsNil)
		c.Assert(result.Unavailable, qt.Equals, "constraint facets require their owner's lifecycle projection")
	})
}
