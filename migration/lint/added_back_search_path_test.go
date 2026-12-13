package lint_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/lintext"
	"ptah.run/migration/lint"
)

// onPath is the options of an apply gate that read state from a target whose
// read wrote the tables of schema without a schema and that resolves a table
// written without a schema along path.
func onPath(schema string, path []string, state ...lintext.BaselineConstraint) lint.Options {
	return lint.Options{
		Dialect: "sqlserver", ConstraintsAtStart: state, DefaultSchemaAtStart: schema, SearchPathAtStart: path,
	}
}

// heldCheckIn is a CHECK named ck on schema.t of condition check.
func heldCheckIn(schema, check string) lintext.BaselineConstraint {
	return lintext.BaselineConstraint{Version: 2, Schema: schema, Table: "t", Name: "ck", Kind: lintext.BaselineCheck, Check: check}
}

// bareCheckAddBack drops ck from t, written without a schema, and adds back
// the condition ([n]>(0)).
const bareCheckAddBack = "ALTER TABLE t DROP CONSTRAINT ck;\nALTER TABLE t ADD CONSTRAINT ck CHECK (([n]>(0)));"

// TestAnalyzeFS_AddedBackAlongTheSearchPath_HappyPath pins that a table
// written without a schema is the one of the first schema of the target's
// search path that holds it: on a path app, dbo whose app holds no t, the
// file's t is dbo.t.
func TestAnalyzeFS_AddedBackAlongTheSearchPath_HappyPath(t *testing.T) {
	c := qt.New(t)
	options := onPath("app", []string{"app", "dbo"},
		heldCheckIn("dbo", "([n]>(0))"),
		lintext.BaselineConstraint{Version: 2, Schema: "app", Table: "u", Name: "pk_u", Kind: lintext.BaselinePrimaryKey, Columns: []string{"id"}})

	got := analyzeAddedBackOptions(c, bareCheckAddBack, options)

	c.Assert(got, qt.IsNil)
}

// TestAnalyzeFS_AddedBackAlongTheSearchPath_FailurePath pins the states
// whose table a name without a schema resolves to is not the one holding the
// condition added back. A URL that selects s1 does not move where SQL Server
// resolves t: a read of s1 alone cannot say what dbo.t holds. A path whose
// first schema was not read cannot rule out a t there, and a t of a schema
// off the path is not the one the server resolves.
func TestAnalyzeFS_AddedBackAlongTheSearchPath_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		options lint.Options
	}{
		{
			name:    "a URL that selects s1, the server resolving in dbo",
			options: onPath("s1", []string{"dbo"}, heldCheckIn("s1", "([n]>(0))")),
		},
		{
			name:    "the first schema of the path not read",
			options: onPath("dbo", []string{"app", "dbo"}, heldCheckIn("", "([n]>(0))")),
		},
		{
			name:    "a table of a schema off the path",
			options: onPath("app", []string{"app", "dbo"}, heldCheckIn("s1", "([n]>(0))")),
		},
		{
			name: "dbo resolving t, s1 holding the condition",
			options: onPath("dbo", []string{"dbo"},
				heldCheckIn("", "([n]>(10))"), heldCheckIn("s1", "([n]>(0))")),
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := analyzeAddedBackOptions(c, bareCheckAddBack, test.options)

			c.Assert(got, qt.DeepEquals, []string{"integrity/drop-untyped-constraint"})
		})
	}
}
