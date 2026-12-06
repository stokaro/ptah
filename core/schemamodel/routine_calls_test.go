package schemamodel_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
)

// A name inside a string or a comment is not a call. The callee holds its
// caller's name followed by a parenthesis only in text the server does not
// run, so the only edge is the real call, and the callee comes first although
// it is declared second. Read as a call, the name closes a cycle, the cycle
// keeps the written order, and the server refuses the caller because its
// callee does not exist yet (stokaro/ptah#6519).
func TestFinalize_OrdersACalleeFirstWhenItNamesItsCallerOnlyInText(t *testing.T) {
	tests := []struct {
		name       string
		calleeBody string
	}{
		{name: "single-quoted string", calleeBody: "SELECT length('see caller()')"},
		{name: "doubled quote inside a string", calleeBody: "SELECT length('it''s caller()')"},
		{name: "dollar-quoted string", calleeBody: "SELECT length($t$see caller()$t$)"},
		{name: "line comment", calleeBody: "SELECT 1 -- see caller()\n"},
		{name: "block comment", calleeBody: "SELECT /* see caller() */ 1"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			database := &schemamodel.Database{Functions: []schemamodel.Function{
				{Name: "caller", Returns: "int", Body: "SELECT callee()"},
				{Name: "callee", Returns: "int", Body: tc.calleeBody},
			}}

			schemamodel.Finalize(database)

			c.Assert(database.FunctionDependencies["callee"], qt.HasLen, 0)
			c.Assert(routineSignatures(database.Functions), qt.DeepEquals, []string{
				"function callee()",
				"function caller()",
			})
		})
	}
}

// A call after a string or a comment that one engine family closes early and
// the other keeps open is still a call. The body is read both ways and a call
// either reading finds counts, so neither family's reading can hide it.
func TestFinalize_FindsACallEitherEngineFamilyReadsAsCode(t *testing.T) {
	tests := []struct {
		name       string
		callerBody string
	}{
		{
			name:       "PostgreSQL ends the string at the backslash",
			callerBody: "SELECT 'a\\'; SELECT callee(); -- '",
		},
		{
			name:       "MySQL ends the comment at the first */",
			callerBody: "SELECT 1 /* outer /* inner */ + callee() */",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			database := &schemamodel.Database{Functions: []schemamodel.Function{
				{Name: "caller", Returns: "int", Body: tc.callerBody},
				{Name: "callee", Returns: "int", Body: "SELECT 1"},
			}}

			schemamodel.Finalize(database)

			c.Assert(database.FunctionDependencies["caller"], qt.DeepEquals, []string{"callee"})
			c.Assert(routineSignatures(database.Functions), qt.DeepEquals, []string{
				"function callee()",
				"function caller()",
			})
		})
	}
}
