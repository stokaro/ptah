package routineloss_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/difftypes"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/routineloss"
)

// changedParameters is a diff that replaces the procedure dbo.p.
func changedParameters(held, declared string) *difftypes.SchemaDiff {
	return &difftypes.SchemaDiff{FunctionsModified: []difftypes.FunctionDiff{{
		FunctionName: "dbo.p", CurrentSignature: &held, Changes: map[string]string{"parameters": held + " -> " + declared},
		Desired: schemamodel.Function{Name: "dbo.p", Kind: schemamodel.FunctionKindProcedure, Parameters: declared},
	}}}
}

func TestReport_NamesWhatARoutineLoses(t *testing.T) {
	const reason = ", because the schema file leaves it out; a schema file that an earlier version of Ptah wrote leaves it out too, " +
		"so inspect the database again if the change is not meant\n"
	result := &difftypes.SchemaDiff{FunctionsModified: []difftypes.FunctionDiff{{
		FunctionName: "dbo.f", Changes: map[string]string{"returns": "@r TABLE (x int) -> table"},
		Desired: schemamodel.Function{Name: "dbo.f", Returns: "table"},
	}}}
	tests := []struct {
		name    string
		diff    *difftypes.SchemaDiff
		dialect string
		want    string
	}{
		{name: "an output parameter", dialect: "sqlserver", diff: changedParameters("@a int, @b int output", "@a int, @b int"),
			want: "warning: the plan replaces procedure dbo.p, and parameter @b loses OUTPUT" + reason},
		{name: "two parameters", dialect: "sqlserver", diff: changedParameters("@ids [dbo].[id_list] readonly, @t datetime2(3)", "@ids id_list, @t datetime2"),
			want: "warning: the plan replaces procedure dbo.p, and parameter @ids loses READONLY, parameter @t loses the size (3)" + reason},
		{name: "a default", dialect: "sqlserver", diff: changedParameters("@a int = 5", "@a int"),
			want: "warning: the plan replaces procedure dbo.p, and parameter @a loses the default 5" + reason},
		{name: "a result table", dialect: "sqlserver", diff: result,
			want: "warning: the plan replaces function dbo.f, and it loses its result table @r TABLE (x int)" + reason},
		{name: "two defaults on Oracle", dialect: "oracle", diff: changedParameters("p in number default 5, note in varchar2 default 'a, b'", "p NUMBER, note IN VARCHAR2"),
			want: "warning: the plan replaces procedure dbo.p, and parameter p loses the default 5, parameter note loses the default 'a, b'" + reason},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			var out strings.Builder
			routineloss.Report(&out, test.diff, test.dialect)
			c.Assert(out.String(), qt.Equals, test.want)
		})
	}
}

func TestReport_SaysNothing(t *testing.T) {
	tests := []struct {
		name, dialect string
		diff          *difftypes.SchemaDiff
	}{
		{name: "an attribute more", dialect: "sqlserver", diff: changedParameters("@a int", "@a int = 5 output")},
		{name: "another type", dialect: "sqlserver", diff: changedParameters("@a int output", "@a bigint")},
		{name: "a parameter less", dialect: "sqlserver", diff: changedParameters("@a int, @b int output", "@a int")},
		{name: "another default", dialect: "sqlserver", diff: changedParameters("@a int = 5", "@a int = 6")},
		{name: "another default on Oracle", dialect: "oracle", diff: changedParameters("p in number default 5", "p in number := 6")},
		{name: "a parameter less on Oracle", dialect: "oracle", diff: changedParameters("p in number, q in number default 5", "p in number")},
		{name: "a body change on Oracle", dialect: "oracle", diff: &difftypes.SchemaDiff{FunctionsModified: []difftypes.FunctionDiff{
			{FunctionName: "p", CurrentSignature: new("p in number default 5"), Changes: map[string]string{"body": "a -> b"}}}}},
		{name: "a server with signatures of another kind", dialect: "postgres", diff: changedParameters("@a int output", "@a int")},
		{name: "no change", dialect: "sqlserver", diff: &difftypes.SchemaDiff{}},
		{name: "no diff", dialect: "sqlserver"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			var out strings.Builder
			routineloss.Report(&out, test.diff, test.dialect)
			routineloss.Report(nil, test.diff, test.dialect)
			c.Assert(out.String(), qt.Equals, "")
		})
	}
}
