package mysql_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/internal/planner/dialects/mysql"
	"ptah.run/migration/planner"
)

// handover is a diff that drops the function calc and creates the procedure
// of that name.
func handover(created schemamodel.Function) *difftypes.SchemaDiff {
	created.Name, created.Kind, created.Body = "calc", schemamodel.FunctionKindProcedure, "BEGIN NULL; END;"
	return &difftypes.SchemaDiff{
		FunctionsAdded:   difftypes.FunctionChanges{{Function: created}},
		FunctionsRemoved: difftypes.FunctionChanges{{Function: schemamodel.Function{Name: "calc"}}},
	}
}

func TestPlanner_RefusesADropWhoseCreateIsANote(t *testing.T) {
	tests := []struct {
		name, dialect, want string
		caps                capability.Capabilities
		created             schemamodel.Function
	}{
		{name: "another language on Oracle", dialect: platform.Oracle, caps: capability.Oracle23(),
			created: schemamodel.Function{Language: "plpgsql"},
			want: `(?s).*procedure calc would take the place of the function of that name, and the plan would drop the function and create nothing: ` +
				`it is written in plpgsql, which this server does not run`},
		{name: "another language on SQL Server", dialect: platform.SQLServer, caps: capability.ForDialect(platform.SQLServer),
			created: schemamodel.Function{Language: "plpgsql"},
			want:    `(?s).*create nothing: it is written in plpgsql, which this server does not run`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			nodes, err := mysql.NewForDialect(test.dialect, test.caps).GenerateMigrationAST(t.Context(), must.Must(builtin.New()), handover(test.created))
			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(nodes, qt.IsNil)
		})
	}
}

// TestPlanner_KeepsTheNoteOfARoutineThatReplacesNothing plans a routine Oracle
// gets no CREATE for beside the removal of another one. Nothing makes room for
// it, so the plan goes on.
func TestPlanner_KeepsTheNoteOfARoutineThatReplacesNothing(t *testing.T) {
	c := qt.New(t)
	diff := handover(schemamodel.Function{Language: "plpgsql"})
	diff.FunctionsRemoved[0].Name = "other"
	nodes, err := mysql.NewForDialect(platform.Oracle, capability.Oracle23()).GenerateMigrationAST(t.Context(), must.Must(builtin.New()), diff)
	c.Assert(err, qt.IsNil)
	c.Assert(nodes, qt.HasLen, 2)
}

func TestPlanner_DropsARoutineForOneItCreates(t *testing.T) {
	tests := []struct {
		name, dialect string
		caps          capability.Capabilities
		created       schemamodel.Function
	}{
		{name: "Oracle", dialect: platform.Oracle, caps: capability.Oracle23(), created: schemamodel.Function{Language: "plsql", Parameters: "p IN NUMBER DEFAULT 1"}},
		{name: "a parameter default on SQL Server", dialect: platform.SQLServer, caps: capability.ForDialect(platform.SQLServer),
			created: schemamodel.Function{Parameters: "@a int = 5"}},
		{name: "names of their own on MySQL", dialect: platform.MySQL, caps: capability.MySQL84(), created: schemamodel.Function{Language: "plpgsql"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			nodes, err := mysql.NewForDialect(test.dialect, test.caps).GenerateMigrationAST(t.Context(), must.Must(builtin.New()), handover(test.created))
			c.Assert(err, qt.IsNil)
			c.Assert(nodes, qt.HasLen, 2)
		})
	}
}

func oracleRoutineHandover(name string) *difftypes.SchemaDiff {
	diff := handover(schemamodel.Function{Language: "plpgsql"})
	names := identifier.ForDialect(platform.Oracle)
	names.DefaultSchema = "APP"
	diff.IdentifierSemantics = &names
	diff.FunctionsRemoved[0].Name = "CALC"
	diff.FunctionsAdded[0].Name = name
	return diff
}

func TestPlanner_RefusesOracleHandoverInDefaultSchema(t *testing.T) {
	c := qt.New(t)
	diff := oracleRoutineHandover("APP.CALC")

	nodes, err := planner.GenerateSchemaDiffAST(t.Context(), must.Must(builtin.New()), diff, platform.Oracle)
	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(err, qt.ErrorMatches, `(?s).*procedure APP\.CALC would take the place of the function.*`)
	c.Assert(nodes, qt.IsNil)
}

func TestPlanner_AllowsOracleRoutinesInDifferentSchemas(t *testing.T) {
	c := qt.New(t)
	diff := oracleRoutineHandover("OTHER.CALC")

	nodes, err := planner.GenerateSchemaDiffAST(t.Context(), must.Must(builtin.New()), diff, platform.Oracle)
	c.Assert(err, qt.IsNil)
	c.Assert(nodes, qt.HasLen, 2)
}
