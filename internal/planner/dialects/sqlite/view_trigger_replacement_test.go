package sqlite_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/migration/planner"
)

func TestPlannerReplacesViewAndRestoresTriggers_HappyPath(t *testing.T) {
	c := qt.New(t)
	declared := schemamodel.Trigger{
		Name: "declared", Table: "main.v", Timing: "INSTEAD OF", Event: "INSERT", Body: "BEGIN SELECT NEW.b; END",
	}
	modified := schemamodel.Trigger{
		Name: "changed", Table: "v", Timing: "INSTEAD OF", Event: "UPDATE", Body: "BEGIN SELECT NEW.b; END",
	}
	const stored = "CREATE TRIGGER kept INSTEAD OF DELETE ON v BEGIN SELECT OLD.a; END"
	diff := &difftypes.SchemaDiff{
		ViewsModified:     []difftypes.ViewDiff{{ViewName: "v", Desired: schemamodel.View{Name: "v", Body: "SELECT a, b FROM t"}}},
		DeclaredTriggers:  []schemamodel.Trigger{declared, modified},
		TriggersModified:  []difftypes.TriggerDiff{{TriggerName: "changed", TableName: "v", Desired: modified}},
		CurrentOutOfScope: catalog.TableParts{Triggers: []catalog.Trigger{{Table: "v", Name: "kept", Definition: stored}}},
	}

	sql, err := planner.GenerateSchemaDiffSQL(t.Context(), must.Must(builtin.New()), diff, platform.SQLite)

	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Contains, `DROP VIEW IF EXISTS "v";`)
	c.Assert(strings.Count(sql, `CREATE TRIGGER "declared"`), qt.Equals, 1)
	c.Assert(strings.Count(sql, `CREATE TRIGGER "changed"`), qt.Equals, 1)
	c.Assert(sql, qt.Contains, stored+";")
}

func TestPlannerRefusesViewReplacementWhenAnExcludedTriggerCannotBeRestored_FailurePath(t *testing.T) {
	c := qt.New(t)
	diff := &difftypes.SchemaDiff{
		ViewsModified:     []difftypes.ViewDiff{{ViewName: "v", Desired: schemamodel.View{Name: "v", Body: "SELECT a, b FROM t"}}},
		CurrentOutOfScope: catalog.TableParts{Triggers: []catalog.Trigger{{Table: "v", Name: "kept"}}},
	}

	nodes, err := planner.GenerateSchemaDiffAST(t.Context(), must.Must(builtin.New()), diff, platform.SQLite)

	c.Assert(nodes, qt.IsNil)
	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(err, qt.ErrorMatches, `(?s).*rebuilding view v cannot keep trigger kept.*no statement to create it again.*`)
}
