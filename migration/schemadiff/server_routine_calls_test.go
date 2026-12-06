package schemadiff_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/migration/schemadiff"
)

// routineCallingViews declares functions f and abs in database app and views
// that call them by a bare name: v in app, and w in b, which declares no f.
func routineCallingViews() *schemamodel.Database {
	return &schemamodel.Database{
		Schemas: []schemamodel.Schema{{Name: "app"}, {Name: "b"}},
		Functions: []schemamodel.Function{
			{Name: "app.f", Parameters: "x int", Returns: "int", Volatility: "IMMUTABLE", Body: "RETURN x"},
			{Name: "app.abs", Parameters: "x int", Returns: "int", Volatility: "IMMUTABLE", Body: "RETURN 100"},
		},
		Views: []schemamodel.View{
			{Name: "app.v", Body: "SELECT F(1) AS a, abs(2) AS b"},
			{Name: "b.w", Body: "SELECT f(1) AS a"},
		},
	}
}

// TestCompareWithDatabaseInfo_QualifiesARoutineCallOfAWholeServerView writes
// the view's database in front of a bare call of a function declared there,
// in the view a whole-server plan creates: such a plan runs in a session that
// selects no database, where MySQL refuses the bare call with Error 1046 and
// MariaDB with Error 1305. A function of the name of a built-in keeps its bare
// call, which reaches the built-in, and a view in a database that declares no
// such function keeps its call as declared.
func TestCompareWithDatabaseInfo_QualifiesARoutineCallOfAWholeServerView(t *testing.T) {
	for _, dialect := range []string{platform.MySQL, platform.MariaDB} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)

			diff, err := schemadiff.CompareWithDatabaseInfo(
				t.Context(), routineCallingViews(), &catalog.Database{},
				catalog.ServerInfo{Dialect: dialect, WholeServer: true}, nil, must.Must(builtin.New()),
			)

			c.Assert(err, qt.IsNil)
			c.Assert(diff.ViewsAdded, qt.HasLen, 2)
			c.Assert(diff.ViewsAdded[0].Body, qt.Equals, "SELECT `app`.F(1) AS a, abs(2) AS b")
			c.Assert(diff.ViewsAdded[1].Body, qt.Equals, "SELECT f(1) AS a")
		})
	}
}

// TestCompareWithDatabaseInfo_QualifiesARoutineCallOfAReplacedWholeServerView
// writes the database in front of the call in a view the plan replaces, which
// the server resolves when it replaces the view as when it creates one.
func TestCompareWithDatabaseInfo_QualifiesARoutineCallOfAReplacedWholeServerView(t *testing.T) {
	c := qt.New(t)
	current := &catalog.Database{
		Schemas: []catalog.Schema{{Name: "app"}, {Name: "b"}},
		Views:   []catalog.View{{Schema: "app", Name: "v", Body: "select 1 AS `a`"}},
	}

	diff, err := schemadiff.CompareWithDatabaseInfo(
		t.Context(), routineCallingViews(), current,
		catalog.ServerInfo{Dialect: platform.MySQL, WholeServer: true}, nil, must.Must(builtin.New()),
	)

	c.Assert(err, qt.IsNil)
	c.Assert(diff.ViewsModified, qt.HasLen, 1)
	c.Assert(diff.ViewsModified[0].Desired.Body, qt.Equals, "SELECT `app`.F(1) AS a, abs(2) AS b")
	c.Assert(diff.ViewsAdded, qt.HasLen, 1)
	c.Assert(diff.ViewsAdded[0].Body, qt.Equals, "SELECT f(1) AS a")
}

// TestCompareWithDatabaseInfo_KeepsARoutineCallOfAOneDatabaseView is the
// control: a connection to one database selects it, so the bare call reaches
// the function and the view is created as declared.
func TestCompareWithDatabaseInfo_KeepsARoutineCallOfAOneDatabaseView(t *testing.T) {
	c := qt.New(t)
	desired := &schemamodel.Database{
		Functions: []schemamodel.Function{{Name: "f", Parameters: "x int", Returns: "int", Volatility: "IMMUTABLE", Body: "RETURN x"}},
		Views:     []schemamodel.View{{Name: "v", Body: "SELECT f(1) AS a"}},
	}

	diff, err := schemadiff.CompareWithDatabaseInfo(
		t.Context(), desired, &catalog.Database{}, catalog.ServerInfo{Dialect: platform.MySQL, Schema: "app"}, nil, must.Must(builtin.New()),
	)

	c.Assert(err, qt.IsNil)
	c.Assert(diff.ViewsAdded, qt.HasLen, 1)
	c.Assert(diff.ViewsAdded[0].Body, qt.Equals, "SELECT f(1) AS a")
}
