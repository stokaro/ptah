package sqlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/engine/builtin"
)

// statedViewSecurity returns the clause facets state, nil when they state none.
func statedViewSecurity(c *qt.C, facets schemaext.Facets) *chschema.DesiredViewSecurity {
	c.Helper()
	security, _, err := schemaext.FacetAs[*chschema.DesiredViewSecurity](facets, chschema.ViewSecurityKind)
	c.Assert(err, qt.IsNil)
	return security
}

func bobsRights() *chschema.DesiredViewSecurity {
	return &chschema.DesiredViewSecurity{ViewSecurity: chschema.ViewSecurity{Mode: chschema.SecurityDefiner, Definer: "bob"}}
}

func TestRead_ClickHouseViewSecurity_HappyPath(t *testing.T) {
	tests := []struct {
		name, clause string
		want         *chschema.DesiredViewSecurity
	}{
		{"both parts", "DEFINER = bob SQL SECURITY DEFINER ", bobsRights()},
		{"the other order", "SQL SECURITY DEFINER DEFINER = `bob` ", bobsRights()},
		{"an account alone", "definer = bob ", bobsRights()},
		{"the account that runs the statement", "DEFINER = CURRENT_USER SQL SECURITY DEFINER ", &chschema.DesiredViewSecurity{ViewSecurity: chschema.ViewSecurity{Mode: chschema.SecurityDefiner}}},
		{"INVOKER", "SQL SECURITY INVOKER ", &chschema.DesiredViewSecurity{ViewSecurity: chschema.ViewSecurity{Mode: chschema.SecurityInvoker}}},
		{"no clause", "", nil},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := readWithOwners([]byte("CREATE VIEW v "+test.clause+"AS SELECT id AS definer FROM src;"), platform.ClickHouse)

			c.Assert(err, qt.IsNil)
			c.Assert(database.Views, qt.HasLen, 1)
			c.Assert(database.Views[0].Body, qt.Equals, "SELECT id AS definer FROM src")
			c.Assert(statedViewSecurity(c, database.Views[0].Facets), qt.DeepEquals, test.want)
		})
	}
}

// The clause follows each clause a materialized view may state, and that clause
// keeps its own value.
func TestRead_ClickHouseMaterializedViewSecurity_HappyPath(t *testing.T) {
	tests := []struct {
		name, clauses string
		storage       *chschema.DesiredViewStorage
	}{
		{"alone", "", nil},
		{"after a target", "TO dst ", &chschema.DesiredViewStorage{ViewTarget: chschema.ViewTarget{Table: "dst"}}},
		{
			"after a key called definer", "ENGINE = MergeTree ORDER BY definer ",
			&chschema.DesiredViewStorage{Inner: &chschema.InnerStorage{Engine: "MergeTree", OrderBy: "definer", PrimaryKey: "definer"}},
		},
		{
			"after settings", "(`id` UInt64) ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 4096 ",
			&chschema.DesiredViewStorage{Inner: &chschema.InnerStorage{
				Columns: "`id` UInt64", Engine: "MergeTree", OrderBy: "id", PrimaryKey: "id", Settings: "index_granularity = 4096",
			}},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := readWithOwners([]byte("CREATE MATERIALIZED VIEW mv "+test.clauses+"DEFINER = bob SQL SECURITY DEFINER AS SELECT id FROM src;"), platform.ClickHouse)

			c.Assert(err, qt.IsNil)
			c.Assert(database.MaterializedViews, qt.HasLen, 1)
			view := database.MaterializedViews[0]
			storage, _, err := schemaext.FacetAs[*chschema.DesiredViewStorage](view.Facets, chschema.ViewStorageKind)
			c.Assert(err, qt.IsNil)
			c.Assert(storage, qt.DeepEquals, test.storage)
			c.Assert(statedViewSecurity(c, view.Facets), qt.DeepEquals, bobsRights())
			c.Assert(view.Body, qt.Equals, "SELECT id FROM src")
		})
	}
}

func TestRead_ClickHouseViewSecurity_FailurePath(t *testing.T) {
	tests := []struct{ name, statement, want string }{
		{"an unknown mode", "CREATE VIEW v SQL SECURITY OWNER AS SELECT 1;", `(?s).*view v: ClickHouse view security clause: .*mode "OWNER".*`},
		{"no mode", "CREATE VIEW v SQL SECURITY AS SELECT 1;", `(?s).*view v: ClickHouse view security clause: SQL SECURITY names no mode.*`},
		{"a clause stated twice", "CREATE VIEW v DEFINER = bob DEFINER = carl AS SELECT 1;", `(?s).*view v: .*it states DEFINER twice.*`},
		{
			"INVOKER on a materialized view", "CREATE MATERIALIZED VIEW mv TO dst SQL SECURITY INVOKER AS SELECT 1;",
			`(?s).*materialized view mv: ClickHouse refuses SQL SECURITY INVOKER on a materialized view; state DEFINER or NONE.*`,
		},
		{"storage after the clause", "CREATE MATERIALIZED VIEW mv SQL SECURITY NONE ENGINE = MergeTree ORDER BY id AS SELECT 1;", `(?s).*materialized view mv: .*does not belong after it.*`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			_, _, err := readWithOwners([]byte(test.statement), platform.ClickHouse)

			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, test.want)
		})
	}
}

// A schedule may depend on a view whose name is a word that opens the next
// clause. Behind a dot the word is part of the name.
func TestRead_ClickHouseScheduleDependsOnAViewNamedLikeAClause(t *testing.T) {
	c := qt.New(t)

	database, _, err := readWithOwners([]byte("CREATE MATERIALIZED VIEW mv REFRESH EVERY 1 DAY DEPENDS ON app.definer, app.sql TO dst "+
		"DEFINER = bob SQL SECURITY DEFINER AS SELECT 1 AS id;"), platform.ClickHouse)

	c.Assert(err, qt.IsNil)
	view := database.MaterializedViews[0]
	schedule, _, err := schemaext.FacetAs[*chschema.DesiredRefresh](view.Facets, chschema.RefreshKind)
	c.Assert(err, qt.IsNil)
	c.Assert(schedule.DependsOn, qt.DeepEquals, []string{"app.definer", "app.sql"})
	storage, _, err := schemaext.FacetAs[*chschema.DesiredViewStorage](view.Facets, chschema.ViewStorageKind)
	c.Assert(err, qt.IsNil)
	c.Assert(storage, qt.DeepEquals, &chschema.DesiredViewStorage{ViewTarget: chschema.ViewTarget{Table: "dst"}})
	c.Assert(statedViewSecurity(c, view.Facets), qt.DeepEquals, bobsRights())
}

// Behind a dot, AS is the name of the target table and does not begin the query.
func TestRead_ClickHouseViewWritesToATableNamedAs(t *testing.T) {
	c := qt.New(t)

	database, _, err := readWithOwners([]byte("CREATE MATERIALIZED VIEW mv TO app.as DEFINER = bob SQL SECURITY DEFINER AS SELECT 1 AS id;"), platform.ClickHouse)

	c.Assert(err, qt.IsNil)
	view := database.MaterializedViews[0]
	c.Assert(view.Body, qt.Equals, "SELECT 1 AS id")
	storage, _, err := schemaext.FacetAs[*chschema.DesiredViewStorage](view.Facets, chschema.ViewStorageKind)
	c.Assert(err, qt.IsNil)
	c.Assert(storage, qt.DeepEquals, &chschema.DesiredViewStorage{ViewTarget: chschema.ViewTarget{Schema: "app", Table: "as"}})
	c.Assert(statedViewSecurity(c, view.Facets), qt.DeepEquals, bobsRights())
}

// A document of another dialect keeps its own rule for the words.
func TestRead_ViewSecurityOfAnotherDialectIsNoClickHouseClause(t *testing.T) {
	c := qt.New(t)

	database, _, err := readWithOwners([]byte("CREATE SQL SECURITY INVOKER VIEW v AS SELECT 1 AS id;"), platform.MySQL)

	c.Assert(err, qt.IsNil)
	c.Assert(database.Views, qt.HasLen, 1)
	c.Assert(database.Views[0].Facets.IsZero(), qt.IsTrue)
	c.Assert(database.Views[0].Security, qt.Equals, "INVOKER")
}

// What the renderer writes reads back as the view it was rendered from, with a
// name the clause has to quote.
func TestRead_ClickHouseRenderedViewSecurityReadsBack(t *testing.T) {
	c := qt.New(t)
	security := &chschema.DesiredViewSecurity{ViewSecurity: chschema.ViewSecurity{Mode: chschema.SecurityDefiner, Definer: "CURRENT_USER`; DROP\\ x@h"}}
	facets, err := schemaext.NewFacets(security)
	c.Assert(err, qt.IsNil)
	node := ast.NewCreateView("v").SetBody("SELECT 1 AS id")
	node.Facets, err = facets.WithTargetScope(chschema.ViewSecurityKind, platform.ClickHouse)
	c.Assert(err, qt.IsNil)
	rendered, err := builtin.RenderSQL(platform.ClickHouse, node)
	c.Assert(err, qt.IsNil)

	database, _, err := readWithOwners([]byte(rendered), platform.ClickHouse)

	c.Assert(err, qt.IsNil)
	c.Assert(statedViewSecurity(c, database.Views[0].Facets), qt.DeepEquals, security)
}

func TestRead_ClickHouseTypedView(t *testing.T) {
	c := qt.New(t)
	db, _, err := readWithOwners([]byte("CREATE VIEW pv (id UInt64, v Decimal(18, 2)) SQL SECURITY INVOKER AS SELECT id, v FROM t;"), platform.ClickHouse)
	c.Assert(err, qt.IsNil)
	c.Assert(db.Views, qt.HasLen, 1)
	node := ast.NewCreateView("pv").SetBody(db.Views[0].Body)
	node.Facets = db.Views[0].Facets
	rendered, err := builtin.RenderSQL(platform.ClickHouse, node)
	c.Assert(err, qt.IsNil)
	c.Assert(rendered, qt.Contains, "(id UInt64, v Decimal(18, 2)) SQL SECURITY INVOKER AS")
}

func TestRead_ClickHouseTypedViewWithDefiner(t *testing.T) {
	c := qt.New(t)
	observed := &chschema.ObservedViewStorage{StoredColumns: "`definer` UInt64"}
	columns, err := observed.Desired()
	c.Assert(err, qt.IsNil)
	node := ast.NewCreateView("pv").SetBody("SELECT toUInt64(1) AS definer")
	node.Facets, err = schemaext.NewFacets(columns, bobsRights())
	c.Assert(err, qt.IsNil)
	rendered, err := builtin.RenderSQL(platform.ClickHouse, node)
	c.Assert(err, qt.IsNil)

	db, _, err := readWithOwners([]byte(rendered), platform.ClickHouse)
	c.Assert(err, qt.IsNil)
	c.Assert(db.Views, qt.HasLen, 1)
	value, _, err := schemaext.FacetAs[*chschema.DesiredViewStorage](db.Views[0].Facets, chschema.ViewStorageKind)
	c.Assert(err, qt.IsNil)
	c.Assert(value, qt.DeepEquals, columns)
	c.Assert(statedViewSecurity(c, db.Views[0].Facets), qt.DeepEquals, bobsRights())
	c.Assert(db.Views[0].Body, qt.Equals, node.Body)
}
