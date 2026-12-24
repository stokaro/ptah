package builtin_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/ast"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/engine/builtin"
)

func viewSecurity(mode, definer string) *chschema.DesiredViewSecurity {
	return &chschema.DesiredViewSecurity{ViewSecurity: chschema.ViewSecurity{Mode: mode, Definer: definer}}
}

// The clause stands last in front of AS, after the storage of a materialized
// view. ClickHouse 26.12 answers a clause in any other place with a syntax
// error.
func TestRenderSQL_ClickHouseViewSecurity_HappyPath(t *testing.T) {
	const body = "SELECT id FROM src"
	view := func(facets schemaext.Facets) ast.Node {
		node := ast.NewCreateView("v").SetBody(body)
		node.Facets = facets
		return node
	}
	materialized := func(facets schemaext.Facets) ast.Node {
		node := ast.NewCreateMaterializedView("v").SetBody(body)
		node.Facets = facets
		return node
	}
	replacing := ast.NewCreateView("v").SetBody(body)
	replacing.Replace = true
	replacing.Facets = targetFacets(viewSecurity(chschema.SecurityNone, ""))
	tests := []struct {
		name string
		node ast.Node
		want string
	}{
		{"a plain view", view(targetFacets(viewSecurity(chschema.SecurityDefiner, "bob"))), "CREATE VIEW `v` DEFINER = `bob` SQL SECURITY DEFINER AS\n"},
		{"a plain view without an account", view(targetFacets(viewSecurity(chschema.SecurityInvoker, ""))), "CREATE VIEW `v` SQL SECURITY INVOKER AS\n"},
		{"a plain view written again", replacing, "CREATE OR REPLACE VIEW `v` SQL SECURITY NONE AS\n"},
		{
			"a materialized view with its storage",
			materialized(targetFacets(
				&chschema.DesiredViewStorage{Inner: &chschema.InnerStorage{Engine: "MergeTree", OrderBy: "id", PrimaryKey: "id"}},
				viewSecurity(chschema.SecurityDefiner, "mira@127.0.0.1"),
			)),
			"CREATE MATERIALIZED VIEW `v` ENGINE = MergeTree ORDER BY id DEFINER = `mira@127.0.0.1` SQL SECURITY DEFINER AS\n",
		},
		{
			"a materialized view with a target",
			materialized(targetFacets(&chschema.DesiredViewStorage{ViewTarget: chschema.ViewTarget{Table: "dst"}}, viewSecurity(chschema.SecurityNone, ""))),
			"CREATE MATERIALIZED VIEW `v` TO `dst` SQL SECURITY NONE AS\n",
		},
		{
			"a materialized view with the default storage",
			materialized(targetFacets(viewSecurity(chschema.SecurityNone, ""))),
			"CREATE MATERIALIZED VIEW `v` ENGINE = MergeTree ORDER BY tuple() SQL SECURITY NONE AS\n",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			sql, err := builtin.RenderSQL(platform.ClickHouse, test.node)

			c.Assert(err, qt.IsNil)
			c.Assert(sql, qt.Equals, test.want+body+"\n;\n")
		})
	}
}

func TestRenderSQL_ClickHouseViewSecurity_FailurePath(t *testing.T) {
	c := qt.New(t)
	node := ast.NewCreateMaterializedView("v").SetBody("SELECT id FROM src")
	node.Facets = targetFacets(viewSecurity(chschema.SecurityInvoker, ""))

	sql, err := builtin.RenderSQL(platform.ClickHouse, node)

	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(err, qt.ErrorMatches, ".*INVOKER.*")
	c.Assert(sql, qt.Equals, "")
}

// A whole schema takes the clause of each view with it, as a single statement
// does.
func TestGetOrderedCreateStatements_ClickHouseViewSecurity_HappyPath(t *testing.T) {
	c := qt.New(t)
	database := &schemamodel.Database{
		Views:             []schemamodel.View{{Name: "v", Body: "SELECT 1 AS c", Facets: targetFacets(viewSecurity(chschema.SecurityDefiner, "bob"))}},
		MaterializedViews: []schemamodel.MaterializedView{{Name: "mv", Body: "SELECT 1 AS c", Facets: targetFacets(viewSecurity(chschema.SecurityNone, ""))}},
	}

	statements, err := builtin.GetOrderedCreateStatementsWithCapabilities(database, platform.ClickHouse, capability.ForDialect(platform.ClickHouse))

	c.Assert(err, qt.IsNil)
	rendered := strings.Join(statements, "\n")
	c.Assert(rendered, qt.Contains, "CREATE VIEW `v` DEFINER = `bob` SQL SECURITY DEFINER AS\n")
	c.Assert(rendered, qt.Contains, "CREATE MATERIALIZED VIEW `mv` ENGINE = MergeTree ORDER BY tuple() SQL SECURITY NONE AS\n")
}

func TestGetOrderedCreateStatements_ViewSecurity_FailurePath(t *testing.T) {
	c := qt.New(t)
	database := &schemamodel.Database{Views: []schemamodel.View{{
		Name: "v", Body: "SELECT 1 AS c", Facets: must.Must(schemaext.NewFacets(viewSecurity(chschema.SecurityNone, ""))),
	}}}

	statements, err := builtin.GetOrderedCreateStatementsWithCapabilities(database, platform.Postgres, capability.ForDialect(platform.Postgres))

	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(err, qt.ErrorMatches, "(?s).*"+string(chschema.ViewSecurityKind)+".*")
	c.Assert(statements, qt.IsNil)
}

// A plain view whose clause the read could not describe is rendered without it,
// under a comment that says so. Refused, one such view stops the export of the
// whole database.
func TestGetOrderedCreateStatements_NotesAnUncapturedViewSecurity(t *testing.T) {
	c := qt.New(t)
	view := objectidentity.NewBuilder(identifier.ForDialect(platform.ClickHouse)).SchemaScopedParts(objectidentity.KindView, "", "v")
	database := &schemamodel.Database{
		Views: []schemamodel.View{{Name: "v", Body: "SELECT 1 AS c"}},
		FeatureCoverage: must.Must(chschema.ViewSecurityCoverage(schemaext.Desired, schemaext.Knowledge{State: schemaext.Complete}, []schemaext.SubjectCoverage{{
			Kind: chschema.ViewSecurityKind, Subject: view, Knowledge: schemaext.Knowledge{State: schemaext.Unrepresentable, Reason: "unreadable"},
		}})),
	}

	statements, err := builtin.GetOrderedCreateStatementsWithCapabilities(database, platform.ClickHouse, capability.ForDialect(platform.ClickHouse))

	c.Assert(err, qt.IsNil)
	rendered := strings.Join(statements, "\n")
	c.Assert(rendered, qt.Contains, "-- view v: ptah.run/clickhouse/view-security was not captured (unreadable), and its statement does not carry it")
	c.Assert(rendered, qt.Contains, "CREATE VIEW `v` AS\n")
}

// The clause belongs to ClickHouse. Another dialect refuses the view rather than
// create it with rights nobody asked for.
func TestRenderSQL_ViewSecurityIsClickHouseOnly(t *testing.T) {
	for _, dialect := range []string{platform.Postgres, platform.MySQL, platform.SQLite, platform.SQLServer} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			node := ast.NewCreateView("v").SetBody("SELECT 1 AS id")
			facets, err := schemaext.NewFacets(viewSecurity(chschema.SecurityNone, ""))
			c.Assert(err, qt.IsNil)
			node.Facets = facets

			sql, err := builtin.RenderSQL(dialect, node)

			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, "(?s).*"+string(chschema.ViewSecurityKind)+".*")
			c.Assert(sql, qt.Equals, "")
		})
	}
}
