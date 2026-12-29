//go:build integration

package clickhouse_test

import (
	"context"
	"database/sql"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/config"
	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/engine/builtin"
	clickhousedb "ptah.run/internal/dbschema/clickhouse"
	"ptah.run/internal/dbtarget"
	"ptah.run/internal/sqlident"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

func readClickHouseViews(t *testing.T, db *sql.DB, database string) *catalog.Database {
	c := qt.New(t)
	t.Helper()
	schema, err := clickhousedb.NewClickHouseReader(db, database).ReadSchemaContext(t.Context())
	c.Assert(err, qt.IsNil)
	return &catalog.Database{Views: schema.Views}
}

func executeClickHouseViewPlan(t *testing.T, db *sql.DB, statements []string) {
	c := qt.New(t)
	t.Helper()
	for _, statement := range statements {
		_, err := db.ExecContext(t.Context(), statement)
		c.Assert(err, qt.IsNil, qt.Commentf("execute ClickHouse view plan: %s", statement))
	}
}

func TestViewLifecycleRoundTripsLive(t *testing.T) {
	c := qt.New(t)
	db, database := openLiveClickHouseRealmDatabase(t, dbtarget.ClickHouse)
	sourceTable := sqlident.Qualified(platform.ClickHouse, database, "users")
	viewName := database + ".active_users"
	_, err := db.ExecContext(
		t.Context(),
		"CREATE TABLE "+sourceTable+" (id UInt64, active Bool) ENGINE = MergeTree ORDER BY id",
	)
	c.Assert(err, qt.IsNil)

	created := &schemamodel.Database{Views: []schemamodel.View{{
		StructName: "ActiveUsers",
		Name:       viewName,
		Body:       "SELECT id FROM " + sourceTable + " WHERE active = true",
	}}}
	creationDiff := must.Must(schemadiff.CompareWithOptions(
		t.Context(), created,
		readClickHouseViews(t, db, database),
		clickHouseViewOptions(database), must.Must(builtin.New()),
	))
	c.Assert(creationDiff.ViewsAdded.Names(), qt.DeepEquals, []string{viewName})
	createStatements, err := planner.GenerateSchemaDiffSQLStatements(
		context.Background(), must.Must(builtin.New()),
		creationDiff,

		platform.ClickHouse,
	)

	c.Assert(err, qt.IsNil)
	c.Assert(createStatements, qt.HasLen, 1)
	c.Assert(createStatements[0], qt.Contains, "CREATE VIEW ")
	executeClickHouseViewPlan(t, db, createStatements)

	createdReadback := readClickHouseViews(t, db, database)
	c.Assert(createdReadback.Views, qt.HasLen, 1)
	c.Assert(createdReadback.Views[0].Body, qt.Contains, "users")
	c.Assert(
		must.Must(schemadiff.CompareWithOptions(t.Context(), created, createdReadback, clickHouseViewOptions(database), must.Must(builtin.New()))).HasChanges(),
		qt.IsFalse,
	)

	replaced := &schemamodel.Database{Views: []schemamodel.View{{
		StructName: "ActiveUsers",
		Name:       viewName,
		Body:       "SELECT id FROM " + sourceTable + " WHERE active = false",
	}}}
	replacementDiff := must.Must(schemadiff.CompareWithOptions(
		t.Context(), replaced,
		createdReadback,
		clickHouseViewOptions(database), must.Must(builtin.New()),
	))
	c.Assert(replacementDiff.ViewsModified, qt.HasLen, 1)
	replaceStatements, err := planner.GenerateSchemaDiffSQLStatements(
		context.Background(), must.Must(builtin.New()),
		replacementDiff,

		platform.ClickHouse,
	)

	c.Assert(err, qt.IsNil)
	c.Assert(replaceStatements, qt.HasLen, 1)
	c.Assert(replaceStatements[0], qt.Contains, "CREATE OR REPLACE VIEW ")
	executeClickHouseViewPlan(t, db, replaceStatements)

	replacedReadback := readClickHouseViews(t, db, database)
	c.Assert(
		must.Must(schemadiff.CompareWithOptions(t.Context(), replaced, replacedReadback, clickHouseViewOptions(database), must.Must(builtin.New()))).HasChanges(),
		qt.IsFalse,
	)

	removalDiff := must.Must(schemadiff.CompareWithOptions(
		t.Context(), &schemamodel.Database{},
		replacedReadback,
		clickHouseViewOptions(database), must.Must(builtin.New()),
	))
	c.Assert(removalDiff.ViewsRemoved.Names(), qt.DeepEquals, []string{"active_users"})
	dropStatements, err := planner.GenerateSchemaDiffSQLStatements(
		context.Background(), must.Must(builtin.New()),
		removalDiff,

		platform.ClickHouse,
	)

	c.Assert(err, qt.IsNil)
	c.Assert(dropStatements, qt.HasLen, 1)
	c.Assert(dropStatements[0], qt.Contains, "DROP VIEW IF EXISTS ")
	executeClickHouseViewPlan(t, db, dropStatements)

	removedReadback := readClickHouseViews(t, db, database)
	c.Assert(removedReadback.Views, qt.HasLen, 0)
	c.Assert(
		must.Must(schemadiff.CompareWithOptions(t.Context(), &schemamodel.Database{}, removedReadback, clickHouseViewOptions(database), must.Must(builtin.New()))).HasChanges(),
		qt.IsFalse,
	)
}

// The connection binds local reader identities to qualified declarations.
func clickHouseViewOptions(database string) *config.CompareOptions {
	semantics := identifier.ForDialect(platform.ClickHouse)
	semantics.DefaultSchema = database
	return &config.CompareOptions{Dialect: platform.ClickHouse, IdentifierSemantics: &semantics}
}

func TestClickHouseTypedViewRoundTripLive(t *testing.T) {
	c := qt.New(t)
	db, database := openLiveClickHouseRealmDatabase(t, dbtarget.ClickHouse)
	table := sqlident.Qualified(platform.ClickHouse, database, "types_source")
	view := sqlident.Qualified(platform.ClickHouse, database, "pv")
	executeClickHouseViewPlan(t, db, []string{"CREATE TABLE " + table + " (id UInt64, v UInt32) ENGINE = MergeTree ORDER BY id", "CREATE VIEW " + view + " (id UInt64, v UInt64) AS SELECT id, v FROM " + table})
	live := readClickHouseViews(t, db, database)
	c.Assert(live.Views, qt.HasLen, 1)
	storage, present, err := schemaext.FacetAs[*chschema.ObservedViewStorage](live.Views[0].Facets, chschema.ViewStorageKind)
	c.Assert(err, qt.IsNil)
	c.Assert(present, qt.IsTrue)
	columns, err := storage.Desired()
	c.Assert(err, qt.IsNil)
	node := ast.NewCreateView(database + ".pv_replayed").SetBody("SELECT id,v FROM " + table)
	node.Facets, err = schemaext.NewFacets(columns)
	c.Assert(err, qt.IsNil)
	rendered, err := builtin.RenderSQL(platform.ClickHouse, node)
	c.Assert(err, qt.IsNil)
	executeClickHouseViewPlan(t, db, []string{rendered})
	var typ string
	err = db.QueryRowContext(t.Context(), "SELECT type FROM system.columns WHERE database=? AND table='pv_replayed' AND name='v'", database).Scan(&typ)
	c.Assert(err, qt.IsNil)
	c.Assert(typ, qt.Equals, "UInt64")
}
