package migrationnames_test

import (
	"context"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/definedtypetest"
	"ptah.run/internal/migrationnames"
	"ptah.run/internal/readscope"
)

// unplaced declares one table and a foreign key to another, both written
// without a schema.
func unplaced() *schemamodel.Database {
	return &schemamodel.Database{
		Tables:      []schemamodel.Table{{Name: "accounts"}, {Name: "docs"}},
		Constraints: []schemamodel.Constraint{{Name: "fk", Table: "docs", ForeignTable: "accounts"}},
	}
}

// An engine that resolves a bare name along a search path gets every declared
// name placed in the connection's current schema, and a read that names the
// schema of every object. The caller's schema is left as written.
func TestPlace_HappyPath_SearchPathEngine(t *testing.T) {
	for _, dialect := range []string{platform.Postgres, platform.CockroachDB} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			desired := unplaced()

			ctx, placed, err := migrationnames.Place(context.Background(), catalog.ServerInfo{Dialect: dialect, Schema: "app"}, desired)

			c.Assert(err, qt.IsNil)
			c.Assert(readscope.IsFullyQualified(ctx), qt.IsTrue)
			c.Assert(placed.Tables[0].Schema, qt.Equals, "app")
			c.Assert(placed.Tables[1].Schema, qt.Equals, "app")
			c.Assert(placed.Constraints[0].Table, qt.Equals, "app.docs")
			c.Assert(placed.Constraints[0].ForeignTable, qt.Equals, "app.accounts")
			c.Assert(desired.Tables[0].Schema, qt.Equals, "")
			c.Assert(desired.Constraints[0].Table, qt.Equals, "docs")
		})
	}
}

// An engine whose schemas are not a search path keeps the declared names as
// written. The read still asks for qualified names, which its reader ignores.
func TestPlace_HappyPath_OtherEngine(t *testing.T) {
	for _, dialect := range []string{platform.MySQL, platform.SQLite, platform.SQLServer} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			desired := unplaced()

			ctx, placed, err := migrationnames.Place(context.Background(), catalog.ServerInfo{Dialect: dialect, Schema: "app"}, desired)

			c.Assert(err, qt.IsNil)
			c.Assert(readscope.IsFullyQualified(ctx), qt.IsTrue)
			c.Assert(placed, qt.Equals, desired)
			c.Assert(placed.Tables[0].Schema, qt.Equals, "")
		})
	}
}

// A connection that resolved no current schema places nothing.
func TestPlace_HappyPath_NoCurrentSchema(t *testing.T) {
	c := qt.New(t)
	desired := unplaced()

	ctx, placed, err := migrationnames.Place(context.Background(), catalog.ServerInfo{Dialect: platform.Postgres}, desired)

	c.Assert(err, qt.IsNil)
	c.Assert(readscope.IsFullyQualified(ctx), qt.IsTrue)
	c.Assert(placed.Tables[0].Schema, qt.Equals, "")
}

// A declaration that placement would turn into a duplicate is refused, and
// the error says which step refused it.
func TestPlace_FailurePath(t *testing.T) {
	c := qt.New(t)
	desired := &schemamodel.Database{FeatureObjects: must.Must(schemaext.NewObjects(
		definedtypetest.Object(objectidentity.KindDomain, "", "amount", "numeric"),
		definedtypetest.Object(objectidentity.KindDomain, "app", "amount", "numeric"),
	))}

	_, placed, err := migrationnames.Place(context.Background(), catalog.ServerInfo{Dialect: platform.Postgres, Schema: "app"}, desired)

	c.Assert(err, qt.ErrorMatches, `place migration object names: place feature objects written without a schema in "app": .*`)
	c.Assert(placed, qt.IsNil)
}
