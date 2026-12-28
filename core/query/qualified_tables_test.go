package query_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/query"
)

func TestQualifiedTables(t *testing.T) {
	c := qt.New(t)
	read := query.Select().FromSchemaAs("app", "users", "u").
		JoinSchema(query.JoinInner, "audit", "events", "e", query.Col("e", "user_id").EqCol(query.Col("u", "id")))
	sql, _, err := query.RenderSelect(read.Build(), "postgres")
	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Equals, `SELECT * FROM "app"."users" "u" INNER JOIN "audit"."events" "e" ON "e"."user_id" = "u"."id"`)
	sql, _, err = query.RenderSelect(query.Select().FromSchema("some.app", "users").Build(), "postgres")
	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Equals, `SELECT * FROM "some.app"."users"`)
	sql, _, err = query.RenderSelect(read.From("app.users").Build(), "postgres")
	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Contains, `FROM "app.users" INNER JOIN`)
	sql, _, err = query.RenderInsert(query.InsertInto("users").InSchema("app").Columns("id").Values(1).Build(), "postgres")
	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Equals, `INSERT INTO "app"."users" ("id") VALUES ($1)`)
	sql, _, err = query.RenderUpdate(query.Update("users").InSchema("app").Set("active", true).Unconditional().Build(), "postgres")
	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Equals, `UPDATE "app"."users" SET "active" = $1`)
	sql, _, err = query.RenderDelete(query.DeleteFrom("users").InSchema("app").Unconditional().Build(), "postgres")
	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Equals, `DELETE FROM "app"."users"`)
}
