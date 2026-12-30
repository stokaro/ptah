package declarative_test

import (
	"context"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/planext"
	"ptah.run/core/renderer"
	"ptah.run/core/schemamodel"
	"ptah.run/dbschema"
	"ptah.run/engine/builtin"
	"ptah.run/internal/atlasurl"
	"ptah.run/migration/declarative"
	"ptah.run/migration/migrator"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

func target(c *qt.C) *dbschema.DatabaseConnection {
	c.Helper()
	conn, err := dbschema.ConnectToDatabase(c.Context(), atlasurl.SQLiteURLFromPath(filepath.Join(c.TempDir(), "target.db")))
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(conn.Close(), qt.IsNil) })
	return conn
}

func TestSelectCompareAndApply(t *testing.T) {
	for _, selection := range []declarative.Selection{{Exclude: []string{"legacy_*"}}, {Include: []string{"users"}}} {
		c := qt.New(t)
		ctx := c.Context()
		conn := target(c)
		for _, stmt := range []string{"CREATE TABLE users (id INTEGER PRIMARY KEY)", "CREATE TABLE legacy_audit (note TEXT UNIQUE)", "CREATE INDEX legacy_audit_note ON legacy_audit(note)", "CREATE VIEW legacy_v AS SELECT note FROM legacy_audit"} {
			c.Assert(conn.Writer().ExecuteSQL(ctx, stmt), qt.IsNil)
		}
		runtime, err := builtin.New()
		c.Assert(err, qt.IsNil)
		live, err := dbschema.ReadSchemaWithSchemasContext(ctx, conn, nil)
		c.Assert(err, qt.IsNil)
		desired := &schemamodel.Database{Tables: []schemamodel.Table{{Name: "users", StructName: "User"}},
			Fields: []schemamodel.Field{{StructName: "User", Name: "id", Type: "INTEGER", Primary: true}, {StructName: "User", Name: "email", Type: "TEXT", Nullable: true}}}
		current, want, err := selection.Filter(ctx, conn, runtime, live, desired)
		c.Assert(err, qt.IsNil)
		c.Assert(current.Tables, qt.HasLen, 1)
		diff, err := schemadiff.CompareWithDatabase(ctx, conn, want, current, nil, runtime)
		c.Assert(err, qt.IsNil)
		info := conn.Info()
		plan, err := planner.GenerateSchemaDiffRenderedPlan(ctx, runtime, diff, info.Dialect, planext.Options{Capabilities: info.Capabilities})
		c.Assert(err, qt.IsNil)
		sql, err := plan.SQL()
		c.Assert(err, qt.IsNil)
		c.Assert(sql, qt.Contains, "email")
		c.Assert(sql, qt.Not(qt.Contains), "legacy_")
		c.Assert(declarative.Apply(ctx, conn, plan, migrator.MigrationTxModeAll), qt.IsNil)
		c.Assert(conn.Writer().ExecuteSQL(ctx, "INSERT INTO users (id,email) VALUES (1,'hi')"), qt.IsNil)
		c.Assert(conn.Writer().ExecuteSQL(ctx, "INSERT INTO legacy_audit(note) VALUES ('keep')"), qt.IsNil)
		c.Assert(conn.Writer().ExecuteSQL(ctx, "INSERT INTO legacy_audit(note) SELECT note || '2' FROM legacy_v"), qt.IsNil)
		_, _, err = (declarative.Selection{Include: []string{"missing"}}).Filter(ctx, conn, runtime, live, desired)
		c.Assert(err, qt.IsNotNil)
	}
}

func TestApplyFailure(t *testing.T) {
	c := qt.New(t)
	conn := target(c)
	ctx := c.Context()
	const sql = "CREATE TABLE first_table (id INTEGER)"
	plan := planner.RenderedPlan{
		Dialect: "sqlite",
		Request: renderer.Request{Target: "sqlite", Capabilities: conn.Info().Capabilities, Nodes: []ast.Node{ast.NewRawSQL(sql), ast.NewRawSQL(sql)}},
		Result:  renderer.Result{Complete: true, ExecutableUnits: true, Fragments: []renderer.Fragment{{SQL: sql}, {SQL: sql}}},
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	c.Assert(declarative.Apply(canceled, conn, plan, migrator.MigrationTxModeFile), qt.ErrorIs, context.Canceled)
	mismatch := plan
	mismatch.Dialect = "postgres"
	c.Assert(declarative.Apply(ctx, conn, mismatch, migrator.MigrationTxModeAll), qt.ErrorIs, renderer.ErrInvalidResult)
	err := declarative.Apply(ctx, conn, plan, migrator.MigrationTxModeAll)
	c.Assert(err, qt.IsNotNil)
	c.Assert(declarative.RolledBack(err), qt.IsTrue, qt.Commentf("%v", err))
	c.Assert(conn.Writer().ExecuteSQL(ctx, sql), qt.IsNil)
}
