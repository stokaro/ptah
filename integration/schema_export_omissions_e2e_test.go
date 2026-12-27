//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

func TestDBMLInspectionKeepsUndescribedObjectsPostgresE2E(t *testing.T) {
	c := qt.New(t)
	database := postgresViewAttributesDatabase(c)
	_, err := database.conn.ExecContext(c.Context(), `CREATE TABLE items (id integer PRIMARY KEY);
CREATE VIEW visible_items AS SELECT id FROM items;
CREATE MATERIALIZED VIEW cached_items AS SELECT id FROM items;
CREATE FUNCTION audit() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN RETURN NEW; END$$;
CREATE PROCEDURE refresh_cache() LANGUAGE plpgsql AS $$BEGIN REFRESH MATERIALIZED VIEW cached_items; END$$;
CREATE TRIGGER item_insert BEFORE INSERT ON items FOR EACH ROW EXECUTE FUNCTION audit();
CREATE SEQUENCE example_sequence;
CREATE POLICY allow_items ON items USING (true);`)
	c.Assert(err, qt.IsNil)
	inspectAndApplyDBML(c, database.url)
	var objects int
	err = database.conn.QueryRowContext(c.Context(), `SELECT
		(SELECT count(*) FROM pg_class WHERE relnamespace = 'public'::regnamespace AND relname IN ('visible_items', 'cached_items', 'example_sequence')) +
		(SELECT count(*) FROM pg_proc WHERE pronamespace = 'public'::regnamespace AND proname IN ('audit', 'refresh_cache')) +
		(SELECT count(*) FROM pg_trigger WHERE tgrelid = 'items'::regclass AND tgname = 'item_insert') +
		(SELECT count(*) FROM pg_policy WHERE polrelid = 'items'::regclass AND polname = 'allow_items')`).Scan(&objects)
	c.Assert(err, qt.IsNil)
	c.Assert(objects, qt.Equals, 7)
}

func TestDBMLInspectionKeepsUndescribedObjectsSQLiteE2E(t *testing.T) {
	c := qt.New(t)
	fixture := newSQLiteCarryFixture(c, sqliteViewTriggerOld+sqliteViewTrigger, "")
	inspectAndApplyDBML(c, fixture.url)
	assertSQLiteViewTriggerWrites(c, fixture, "stored")
}

func TestDBMLInspectionKeepsUndescribedObjectsMySQLE2E(t *testing.T) {
	c := qt.New(t)
	database := mysqlFamilyEmptyDatabase(c, dbtarget.MySQLAdmin)
	conn := connectDevDialect(c, database)
	for _, statement := range []string{
		"CREATE TABLE items (id int NOT NULL PRIMARY KEY)",
		"CREATE VIEW visible_items AS SELECT id FROM items",
		"CREATE PROCEDURE see_items() SELECT id FROM items",
		"CREATE TRIGGER item_insert BEFORE INSERT ON items FOR EACH ROW SET NEW.id = NEW.id + 1",
	} {
		_, err := conn.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil)
	}
	inspectAndApplyDBML(c, database)
	_, err := conn.ExecContext(c.Context(), "INSERT INTO items VALUES (1)")
	c.Assert(err, qt.IsNil)
	var id int
	c.Assert(conn.QueryRowContext(c.Context(), "CALL see_items()").Scan(&id), qt.IsNil)
	c.Assert(id, qt.Equals, 2)
	c.Assert(conn.QueryRowContext(c.Context(), "SELECT id FROM visible_items").Scan(&id), qt.IsNil)
	c.Assert(id, qt.Equals, 2)
}

func inspectAndApplyDBML(c *qt.C, database string) {
	c.Helper()
	inspected := runPtahIn(c, "schema", "inspect", "--db-url", database, "--format", "dbml")
	c.Assert(inspected.ExitCode, qt.Equals, 0, historyComment(inspected))
	file := filepath.Join(c.TempDir(), "schema.dbml")
	c.Assert(os.WriteFile(file, []byte(inspected.Stdout), 0o600), qt.IsNil)
	applied := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", file, "--auto-approve")
	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	c.Assert(applied.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n")
}

func TestHCLInspectionKeepsOmittedTriggersAndViewIndexE2E(t *testing.T) {
	c := qt.New(t)
	database := postgresViewAttributesDatabase(c)
	_, err := database.conn.ExecContext(c.Context(), `CREATE TABLE items (id integer PRIMARY KEY);
CREATE FUNCTION audit() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN RETURN NEW; END$$;
CREATE TRIGGER conditional BEFORE UPDATE ON items FOR EACH ROW WHEN (NEW.id > 1) EXECUTE FUNCTION audit();
CREATE TRIGGER columns BEFORE UPDATE OF id ON items FOR EACH ROW EXECUTE FUNCTION audit();
CREATE TRIGGER arguments BEFORE INSERT ON items FOR EACH ROW EXECUTE FUNCTION audit('one');
CREATE TRIGGER ordinary BEFORE DELETE ON items FOR EACH ROW EXECUTE FUNCTION audit();
CREATE MATERIALIZED VIEW cached_items AS SELECT id FROM items;
CREATE UNIQUE INDEX cached_items_id ON cached_items (id);`)
	c.Assert(err, qt.IsNil)

	options := clirun.Options{Dir: c.TempDir()}
	inspected := clirun.Run(c, clirun.Compat, options, "schema", "inspect", "--url", database.url)
	c.Assert(inspected.ExitCode, qt.Equals, 0, historyComment(inspected))
	c.Assert(inspected.Stdout, qt.Contains, `"public.items.conditional"`)
	c.Assert(inspected.Stdout, qt.Contains, `"public.items.columns"`)
	c.Assert(inspected.Stdout, qt.Contains, `"public.items.arguments"`)
	c.Assert(inspected.Stdout, qt.Contains, `"public.cached_items.cached_items_id"`)
	c.Assert(inspected.Stdout, qt.Contains, `trigger "ordinary"`)
	file := filepath.Join(c.TempDir(), "schema.hcl")
	c.Assert(os.WriteFile(file, []byte(inspected.Stdout), 0o600), qt.IsNil)
	applied := runPtahIn(c, "schema", "apply", "--db-url", database.url, "--schema-file", file, "--auto-approve")
	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	c.Assert(applied.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n")
	var objects int
	err = database.conn.QueryRowContext(c.Context(), `SELECT
		(SELECT count(*) FROM pg_trigger WHERE tgrelid = 'items'::regclass AND NOT tgisinternal) +
		(SELECT count(*) FROM pg_indexes WHERE schemaname = 'public' AND tablename = 'cached_items' AND indexname = 'cached_items_id')`).Scan(&objects)
	c.Assert(err, qt.IsNil)
	c.Assert(objects, qt.Equals, 5)
}

func TestHCLEditedInspectionRestoresOmittedViewPartsE2E(t *testing.T) {
	c := qt.New(t)
	database := postgresViewAttributesDatabase(c)
	_, err := database.conn.ExecContext(c.Context(), `CREATE TABLE items (id integer PRIMARY KEY);
CREATE FUNCTION audit() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN RETURN NEW; END$$;
CREATE VIEW visible_items AS SELECT id FROM items;
CREATE TRIGGER v_log INSTEAD OF INSERT ON visible_items FOR EACH ROW EXECUTE FUNCTION audit('one');
CREATE TRIGGER "V_LOG" INSTEAD OF INSERT ON visible_items FOR EACH ROW EXECUTE FUNCTION audit();
CREATE MATERIALIZED VIEW cached_items AS SELECT id FROM items;
CREATE UNIQUE INDEX cached_items_id ON cached_items (id);`)
	c.Assert(err, qt.IsNil)

	inspected := runPtahIn(c, "schema", "inspect", "--db-url", database.url, "--format", "hcl")
	c.Assert(inspected.ExitCode, qt.Equals, 0, historyComment(inspected))
	c.Assert(inspected.Stdout, qt.Contains, `"public.visible_items.v_log"`)
	c.Assert(inspected.Stdout, qt.Contains, `trigger "V_LOG"`)
	c.Assert(inspected.Stdout, qt.Contains, `"public.cached_items.cached_items_id"`)
	c.Assert(inspected.Stdout, qt.Contains, " = integer")
	edited := strings.Replace(inspected.Stdout, " = integer", " = bigint", 1)
	file := filepath.Join(c.TempDir(), "schema.hcl")
	c.Assert(os.WriteFile(file, []byte(edited), 0o600), qt.IsNil)
	applied := runPtahIn(c, "schema", "apply", "--db-url", database.url, "--schema-file", file, "--auto-approve")
	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	c.Assert(applied.Stdout, qt.Contains, "DROP VIEW", historyComment(applied))
	c.Assert(applied.Stdout, qt.Contains, "DROP MATERIALIZED VIEW", historyComment(applied))
	var restored int
	err = database.conn.QueryRowContext(c.Context(), `SELECT
		(SELECT count(*) FROM pg_trigger WHERE tgrelid = 'visible_items'::regclass AND tgname IN ('v_log', 'V_LOG')) +
		(SELECT count(*) FROM pg_indexes WHERE schemaname = 'public' AND tablename = 'cached_items' AND indexname = 'cached_items_id')`).Scan(&restored)
	c.Assert(err, qt.IsNil)
	c.Assert(restored, qt.Equals, 3)
}
