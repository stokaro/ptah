//go:build integration

package atlas_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

func TestIntrospectPreservesViewObjectsAndTriggerArgumentsPostgres(t *testing.T) {
	c := qt.New(t)
	url := newCleanGateDatabase(c, dbtarget.URL(c, dbtarget.PostgreSQL), []string{
		`CREATE TABLE records (id int PRIMARY KEY, label text)`,
		`CREATE VIEW record_view AS SELECT id FROM records`,
		`CREATE MATERIALIZED VIEW record_cache AS SELECT id FROM records`,
		`CREATE UNIQUE INDEX record_cache_id ON record_cache (id)`,
		`CREATE FUNCTION write_record() RETURNS trigger LANGUAGE plpgsql
			AS $$ BEGIN INSERT INTO records VALUES (NEW.id, TG_ARGV[0]); RETURN NEW; END $$`,
		`CREATE TRIGGER record_insert INSTEAD OF INSERT ON record_view
			FOR EACH ROW EXECUTE FUNCTION write_record('from, view')`,
	})

	applied := applyIntrospectedModels(c, url)
	c.Assert(applied, qt.Contains, "Schema is synced, no changes to be made")
	namedSchemaExec(c, url, "INSERT INTO record_view VALUES (1)")
	namedSchemaExec(c, url, "REFRESH MATERIALIZED VIEW CONCURRENTLY record_cache")
	c.Assert(namedSchemaCount(c, url, "SELECT count(*) FROM records WHERE label = 'from, view'"), qt.Equals, 1)
	c.Assert(namedSchemaCount(c, url, "SELECT count(*) FROM record_cache"), qt.Equals, 1)
}

func TestIntrospectPreservesTriggerOrderMySQL(t *testing.T) {
	tests := []struct {
		name   string
		engine dbtarget.Engine
	}{
		{name: "mysql", engine: dbtarget.MySQLAdmin},
		{name: "mariadb", engine: dbtarget.MariaDBAdmin},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			admin := test.name + "://" + dbtarget.DriverDSN(c, test.engine)
			source := createSkipMySQLDatabase(c, admin, "ptah_trigger_order")
			for _, statement := range []string{
				"CREATE TABLE records (id int PRIMARY KEY, n int)",
				"CREATE TRIGGER a BEFORE INSERT ON records FOR EACH ROW SET NEW.n = NEW.n + 1",
				"CREATE TRIGGER z BEFORE INSERT ON records FOR EACH ROW PRECEDES a SET NEW.n = NEW.n * 10",
			} {
				namedSchemaExec(c, source, statement)
			}
			target := createSkipMySQLDatabase(c, admin, "ptah_trigger_replay")
			models := filepath.Join(c.TempDir(), "models")

			runNativeExportCommand(c, "introspect", "--db-url", source, "--output", models)
			runNativeExportCommand(c, "schema", "apply", "--db-url", target, "--root-dir", models, "--auto-approve")

			namedSchemaExec(c, target, "INSERT INTO records VALUES (1, 1)")
			c.Assert(namedSchemaCount(c, target, "SELECT n FROM records WHERE id = 1"), qt.Equals, 11)
		})
	}
}

func TestIntrospectPreservesPostgresRoutineSettingsAndPrimaryKeyPayload(t *testing.T) {
	for _, row := range []struct {
		name, sql, query string
	}{
		{
			"covering primary key",
			"CREATE TABLE records (id int, label text NOT NULL, PRIMARY KEY (id) INCLUDE (label))",
			"SELECT count(*) FROM pg_index WHERE indrelid='records'::regclass AND indisprimary AND indnatts=2 AND indnkeyatts=1",
		},
		{
			"procedure settings",
			"CREATE PROCEDURE pr(x int) LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$begin perform 1; end$$",
			"SELECT count(*) FROM pg_proc WHERE oid='pr(integer)'::regprocedure AND prosecdef AND proconfig @> ARRAY['search_path=pg_catalog']",
		},
	} {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			url := newCleanGateDatabase(c, dbtarget.URL(c, dbtarget.PostgreSQL), []string{row.sql})
			c.Assert(applyIntrospectedModels(c, url), qt.Contains, "Schema is synced, no changes to be made")
			c.Assert(namedSchemaCount(c, url, row.query), qt.Equals, 1)
		})
	}
}

func TestSchemaApplySelfReferencingColumnClausesPostgres(t *testing.T) {
	c := qt.New(t)
	url := newCleanGateDatabase(c, dbtarget.URL(c, dbtarget.PostgreSQL), nil)
	path := filepath.Join(t.TempDir(), "tree.sql")
	const ddl = "CREATE TABLE nodes (id int PRIMARY KEY, parent_id int REFERENCES nodes(id) DEFERRABLE INITIALLY DEFERRED, m int CONSTRAINT mfk REFERENCES nodes(id) MATCH FULL);"
	c.Assert(os.WriteFile(path, []byte(ddl), 0o600), qt.IsNil)
	runNativeExportCommand(c, "schema", "apply", "--db-url", url, "--schema-file", path, "--auto-approve")
	c.Assert(namedSchemaCount(c, url, "SELECT count(*) FROM pg_constraint WHERE conrelid='nodes'::regclass AND contype='f' AND condeferrable AND condeferred"), qt.Equals, 1)
	c.Assert(namedSchemaCount(c, url, "SELECT count(*) FROM pg_constraint WHERE conrelid='nodes'::regclass AND conname='mfk' AND confmatchtype='f'"), qt.Equals, 1)
	namedSchemaExec(c, url, "BEGIN; INSERT INTO nodes VALUES (2,1,NULL); INSERT INTO nodes VALUES (1,NULL,NULL); COMMIT")
	output := runNativeExportCommand(c, "schema", "apply", "--db-url", url, "--schema-file", path, "--dry-run")
	c.Assert(output, qt.Contains, "Schema is synced, no changes to be made")
}

func TestSchemaSecurityPostgresRoutineGrants(t *testing.T) {
	c := qt.New(t)
	url := newCleanGateDatabase(c, dbtarget.URL(c, dbtarget.PostgreSQL), []string{
		"CREATE FUNCTION copy_item(integer) RETURNS int LANGUAGE sql AS $$ SELECT 1 $$",
		"CREATE FUNCTION copy_item(text) RETURNS int LANGUAGE sql AS $$ SELECT 1 $$",
		"GRANT EXECUTE ON FUNCTION copy_item(integer) TO pg_monitor",
		"REVOKE EXECUTE ON FUNCTION copy_item(text) FROM PUBLIC",
		"GRANT EXECUTE ON FUNCTION copy_item(text) TO PUBLIC",
		"GRANT EXECUTE ON FUNCTION copy_item(text) TO pg_monitor",
	})
	usage := filepath.Join(t.TempDir(), "usage.json")
	c.Assert(os.WriteFile(usage, []byte("[]"), 0o600), qt.IsNil)
	output := runNativeExportCommand(c, "schema", "security", "--db-url", url, "--role-usage", usage, "--fail-on", "none")
	c.Assert(output, qt.Contains, "PRV03")
	c.Assert(output, qt.Contains, "ROL01")
	c.Assert(output, qt.Contains, "copy_item(integer)")
	c.Assert(output, qt.Contains, "copy_item(text)")
}
