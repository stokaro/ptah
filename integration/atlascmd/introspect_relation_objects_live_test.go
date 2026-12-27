//go:build integration

package atlas_test

import (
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

			runNativeExportCommand(c, "introspect", "--db-url", source, "--out", models)
			runNativeExportCommand(c, "schema", "apply", "--db-url", target, "--root-dir", models, "--auto-approve")

			namedSchemaExec(c, target, "INSERT INTO records VALUES (1, 1)")
			c.Assert(namedSchemaCount(c, target, "SELECT n FROM records WHERE id = 1"), qt.Equals, 11)
		})
	}
}
