//go:build integration

package integration_test

import (
	"encoding/json"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
)

// A PostgreSQL database can hold objects that no schema source describes.
// Drift must name them even when the desired table matches the live table.
func TestPostgreSQLDriftNamesUnmodeledObjectsE2E(t *testing.T) {
	c := qt.New(t)
	const table = "CREATE TABLE kept (id integer PRIMARY KEY);"
	database := historyDatabase(c,
		table,
		"CREATE RULE keep_r AS ON DELETE TO kept DO ALSO NOTHING",
		"CREATE COLLATION keep_c (provider = libc, locale = 'C')",
		"CREATE EXTENSION postgres_fdw",
		"CREATE SERVER keep_s FOREIGN DATA WRAPPER postgres_fdw",
		"CREATE FOREIGN TABLE keep_f (id integer) SERVER keep_s",
		"CREATE FUNCTION keep_event() RETURNS event_trigger LANGUAGE plpgsql AS $$ BEGIN END $$",
		"CREATE EVENT TRIGGER keep_e ON ddl_command_end EXECUTE FUNCTION keep_event()",
		"CREATE PUBLICATION keep_p",
	)
	schema := historySchemaFile(c, table)
	got := historyDrift(c, database, schema, "--format", "json")
	var report struct {
		NotCompared []catalog.UnmodeledObject `json:"not_compared"`
	}
	c.Assert(json.Unmarshal([]byte(got.Stdout), &report), qt.IsNil,
		qt.Commentf("exit %d\nstdout:\n%s\nstderr:\n%s", got.ExitCode, got.Stdout, got.Stderr))
	namesByKind := make(map[string]string, len(report.NotCompared))
	for _, object := range report.NotCompared {
		namesByKind[object.Kind] = strings.TrimPrefix(object.Name, "kept.")
	}
	c.Assert(namesByKind, qt.HasLen, 2)
	for _, kind := range []string{"rewrite rule", "publication"} {
		c.Assert(strings.HasPrefix(namesByKind[kind], "keep_"), qt.IsTrue,
			qt.Commentf("missing %s from %+v", kind, report.NotCompared))
	}
}

func TestPostgreSQLIntrospectNamesUnmodeledObjectsE2E(t *testing.T) {
	c := qt.New(t)
	// historyDatabase supplies the subscriptions table for introspection.
	database := historyDatabase(c,
		"CREATE RULE r1 AS ON DELETE TO subscriptions DO ALSO NOTHING",
		"CREATE COLLATION c1 (provider = libc, locale = 'C')",
	)
	read := runPtahIn(c, "db", "read", "--db-url", database)
	c.Assert(read.ExitCode, qt.Equals, 0, qt.Commentf("%s", read.Stderr))
	generated := runPtahIn(c, "introspect", "--db-url", database, "--output", c.TempDir())
	c.Assert(generated.ExitCode, qt.Equals, 0, qt.Commentf("%s", generated.Stderr))
	c.Assert(generated.Stdout, qt.Contains, "Imported 1 table")
	c.Assert(generated.Stderr, qt.Contains, `collation "c1"`)
	c.Assert(read.Stderr, qt.Not(qt.Contains), `collation "c1"`)
	c.Assert(read.Stdout, qt.Contains, "CREATE COLLATION")
	for _, message := range []string{read.Stderr, generated.Stderr} {
		c.Assert(message, qt.Contains, `rule "subscriptions.r1"`)
	}
}

func TestPostgreSQLDriftNamesUnmodeledAttributesE2E(t *testing.T) {
	c := qt.New(t)
	const table = "CREATE TABLE kept (id integer PRIMARY KEY, label text);"
	database := historyDatabase(c, table,
		"CREATE RULE protect AS ON DELETE TO kept DO INSTEAD NOTHING",
		"CREATE STATISTICS distribution ON id,label FROM kept",
		"ALTER TABLE kept SET (fillfactor=75)",
		"ALTER TABLE kept REPLICA IDENTITY FULL",
		"ALTER TABLE kept ALTER COLUMN label SET STORAGE EXTERNAL",
		"ALTER TABLE kept ALTER COLUMN label SET STATISTICS 17",
		"COMMENT ON CONSTRAINT kept_pkey ON kept IS 'key'",
		"CREATE TEXT SEARCH CONFIGURATION cfg (COPY=pg_catalog.english)",
		"CREATE FUNCTION expensive() RETURNS SETOF int LANGUAGE sql COST 5000 ROWS 7 AS 'SELECT 1'",
	)
	got := historyDrift(c, database, historySchemaFile(c, table), "--format", "json")
	var report struct {
		NotCompared []catalog.UnmodeledObject `json:"not_compared"`
	}
	c.Assert(json.Unmarshal([]byte(got.Stdout), &report), qt.IsNil, qt.Commentf("%s", got.Stderr))
	gotNames := make(map[string]string)
	for _, obj := range report.NotCompared {
		gotNames[obj.Kind] = obj.Name
	}
	c.Assert(gotNames["storage parameter fillfactor"], qt.Equals, "")
	c.Assert(gotNames["replica identity"], qt.Equals, "")
	for kind, name := range map[string]string{
		"rewrite rule": "kept.protect", "extended statistics": "distribution",

		"column STORAGE": "kept.label", "column STATISTICS": "kept.label",
		"primary key comment": "kept.kept_pkey", "text search configuration": "cfg",
		"function COST": "expensive()", "function ROWS": "expensive()",
	} {
		c.Assert(gotNames[kind], qt.Equals, name, qt.Commentf("%s in %v", kind, gotNames))
	}
}
