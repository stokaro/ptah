//go:build integration

package integration_test

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// PostgreSQL prints a name without its schema when the session's search path
// finds it, in a default, a CHECK, a view body, a policy and a column type. So
// the URLs of two databases that differ in search_path print one object in two
// ways, and a text printed for one session can name another object in the
// other. These tests name the schemas of the run, move the pin of each URL, and
// read the catalog and the rows back. schema_two_scopes_e2e_test.go holds
// databases whose URLs read two schemas that stand for each other.

// namedObjects is one object of each kind whose definition names another
// object of its schema, in the schema {s}, and a row.
const namedObjects = `CREATE SCHEMA {s};
CREATE TYPE {s}.mood AS ENUM ('x', 'y');
CREATE SEQUENCE {s}.sq;
CREATE FUNCTION {s}.g(int) RETURNS int LANGUAGE sql IMMUTABLE AS 'SELECT 1';
CREATE DOMAIN {s}.d AS int DEFAULT nextval('{s}.sq') CHECK ({s}.g(VALUE) > 0);
CREATE DOMAIN {s}.dm AS {s}.mood;
CREATE TYPE {s}.pair AS (l int, r {s}.mood, rs {s}.mood[], d {s}.d);
CREATE TYPE {s}.rg AS RANGE (subtype = {s}.mood);
CREATE TABLE {s}.t (id int PRIMARY KEY DEFAULT nextval('{s}.sq'), m {s}.mood DEFAULT 'x', d {s}.d, p {s}.pair, ms {s}.mood[],
g int GENERATED ALWAYS AS ({s}.g(id)) STORED, CONSTRAINT ck CHECK ({s}.g(id) > 0));
INSERT INTO {s}.t DEFAULT VALUES;
CREATE INDEX t_ix ON {s}.t ({s}.g(id)) WHERE m = 'x'::{s}.mood;
CREATE VIEW {s}.v AS SELECT id, m FROM {s}.t;
CREATE MATERIALIZED VIEW {s}.mv AS SELECT id, m FROM {s}.t;
CREATE UNIQUE INDEX mv_id ON {s}.mv (id);
CREATE FUNCTION {s}.tg() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RETURN NEW; END';
CREATE TRIGGER trg BEFORE INSERT ON {s}.t FOR EACH ROW WHEN ({s}.g(NEW.id) > 0) EXECUTE FUNCTION {s}.tg();
ALTER TABLE {s}.t ENABLE ROW LEVEL SECURITY;
CREATE POLICY pol ON {s}.t USING ({s}.g(id) > 0);
GRANT SELECT ON {s}.t, {s}.v TO ` + twoScopesRole + `;
COMMENT ON TABLE {s}.t IS 'c'; COMMENT ON TYPE {s}.mood IS 'c';
`

// namedObjectsReadBack counts what the schemas a and b hold, by catalog, and
// the rows of the two tables.
const namedObjectsReadBack = `SELECT concat_ws(' ',
(SELECT count(*) FROM pg_class WHERE relnamespace IN ('a'::regnamespace, 'b'::regnamespace)),
(SELECT count(*) FROM pg_type WHERE typnamespace IN ('a'::regnamespace, 'b'::regnamespace)),
(SELECT count(*) FROM pg_proc WHERE pronamespace IN ('a'::regnamespace, 'b'::regnamespace)),
(SELECT count(*) FROM pg_trigger WHERE NOT tgisinternal), (SELECT count(*) FROM pg_policy),
(SELECT count(*) FROM pg_constraint WHERE connamespace IN ('a'::regnamespace, 'b'::regnamespace)),
(SELECT count(*) FROM a.t) + (SELECT count(*) FROM b.t))`

// namedPins are the URLs of one database: with no search_path, which reads
// every schema, pinned to each of the schemas a and b, and pinned to both.
func namedPins(c *qt.C, database string) []struct{ name, url string } {
	c.Helper()
	return []struct{ name, url string }{
		{name: "no pin", url: database},
		{name: "a", url: planE2ESearchPath(c, database, "a")},
		{name: "b", url: planE2ESearchPath(c, database, "b")},
		{name: "b and a", url: planE2ESearchPath(c, database, "b,a")},
	}
}

// TestNamedSchemasOfEqualDatabasesAreSyncedE2E compares two databases that hold
// the same objects in two schemas, for each pin of the two URLs and each list
// of schemas. No run plans a statement: read as its own URL prints it, the
// table b.t of one side is another table than the b.t of the other, and the
// plan drops it with its row.
func TestNamedSchemasOfEqualDatabasesAreSyncedE2E(t *testing.T) {
	c := qt.New(t)
	target, source := declaredSchemaTarget(c, dbtarget.PostgreSQL), declaredSchemaTarget(c, dbtarget.PostgreSQL)
	for _, schema := range []string{"a", "b"} {
		declaredSchemaExec(c, target, strings.ReplaceAll(namedObjects, "{s}", schema))
		declaredSchemaExec(c, source, strings.ReplaceAll(namedObjects, "{s}", schema))
	}
	held := readScopeValue(c, target, namedObjectsReadBack)
	for _, to := range namedPins(c, target) {
		for _, from := range namedPins(c, source) {
			for _, schemas := range []string{"a", "b", "a,b"} {
				t.Run("target "+to.name+"/source "+from.name+"/"+schemas, func(t *testing.T) {
					c := qt.New(t)

					applied := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()}, "schema", "apply",
						"--db-url", to.url, "--to", from.url, "--schemas", schemas, "--auto-approve")
					diffed := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()}, "schema", "diff",
						"--from", to.url, "--to", from.url, "--schemas", schemas)

					c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
					c.Assert(applied.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", historyComment(applied))
					c.Assert(diffed.ExitCode, qt.Equals, 0, historyComment(diffed))
					c.Assert(diffed.Stdout, qt.Equals, "Schemas are synced, no changes to be made.\n", historyComment(diffed))
					c.Assert(readScopeValue(c, target, namedObjectsReadBack), qt.Equals, held)
				})
			}
		}
	}
}

// namesakes is a sequence, an enum, a domain, a function and a table that the
// schema {s} holds beside a namesake in the other schema. The sequence starts
// at {n}, and the last label of the enum is the schema's name.
const namesakes = `CREATE SCHEMA {s};
CREATE SEQUENCE {s}.sq START {n};
CREATE TYPE {s}.mood AS ENUM ('x', '{s}');
CREATE DOMAIN {s}.d AS int CHECK (VALUE <> {n});
CREATE FUNCTION {s}.g(int) RETURNS int LANGUAGE sql IMMUTABLE AS 'SELECT {n}';
CREATE TABLE {s}.items (id int, origin text DEFAULT '{s}');
INSERT INTO {s}.items VALUES (1);
`

// namesakeUsers are the table and the view of b that name the objects of b.
const namesakeUsers = `CREATE TABLE b.t (id int PRIMARY KEY DEFAULT nextval('b.sq'), m b.mood, ms b.mood[], d b.d, CONSTRAINT ck CHECK (b.g(id) = 100));
CREATE VIEW b.v AS SELECT id, origin FROM b.items;
`

// namesakesReadBack is which object each name of b.t and b.v is bound to, a
// schema on every one because the session's search path holds none of them.
const namesakesReadBack = `SELECT concat_ws(' | ',
(SELECT string_agg(pg_get_expr(adbin, adrelid), ',') FROM pg_attrdef WHERE adrelid = 'b.t'::regclass),
(SELECT string_agg(format_type(atttypid, atttypmod), ' ' ORDER BY attnum) FROM pg_attribute WHERE attrelid = 'b.t'::regclass AND attnum > 1),
(SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conname = 'ck'),
(SELECT string_agg(DISTINCT refobjid::regclass::text, ',') FROM pg_depend JOIN pg_rewrite r ON r.oid = objid
  WHERE classid = 'pg_rewrite'::regclass AND refclassid = 'pg_class'::regclass AND r.ev_class = 'b.v'::regclass AND refobjid <> r.ev_class))`

// TestSchemaApplyTypesAColumnAsTheSourceDoesE2E creates a table of b whose
// column has the enum of a, where both schemas hold an enum mood. A run that
// names b alone reads no other enum than b.mood, and the catalog reports the
// type as mood. The column keeps the type it has in the source, and a target
// whose column has the other type is not equal to it.
func TestSchemaApplyTypesAColumnAsTheSourceDoesE2E(t *testing.T) {
	const (
		held    = "SELECT format_type(atttypid, atttypmod) FROM pg_attribute WHERE attrelid = 'b.t'::regclass AND attname = 'm'"
		another = "ALTER TABLE b.t ALTER COLUMN m TYPE b.mood USING 'x'::b.mood"
	)
	for _, pin := range []string{"public", "a", "b"} {
		t.Run("both pinned to "+pin, func(t *testing.T) {
			c := qt.New(t)
			target, source := declaredSchemaTarget(c, dbtarget.PostgreSQL), declaredSchemaTarget(c, dbtarget.PostgreSQL)
			for _, database := range []string{target, source} {
				declaredSchemaExec(c, database, strings.NewReplacer("{s}", "a", "{n}", "1").Replace(namesakes))
				declaredSchemaExec(c, database, strings.NewReplacer("{s}", "b", "{n}", "100").Replace(namesakes))
			}
			declaredSchemaExec(c, source, "CREATE TABLE b.t (id int, m a.mood)")
			args := []string{"schema", "apply", "--db-url", planE2ESearchPath(c, target, pin),
				"--to", planE2ESearchPath(c, source, pin), "--schemas", "b", "--auto-approve"}
			catalog := planE2ESearchPath(c, target, "pg_catalog")

			created := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()}, args...)
			c.Assert(created.ExitCode, qt.Equals, 0, historyComment(created))
			c.Assert(readScopeValue(c, catalog, held), qt.Equals, "a.mood")

			declaredSchemaExec(c, target, another)
			compared := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()}, "schema", "diff",
				"--from", planE2ESearchPath(c, target, pin), "--to", planE2ESearchPath(c, source, pin), "--schemas", "b")

			c.Assert(compared.ExitCode, qt.Equals, 0, historyComment(compared))
			c.Assert(compared.Stdout, qt.Contains, `ALTER COLUMN "m" TYPE a.mood`, historyComment(compared))
		})
	}
}

// hidden is what a table, a view and a type of b name in public, beside nothing
// of those names in another schema.
const (
	hidden = `CREATE SCHEMA a; CREATE SCHEMA b;
CREATE SEQUENCE public.sq START 5000; CREATE TYPE public.mood AS ENUM ('x', 'p');
CREATE TABLE public.items (id int); INSERT INTO public.items VALUES (99);
`
	hiddenUsers = `CREATE TYPE b.pair AS (r public.mood);
CREATE TABLE b.t (id int DEFAULT nextval('public.sq'), m public.mood, CONSTRAINT ck CHECK (m <> 'p'::public.mood));
CREATE VIEW b.v AS SELECT id FROM public.items;
`
	// hiddenBy is a namesake in a, which a session on a,public finds first.
	hiddenBy = `CREATE SEQUENCE a.sq START 1000; CREATE TYPE a.mood AS ENUM ('x', 'a');
CREATE TABLE a.items (id int); INSERT INTO a.items VALUES (1);
`
	hiddenReadBack = `SELECT concat_ws(' | ',
(SELECT pg_get_expr(adbin, adrelid) FROM pg_attrdef WHERE adrelid = 'b.t'::regclass),
(SELECT string_agg(format_type(atttypid, atttypmod), ' ' ORDER BY attrelid::regclass::text, attnum) FROM pg_attribute WHERE attrelid IN ('b.t'::regclass, 'b.pair'::regclass) AND attnum > 0),
(SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conname = 'ck'), pg_get_viewdef('b.v'::regclass))`
)

// TestSchemaApplyNamesWhatANamesakeOfTheTargetHidesE2E compares b with a target
// whose schema a holds a namesake of each object of public that b names. The
// source has none, so a session of the source on a,public prints the names of
// public without a schema, and in a session of the target on a,public the same
// texts are the names of a. The first run is over equal schemas b, and the
// second one creates its objects.
func TestSchemaApplyNamesWhatANamesakeOfTheTargetHidesE2E(t *testing.T) {
	const want = `nextval('public.sq'::regclass) | public.mood integer public.mood | CHECK ((m <> 'p'::public.mood)) |  SELECT id
   FROM public.items;`
	for _, held := range []struct{ name, objects, applied string }{
		{name: "a target that holds them", objects: hidden + hiddenUsers + hiddenBy, applied: "Schema is synced, no changes to be made"},
		{name: "a target without them", objects: hidden + hiddenBy, applied: "Schema apply completed successfully"},
	} {
		for _, pin := range []string{"a", "b", "public"} {
			t.Run(held.name+"/source pinned to "+pin, func(t *testing.T) {
				c := qt.New(t)
				target, source := declaredSchemaTarget(c, dbtarget.PostgreSQL), declaredSchemaTarget(c, dbtarget.PostgreSQL)
				declaredSchemaExec(c, target, held.objects)
				declaredSchemaExec(c, source, hidden+hiddenUsers)
				targetURL, sourceURL := planE2ESearchPath(c, target, "a,public"), planE2ESearchPath(c, source, pin)

				applied := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()}, "schema", "apply",
					"--db-url", targetURL, "--to", sourceURL, "--schemas", "b", "--auto-approve")
				compared := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()}, "schema", "diff",
					"--from", targetURL, "--to", sourceURL, "--schemas", "b")

				c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
				c.Assert(applied.Stdout, qt.Contains, held.applied, historyComment(applied))
				c.Assert(readScopeValue(c, planE2ESearchPath(c, target, "pg_catalog"), hiddenReadBack), qt.Equals, want)
				c.Assert(compared.Stdout, qt.Equals, "Schemas are synced, no changes to be made.\n", historyComment(compared))
			})
		}
	}
}

// TestSchemaDiffThroughAPoolerNamesWhatTheSourceNamesE2E compares two equal
// databases, the first through a proxy that refuses the search_path parameter:
// its session looks in public, whatever the URL pins. Printed for the pinned
// schema, the sequence of the source has no schema in the default, and the
// session of the proxy reads the name as that of public.
func TestSchemaDiffThroughAPoolerNamesWhatTheSourceNamesE2E(t *testing.T) {
	c := qt.New(t)
	pooled, direct := dbtarget.URL(c, dbtarget.PostgreSQLRefusingPool), dbtarget.URL(c, dbtarget.PostgreSQL)
	source := declaredSchemaTarget(c, dbtarget.PostgreSQL)
	suffix := strconv.FormatInt(time.Now().UnixNano(), 10)
	objects := strings.NewReplacer("{a}", "pa_"+suffix, "{b}", "pb_"+suffix, "{sq}", "sq_"+suffix)
	const shared = "CREATE SEQUENCE public.{sq};"
	admin, err := sql.Open("pgx", direct)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() {
		_, dropErr := admin.ExecContext(context.Background(), objects.Replace("DROP SCHEMA IF EXISTS {a}, {b} CASCADE; DROP SEQUENCE IF EXISTS public.{sq}"))
		c.Check(dropErr, qt.IsNil)
		c.Check(admin.Close(), qt.IsNil)
	})
	for _, database := range []string{direct, source} {
		declaredSchemaExec(c, database, objects.Replace(shared+`CREATE SCHEMA {a}; CREATE SCHEMA {b}; CREATE SEQUENCE {a}.{sq}; CREATE TABLE {a}.items (id int);
CREATE TABLE {b}.t (id int DEFAULT nextval('{a}.{sq}'), v int); CREATE VIEW {b}.v AS SELECT id FROM {a}.items;`))
	}

	compared := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()}, "schema", "diff",
		"--from", planE2ESearchPath(c, pooled, objects.Replace("{a}")), "--to", planE2ESearchPath(c, source, objects.Replace("{a}")),
		"--schemas", objects.Replace("{a},{b}"))

	c.Assert(compared.ExitCode, qt.Equals, 0, historyComment(compared))
	c.Assert(compared.Stdout, qt.Equals, "Schemas are synced, no changes to be made.\n", historyComment(compared))
}

// TestSchemaApplyOfANameTwoSchemasShareE2E compares two equal databases in which
// the schema a holds a function, a table and a domain by the names of three in
// public, for each pin of the source and each list of schemas. Keyed as objects
// of public where the read names no schema, the two of a pair are one object,
// and the run ends in an internal error.
func TestSchemaApplyOfANameTwoSchemasShareE2E(t *testing.T) {
	c := qt.New(t)
	const shared = `CREATE FUNCTION %.stamp() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RETURN NEW; END';
CREATE TABLE %.users (id int PRIMARY KEY); INSERT INTO %.users VALUES (1); CREATE UNLOGGED TABLE %.cache (id int); CREATE DOMAIN %.code AS int;
`
	target, source := declaredSchemaTarget(c, dbtarget.PostgreSQL), declaredSchemaTarget(c, dbtarget.PostgreSQL)
	for _, database := range []string{target, source} {
		declaredSchemaExec(c, database, "CREATE SCHEMA a;"+strings.ReplaceAll(shared, "%", "a")+strings.ReplaceAll(shared, "%", "public"))
	}
	sources := []struct{ name, url string }{
		{name: "no pin", url: source},
		{name: "a", url: planE2ESearchPath(c, source, "a")},
		{name: "a and public", url: planE2ESearchPath(c, source, "a,public")},
	}
	for _, from := range sources {
		for _, schemas := range []string{"a", "public", "a,public"} {
			for _, binary := range respelledPrograms {
				t.Run(binary.name+"/source "+from.name+"/"+schemas, func(t *testing.T) {
					c := qt.New(t)

					applied := clirun.Run(c, binary.program, clirun.Options{Dir: c.TempDir()}, "schema", "apply",
						binary.urlFlag, planE2ESearchPath(c, target, "a"), "--to", from.url, binary.schemas, schemas, "--auto-approve")

					c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
					c.Assert(applied.Stdout, qt.Contains, "Schema is synced, no changes to be made", historyComment(applied))
					c.Assert(readScopeValue(c, target, "SELECT concat((SELECT count(*) FROM a.users), (SELECT count(*) FROM public.users))"), qt.Equals, "11")
				})
			}
		}
	}
}

// TestSchemaApplyNamesATypeOfASchemaItDoesNotReadE2E creates a table of b whose
// column has the enum a.kind, in a run that names b alone. The target holds an
// enum public.kind too, and its session finds that one by the bare name.
// Written bare, the column is created with it, and every later comparison finds
// the two equal.
func TestSchemaApplyNamesATypeOfASchemaItDoesNotReadE2E(t *testing.T) {
	const (
		kind  = "CREATE SCHEMA a; CREATE SCHEMA b; CREATE TYPE a.kind AS ENUM ('x', 'a');\n"
		table = "CREATE TABLE b.t (id int, m a.kind);\n"
		held  = "SELECT format_type(atttypid, atttypmod) FROM pg_attribute WHERE attrelid = 'b.t'::regclass AND attname = 'm'"
	)
	for _, pin := range []string{"public", "b"} {
		t.Run("both pinned to "+pin, func(t *testing.T) {
			c := qt.New(t)
			target, source := declaredSchemaTarget(c, dbtarget.PostgreSQL), declaredSchemaTarget(c, dbtarget.PostgreSQL)
			declaredSchemaExec(c, target, kind+"CREATE TYPE public.kind AS ENUM ('x', 'p')")
			declaredSchemaExec(c, source, kind+table)
			args := []string{"schema", "apply", "--db-url", planE2ESearchPath(c, target, pin),
				"--to", planE2ESearchPath(c, source, pin), "--schemas", "b", "--auto-approve"}

			created := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()}, args...)
			c.Assert(created.ExitCode, qt.Equals, 0, historyComment(created))
			c.Assert(readScopeValue(c, planE2ESearchPath(c, target, "pg_catalog"), held), qt.Equals, "a.kind")

			again := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()}, args...)
			c.Assert(again.Stdout, qt.Contains, "Schema is synced, no changes to be made", historyComment(again))
		})
	}
}

// TestSchemaApplyBindsEachNameAsTheSourceDoesE2E creates a table and a view of
// b whose sequence, types, function and table have a namesake in a. A URL pinned
// to b prints `nextval('sq')` for the sequence b.sq. Run as printed on a target
// whose URL is pinned to a, the statement binds the default to a.sq and the
// column to a.mood, and every later comparison finds the two equal.
func TestSchemaApplyBindsEachNameAsTheSourceDoesE2E(t *testing.T) {
	pins := []struct{ target, source, schemas string }{
		{target: "a", source: "b", schemas: "a,b"},
		{target: "public", source: "b", schemas: "b"},
		{target: "b", source: "a", schemas: "a,b"},
		{target: "b", source: "public", schemas: "a,b"},
	}
	for _, binary := range respelledPrograms {
		for _, pin := range pins {
			t.Run(binary.name+"/target "+pin.target+"/source "+pin.source, func(t *testing.T) {
				c := qt.New(t)
				target, source := declaredSchemaTarget(c, dbtarget.PostgreSQL), declaredSchemaTarget(c, dbtarget.PostgreSQL)
				for _, database := range []string{target, source} {
					declaredSchemaExec(c, database, strings.NewReplacer("{s}", "a", "{n}", "1").Replace(namesakes))
					declaredSchemaExec(c, database, strings.NewReplacer("{s}", "b", "{n}", "100").Replace(namesakes))
				}
				declaredSchemaExec(c, source, namesakeUsers)
				args := []string{"schema", "apply", binary.urlFlag, planE2ESearchPath(c, target, pin.target),
					"--to", planE2ESearchPath(c, source, pin.source), binary.schemas, pin.schemas, "--auto-approve"}

				applied := clirun.Run(c, binary.program, clirun.Options{Dir: c.TempDir()}, args...)
				c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
				held := readScopeValue(c, planE2ESearchPath(c, target, "pg_catalog"), namesakesReadBack)
				again := clirun.Run(c, binary.program, clirun.Options{Dir: c.TempDir()}, args...)

				c.Assert(held, qt.Equals, readScopeValue(c, planE2ESearchPath(c, source, "pg_catalog"), namesakesReadBack))
				c.Assert(held, qt.Equals, "nextval('b.sq'::regclass) | b.mood b.mood[] b.d | CHECK ((b.g(id) = 100)) | b.items")
				declaredSchemaExec(c, target, "INSERT INTO b.t (m) VALUES ('b')")
				c.Assert(readScopeValue(c, target, "SELECT string_agg(id || m::text, ',') FROM b.t"), qt.Equals, "100b")
				c.Assert(readScopeValue(c, target, "SELECT origin FROM b.v"), qt.Equals, "b")
				c.Assert(again.Stdout, qt.Contains, "Schema is synced, no changes to be made", historyComment(again))
			})
		}
	}
}

// TestMigrateDiffOfNamedSchemasIsSyncedE2E compares a migration directory with
// a database that holds what it builds, for each pin of the database's URL and
// each list of schemas. A run that names a alone reads the directory at a, so a
// sequence or a type of b in the desired state is written into a new migration
// that every database refuses, or changes the type b holds.
func TestMigrateDiffOfNamedSchemasIsSyncedE2E(t *testing.T) {
	c := qt.New(t)
	source := declaredSchemaTarget(c, dbtarget.PostgreSQL)
	history := strings.NewReplacer("{s}", "a", "{n}", "1").Replace(namesakes) +
		strings.NewReplacer("{s}", "b", "{n}", "100").Replace(namesakes) + namesakeUsers
	declaredSchemaExec(c, source, history)
	dir := c.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, "20260101000000_init.sql"), []byte(history), 0o600), qt.IsNil)
	dirURL := "file://" + filepath.ToSlash(dir)
	hashed := clirun.Run(c, clirun.Compat, clirun.Options{Dir: dir}, "migrate", "hash", "--dir", dirURL)
	c.Assert(hashed.ExitCode, qt.Equals, 0, historyComment(hashed))
	for _, from := range namedPins(c, source) {
		for _, schemas := range []string{"a", "b", "a,b"} {
			t.Run("source "+from.name+"/"+schemas, func(t *testing.T) {
				c := qt.New(t)

				diffed := clirun.Run(c, clirun.Compat, trustedReplay(c), "migrate", "diff", "name", "--dir", dirURL,
					"--dev-url", declaredSchemaTarget(c, dbtarget.PostgreSQL), "--to", from.url, "--schema", schemas)

				c.Assert(diffed.ExitCode, qt.Equals, 0, historyComment(diffed))
				c.Assert(diffed.Stdout, qt.Contains, "The migration directory is synced with the desired state", historyComment(diffed))
				written, err := filepath.Glob(filepath.Join(dir, "*.sql"))
				c.Assert(err, qt.IsNil)
				c.Assert(written, qt.HasLen, 1)
			})
		}
	}
}

// TestSchemaApplyRefusesAViewOfAnUnselectedTableE2E names one schema of a
// source whose URL pins none, where a view of that schema reads a table of
// another one. The target does not hold the table, so the view cannot be
// created, and the run says which table it leaves out.
func TestSchemaApplyRefusesAViewOfAnUnselectedTableE2E(t *testing.T) {
	c := qt.New(t)
	target, source := declaredSchemaTarget(c, dbtarget.PostgreSQL), declaredSchemaTarget(c, dbtarget.PostgreSQL)
	declaredSchemaExec(c, source, "CREATE TABLE items (id int); CREATE SCHEMA b; CREATE VIEW b.v AS SELECT id FROM public.items")

	refused := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()}, "schema", "apply",
		"--db-url", target, "--to", source, "--schemas", "b", "--auto-approve")

	c.Assert(refused.ExitCode, qt.Not(qt.Equals), 0, historyComment(refused))
	c.Assert(refused.Stderr, qt.Contains, `view "b.v" references "public.items", but "public.items" is not selected`)
	c.Assert(readScopeValue(c, target, "SELECT count(*)::text FROM pg_namespace WHERE nspname = 'b'"), qt.Equals, "0")
}
