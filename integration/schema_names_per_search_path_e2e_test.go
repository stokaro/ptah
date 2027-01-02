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
)

// TestSchemaApplyRefusesANameTheTargetHidesE2E compares b with a target whose
// schema a holds a namesake of an object of public that b uses. The source has
// none, so read on the path a,public it prints the name of public without a
// schema, and in the session of the target the same text is the name of a. The
// run is refused before it writes anything, and schema diff is refused too.
func TestSchemaApplyRefusesANameTheTargetHidesE2E(t *testing.T) {
	for _, hides := range []struct{ by, kind, name, shared, use, namesake string }{
		{by: `column "id" of table "b"."t"`, kind: "relation", name: "sq", shared: "CREATE SEQUENCE public.sq;", use: "CREATE TABLE b.t (id int DEFAULT nextval('public.sq'));", namesake: "CREATE SEQUENCE a.sq;"},
		{by: `view "b"."v"`, kind: "relation", name: "items", shared: "CREATE TABLE public.items (id int);", use: "CREATE VIEW b.v AS SELECT id FROM public.items;", namesake: "CREATE TABLE a.items (id int);"},
		{by: `column "m" of table "b"."t"`, kind: "type", name: "mood", shared: "CREATE TYPE public.mood AS ENUM ('x');", use: "CREATE TABLE b.t (m public.mood);", namesake: "CREATE TYPE a.mood AS ENUM ('x', 'a');"},
		{by: `column "c" of table "b"."t"`, kind: "type", name: "comp", shared: "CREATE TYPE public.comp AS (i int);", use: "CREATE TABLE b.t (c public.comp);", namesake: "CREATE TYPE a.comp AS (i int, j int);"},
		{by: `view "b"."v"`, kind: "function", name: "g", shared: "CREATE FUNCTION public.g(text) RETURNS text LANGUAGE sql IMMUTABLE AS 'SELECT $1'; CREATE FUNCTION a.g(int) RETURNS int LANGUAGE sql IMMUTABLE AS 'SELECT $1';",
			use: "CREATE VIEW b.v AS SELECT public.g('k'::text) AS g;", namesake: "CREATE FUNCTION a.g(text) RETURNS text LANGUAGE sql IMMUTABLE AS 'SELECT ''a''';"},
		{by: `view "b"."v"`, kind: "operator", name: "===", shared: "CREATE FUNCTION public.same(int, int) RETURNS bool LANGUAGE sql IMMUTABLE AS 'SELECT $1 = $2'; CREATE OPERATOR public.=== (LEFTARG = int, RIGHTARG = int, FUNCTION = public.same);",
			use: "CREATE VIEW b.v AS SELECT 1 OPERATOR(public.===) 2 AS same;", namesake: "CREATE OPERATOR a.=== (LEFTARG = int, RIGHTARG = int, FUNCTION = public.same);"},
		{by: `index "mv_g" of materialized view "b"."mv"`, kind: "function", name: "g", shared: textFunction,
			use: "CREATE TABLE b.t (v text); CREATE MATERIALIZED VIEW b.mv AS SELECT v FROM b.t; CREATE INDEX mv_g ON b.mv (public.g(v));", namesake: hidingFunction},
		{by: `constraint "ck" of table "b"."t"`, kind: "function", name: "g", shared: textFunction, use: "CREATE TABLE b.t (v text, CONSTRAINT ck CHECK (public.g(v) <> 'z'));", namesake: hidingFunction},
		{by: `constraint "bc" of table "b"."child"`, kind: "function", name: "g", shared: textFunction + "CREATE TABLE public.base (v text, CONSTRAINT bc CHECK (public.g(v) <> 'z'));",
			use: "CREATE TABLE b.child (x int) INHERITS (public.base);", namesake: hidingFunction},
		{by: `index "ex" of table "b"."t"`, kind: "function", name: "g", shared: textFunction, use: "CREATE TABLE b.t (v text, CONSTRAINT ex EXCLUDE ((public.g(v)) WITH =));", namesake: hidingFunction},
		{by: `policy "po" of table "b"."t"`, kind: "function", name: "g", shared: textFunction, use: "CREATE TABLE b.t (v text); CREATE POLICY po ON b.t USING (public.g(v) = 'k');", namesake: hidingFunction},
		{by: `trigger "tr" of table "b"."t"`, kind: "function", name: "g", shared: textFunction + "CREATE FUNCTION public.stamp() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RETURN NEW; END';",
			use: "CREATE TABLE b.t (v text); CREATE TRIGGER tr BEFORE UPDATE ON b.t FOR EACH ROW WHEN (public.g(NEW.v) = 'k') EXECUTE FUNCTION public.stamp();", namesake: hidingFunction},
		{by: `index "t_v" of table "b"."t"`, kind: "text search configuration", name: "cfg", shared: "CREATE TEXT SEARCH CONFIGURATION public.cfg (COPY = simple);",
			use: "CREATE TABLE b.t (v text); CREATE INDEX t_v ON b.t USING gin (to_tsvector('public.cfg', v));", namesake: "CREATE TEXT SEARCH CONFIGURATION a.cfg (COPY = english);"},
	} {
		t.Run(hides.kind+" "+hides.name, func(t *testing.T) {
			c := qt.New(t)
			target, source := declaredSchemaTarget(c, dbtarget.PostgreSQL), declaredSchemaTarget(c, dbtarget.PostgreSQL)
			schemas := "CREATE SCHEMA a; CREATE SCHEMA b;" + hides.shared
			declaredSchemaExec(c, target, schemas+hides.namesake)
			declaredSchemaExec(c, source, schemas+hides.use)
			targetURL, sourceURL := planE2ESearchPath(c, target, "a,public"), planE2ESearchPath(c, source, "b")
			refusal := `with search_path "a,public", the ` + hides.by + ` uses the ` + hides.kind + ` "public"."` + hides.name +
				`" in the source and would use the ` + hides.kind + ` "a"."` + hides.name + `" in the target`

			applied := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()}, "schema", "apply",
				"--db-url", targetURL, "--to", sourceURL, "--schemas", "b", "--auto-approve")
			compared := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()}, "schema", "diff",
				"--from", targetURL, "--to", sourceURL, "--schemas", "b")

			c.Assert(applied.ExitCode, qt.Not(qt.Equals), 0, historyComment(applied))
			c.Assert(applied.Stderr, qt.Contains, refusal, historyComment(applied))
			c.Assert(compared.ExitCode, qt.Not(qt.Equals), 0, historyComment(compared))
			c.Assert(compared.Stderr, qt.Contains, refusal, historyComment(compared))
			c.Assert(readScopeValue(c, target, "SELECT count(*)::text FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'b'"), qt.Equals, "0")
		})
	}
}

// textFunction is a function of public, and hidingFunction one of a that a call
// finds first on the path a,public.
const (
	textFunction   = "CREATE FUNCTION public.g(text) RETURNS text LANGUAGE sql IMMUTABLE AS 'SELECT $1'; "
	hidingFunction = "CREATE FUNCTION a.g(text) RETURNS text LANGUAGE sql IMMUTABLE AS 'SELECT ''a''';"
)

// TestSchemaApplyRefusesANameItDoesNotCreateE2E applies b, whose definition uses
// an object of a that the target lacks and the run does not create: a is no
// schema of the run, or Ptah creates no object of that kind. The target has a
// namesake in public, which the text would name there.
func TestSchemaApplyRefusesANameItDoesNotCreateE2E(t *testing.T) {
	const aggregate = "CREATE AGGREGATE %.agg(int) (SFUNC = int4pl, STYPE = int);"
	for _, lacks := range []struct {
		name, schemas, shared, source, used string
		flags                               []string
	}{
		{name: "an enum that a view alone uses", schemas: "a,b", used: "mood", flags: []string{"--include", "b.v", "--include", "b.t"},
			shared: "CREATE TYPE public.mood AS ENUM ('x', 'y');", source: "CREATE TYPE a.mood AS ENUM ('x', 'z'); CREATE VIEW b.v AS SELECT id, 'x'::a.mood AS m FROM b.t;"},
		{name: "a function of an extension the run leaves out", schemas: "a,b", used: "digest", flags: []string{"--exclude", "*[type=extension]"},
			shared: "CREATE FUNCTION public.digest(text, text) RETURNS bytea LANGUAGE sql IMMUTABLE AS 'SELECT NULL::bytea';",
			source: "CREATE EXTENSION pgcrypto SCHEMA a; CREATE VIEW b.v AS SELECT a.digest('k'::text, 'md5'::text) AS d;"},
		{name: "a schema outside the run", schemas: "b", used: "sq", shared: "CREATE SEQUENCE public.sq;", source: "CREATE SEQUENCE a.sq; ALTER TABLE b.t ALTER id SET DEFAULT nextval('a.sq');"},
		{name: "a text search configuration beside a table of its name", schemas: "a,b", used: "cfg", shared: "CREATE TEXT SEARCH CONFIGURATION public.cfg (COPY = simple);",
			source: "CREATE TEXT SEARCH CONFIGURATION a.cfg (COPY = simple); CREATE TABLE a.cfg (id int); CREATE INDEX t_x ON b.t (to_tsvector('a.cfg', id::text));"},
		{name: "an aggregate the run leaves out", schemas: "a,b", used: "agg", flags: []string{"--exclude", "*[type=aggregate]"}, shared: strings.ReplaceAll(aggregate, "%", "public"),
			source: strings.ReplaceAll(aggregate, "%", "a") + "CREATE VIEW b.v AS SELECT a.agg(id) AS sum FROM b.t;"},
	} {
		t.Run(lacks.name, func(t *testing.T) {
			c := qt.New(t)
			target, source := declaredSchemaTarget(c, dbtarget.PostgreSQL), declaredSchemaTarget(c, dbtarget.PostgreSQL)
			schemas := "CREATE SCHEMA a; CREATE SCHEMA b; CREATE TABLE b.t (id int);" + lacks.shared
			declaredSchemaExec(c, target, schemas)
			declaredSchemaExec(c, source, schemas+lacks.source)

			args := append([]string{"schema", "apply", "--db-url", planE2ESearchPath(c, target, "a,public"), "--to", source,
				"--schemas", lacks.schemas, "--auto-approve"}, lacks.flags...)

			applied := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()}, args...)

			c.Assert(applied.ExitCode, qt.Not(qt.Equals), 0, historyComment(applied))
			c.Assert(applied.Stderr, qt.Contains, `"a"."`+lacks.used+`" in the source and would use the `, historyComment(applied))
		})
	}
}

// TestSchemaApplyAllowsANamesakeNothingUsesE2E has databases that hold one name
// in two schemas of the path of the target, where no definition of the source
// means another object there. The run goes ahead.
func TestSchemaApplyAllowsANamesakeNothingUsesE2E(t *testing.T) {
	const schemas = "CREATE SCHEMA a; CREATE SCHEMA b; "
	const synced = "Schema is synced, no changes to be made"
	for _, holds := range []struct {
		name, target, source, wanted string
		flags                        []string
	}{
		{name: "a table no definition uses", target: "CREATE TABLE a.jobs (id int);", source: "CREATE TABLE public.jobs (id int);", flags: []string{"--schemas", "b"}, wanted: synced},
		{name: "a function of another argument", target: "CREATE FUNCTION a.fmt(int) RETURNS int LANGUAGE sql IMMUTABLE AS 'SELECT $1'; " + textFormat, source: textFormat,
			flags: []string{"--schemas", "b"}, wanted: synced},
		{name: "a table the plan drops", target: "CREATE TABLE a.jobs (id int); CREATE TABLE public.jobs (id int);", source: "CREATE TABLE public.jobs (id int);",
			flags: []string{"--schemas", "a,b"}, wanted: `DROP TABLE "a"."jobs"`},
		{name: "a function a trigger runs", target: "CREATE FUNCTION a.stamp() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RETURN NEW; END'; " + stampedTable, source: stampedTable,
			flags: []string{"--schemas", "b"}, wanted: synced},
		{name: "an aggregate and a rule", target: "CREATE TABLE a.jobs (id int); CREATE FUNCTION a.add(int, int) RETURNS int LANGUAGE sql AS 'SELECT 1'; " + unplanned, source: unplanned,
			flags: []string{"--schemas", "b"}, wanted: synced},
		{name: "a view an exclusion leaves out", target: hiddenJobs, source: usedJobs, flags: []string{"--schemas", "b", "--exclude", "b.v", "--exclude", "b.t.*[type=policy|index|check|trigger]"}, wanted: addedColumn},
		{name: "views and parts left out by type", target: hiddenJobs, source: usedJobs, flags: []string{"--schemas", "b", "--exclude", "*[type=view]", "--exclude", "*.*[type=policy|index|check|trigger]"}, wanted: addedColumn},
		{name: "a procedure left out with the functions", target: "CREATE TYPE a.k AS ENUM ('x'); CREATE TYPE public.k AS ENUM ('x'); CREATE TABLE b.t (id int);",
			source: "CREATE TYPE public.k AS ENUM ('x'); CREATE TABLE b.t (id int, n text); CREATE PROCEDURE b.pr(x public.k) LANGUAGE sql AS 'SELECT 1';",
			flags:  []string{"--schemas", "b", "--exclude", "*[type=function]"}, wanted: addedColumn},
		{name: "an index the server makes on a partition", target: hidingFunction + textFunction + partitioned + "CREATE TABLE b.t (id int);",
			source: textFunction + partitioned + "CREATE INDEX pi ON b.pt (public.g(n)); CREATE TABLE b.t (id int, n text);",
			flags:  []string{"--schemas", "b", "--exclude", "b.pt.pi"}, wanted: addedColumn},
		{name: "an enum that comes with a table", target: "CREATE TYPE public.k AS ENUM ('x');", source: "CREATE TYPE public.k AS ENUM ('x'); CREATE TYPE a.k AS ENUM ('y'); CREATE TABLE b.t (k a.k);",
			flags: []string{"--schemas", "a,b", "--include", "b.t"}, wanted: `CREATE TYPE "a"."k" AS ENUM ('y')`},
		{name: "a policy with the name of an index, left out by type", target: hidingFunction + textFunction + "CREATE TABLE b.t (id int);",
			source: textFunction + "CREATE TABLE b.t (id int, n text); CREATE INDEX same ON b.t (id); CREATE POLICY same ON b.t USING (public.g(n) = 'k');",
			flags:  []string{"--schemas", "b", "--exclude", "*[type=policy]"}, wanted: addedColumn},
		{name: "an aggregate the plan creates", target: "CREATE AGGREGATE public.agg(int) (SFUNC = int4pl, STYPE = int); CREATE TABLE b.t (id int);",
			source: "CREATE AGGREGATE public.agg(int) (SFUNC = int4pl, STYPE = int); CREATE AGGREGATE a.agg(int) (SFUNC = int4pl, STYPE = int); CREATE TABLE b.t (id int); CREATE VIEW b.v AS SELECT a.agg(id) AS sum FROM b.t;",
			flags:  []string{"--schemas", "a,b"}, wanted: `CREATE AGGREGATE "a"."agg"(`},
		{name: "a table whose own columns its parts use", target: strings.ReplaceAll(ownColumns, "%", "a") + strings.ReplaceAll(ownColumns, "%", "b"),
			source: strings.ReplaceAll(ownColumns, "%", "b"), flags: []string{"--schemas", "b"}, wanted: synced},
		{name: "a table a foreign key names", target: "CREATE TABLE a.jobs (id int PRIMARY KEY); " + jobReference, source: jobReference, flags: []string{"--schemas", "b,public"}, wanted: synced},
	} {
		t.Run(holds.name, func(t *testing.T) {
			c := qt.New(t)
			target, source := declaredSchemaTarget(c, dbtarget.PostgreSQL), declaredSchemaTarget(c, dbtarget.PostgreSQL)
			declaredSchemaExec(c, target, schemas+holds.target)
			declaredSchemaExec(c, source, schemas+holds.source)
			args := append([]string{"schema", "apply", "--db-url", planE2ESearchPath(c, target, "a,b,public"), "--to", source, "--dry-run"}, holds.flags...)

			applied := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()}, args...)

			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(applied.Stdout, qt.Contains, holds.wanted, historyComment(applied))
		})
	}
}

// stampedTable is a trigger of b that runs a function of public.
const stampedTable = `CREATE FUNCTION public.stamp() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RETURN NEW; END'; CREATE TABLE b.t (id int);
CREATE TRIGGER tr BEFORE UPDATE ON b.t FOR EACH ROW EXECUTE FUNCTION public.stamp();`

// unplanned are an aggregate and a rule of b over objects of public. A plan names
// the function of the aggregate with its schema, and creates no rule.
const unplanned = `CREATE FUNCTION public.add(int, int) RETURNS int LANGUAGE sql AS 'SELECT $1 + $2'; CREATE TABLE public.jobs (id int); CREATE TABLE b.t (id int);
CREATE AGGREGATE b.total(int) (SFUNC = public.add, STYPE = int); CREATE RULE r AS ON DELETE TO b.t DO ALSO DELETE FROM public.jobs;`

// usedJobs are a view, a policy, an index, a check and a trigger of b that use
// objects of public, and hiddenJobs is a table of b without its last column beside
// a namesake in a of what they use. addedColumn is the change of that table.
const (
	usedJobs = `CREATE TABLE public.jobs (id int); CREATE FUNCTION public.norm(int) RETURNS int LANGUAGE sql IMMUTABLE AS 'SELECT $1';
CREATE FUNCTION public.stamp() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RETURN NEW; END'; CREATE TABLE b.t (id int, n text, CONSTRAINT ck CHECK (public.norm(id) > 0));
CREATE VIEW b.v AS SELECT id FROM public.jobs; CREATE INDEX ix ON b.t (public.norm(id)); CREATE POLICY po ON b.t USING (EXISTS (SELECT 1 FROM public.jobs));
CREATE TRIGGER tr BEFORE UPDATE ON b.t FOR EACH ROW WHEN (public.norm(NEW.id) > 0) EXECUTE FUNCTION public.stamp();`
	hiddenJobs  = `CREATE TABLE public.jobs (id int); CREATE TABLE a.jobs (id int); CREATE FUNCTION a.norm(int) RETURNS int LANGUAGE sql IMMUTABLE AS 'SELECT 0'; CREATE TABLE b.t (id int);`
	addedColumn = `ALTER TABLE "b"."t" ADD COLUMN "n" text`
)

// ownColumns is a table of the schema % whose generated column, check, index
// and policy read its other columns.
const ownColumns = `CREATE TABLE %.own (id int, n int GENERATED ALWAYS AS (id + 1) STORED, CONSTRAINT own_ck CHECK (id > 0)); CREATE INDEX own_ix ON %.own ((id + 2));
CREATE POLICY own_po ON %.own USING (id > 1); `

// partitioned is a table of b with one partition.
const partitioned = `CREATE TABLE b.pt (id int, n text) PARTITION BY RANGE (id); CREATE TABLE b.pt1 PARTITION OF b.pt FOR VALUES FROM (0) TO (9); `

// textFormat is a function of public and a view of b that calls it.
const textFormat = `CREATE FUNCTION public.fmt(text) RETURNS text LANGUAGE sql IMMUTABLE AS 'SELECT $1'; CREATE VIEW b.v AS SELECT public.fmt('k'::text) AS k;`

// jobReference is a table of public and a table of b whose foreign key names it.
const jobReference = `CREATE TABLE public.jobs (id int PRIMARY KEY); CREATE TABLE b.t (job int REFERENCES public.jobs (id));`

// TestMigrateDiffRefusesANameTheDirectoryHidesE2E is the refusal of
// [TestSchemaApplyRefusesANameTheTargetHidesE2E] for a migration directory,
// which holds the namesake only once it is replayed on the dev database.
func TestMigrateDiffRefusesANameTheDirectoryHidesE2E(t *testing.T) {
	c := qt.New(t)
	source, dev := declaredSchemaTarget(c, dbtarget.PostgreSQL), declaredSchemaTarget(c, dbtarget.PostgreSQL)
	declaredSchemaExec(c, source, hidden+hiddenUsers)
	dir := c.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, "20260101000000_init.sql"), []byte("CREATE SCHEMA a;\nCREATE SEQUENCE public.sq;\nCREATE SEQUENCE a.sq;\n"), 0o600), qt.IsNil)
	dirURL := "file://" + filepath.ToSlash(dir)
	hashed := clirun.Run(c, clirun.Compat, clirun.Options{Dir: dir}, "migrate", "hash", "--dir", dirURL)
	c.Assert(hashed.ExitCode, qt.Equals, 0, historyComment(hashed))

	diffed := clirun.Run(c, clirun.Compat, trustedReplay(c), "migrate", "diff", "name", "--dir", dirURL,
		"--dev-url", planE2ESearchPath(c, dev, "a,public"), "--to", source, "--schema", "b")

	c.Assert(diffed.ExitCode, qt.Not(qt.Equals), 0, historyComment(diffed))
	c.Assert(diffed.Stderr, qt.Contains, `uses the relation "public"."sq" in the source and would use the relation "a"."sq" in the target`, historyComment(diffed))
	written, err := filepath.Glob(filepath.Join(dir, "*.sql"))
	c.Assert(err, qt.IsNil)
	c.Assert(written, qt.HasLen, 1)
}

// TestSchemaApplyCreatesANamesakeOfPublicE2E applies a schema with a table and a
// sequence whose names public has too, to a target that lacks them. The plan
// creates them before what names them, and the search path of the target finds
// them before those of public, so nothing is refused. The selection leaves out a
// table that nothing uses.
func TestSchemaApplyCreatesANamesakeOfPublicE2E(t *testing.T) {
	c := qt.New(t)
	target, source := declaredSchemaTarget(c, dbtarget.PostgreSQL), declaredSchemaTarget(c, dbtarget.PostgreSQL)
	declaredSchemaExec(c, target, hidden)
	declaredSchemaExec(c, source, hidden+`CREATE TABLE a.tmp_x (id int); CREATE SEQUENCE a.sq START 7; CREATE TABLE a.items (id int DEFAULT nextval('a.sq'));
CREATE VIEW a.v AS SELECT id FROM a.items;`)
	targetURL := planE2ESearchPath(c, target, "a,public")

	applied := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()}, "schema", "apply",
		"--db-url", targetURL, "--to", source, "--schemas", "a", "--exclude", "a.tmp_x", "--auto-approve")

	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	c.Assert(readScopeValue(c, planE2ESearchPath(c, target, "pg_catalog"),
		"SELECT concat_ws(' | ', (SELECT pg_get_expr(adbin, adrelid) FROM pg_attrdef WHERE adrelid = 'a.items'::regclass), pg_get_viewdef('a.v'::regclass))"),
		qt.Equals, "nextval('a.sq'::regclass) |  SELECT id\n   FROM a.items;")
}

// TestSchemaApplyOfEqualPathsReadsBothSidesAlikeE2E compares two equal databases
// whose URLs search the same schemas. They hold what one session prints with a
// schema and another one without: a function by the name of a built-in one, a
// type of an extension outside the path, an index on a materialized view that
// calls a function, and rights on a function whose argument has a type of b.
func TestSchemaApplyOfEqualPathsReadsBothSidesAlikeE2E(t *testing.T) {
	const objects = `CREATE SCHEMA b; CREATE SCHEMA ext; CREATE EXTENSION citext SCHEMA ext;
CREATE FUNCTION public.concat(int, int) RETURNS text LANGUAGE sql IMMUTABLE AS 'SELECT $1::text';
CREATE FUNCTION b.lower(text) RETURNS text LANGUAGE sql IMMUTABLE AS 'SELECT $1';
CREATE FUNCTION b.g(int) RETURNS int LANGUAGE sql IMMUTABLE AS 'SELECT $1';
CREATE TYPE b.mood AS ENUM ('x');
CREATE FUNCTION b.f(b.mood) RETURNS int LANGUAGE sql IMMUTABLE AS 'SELECT 1';
REVOKE EXECUTE ON FUNCTION b.f(b.mood) FROM PUBLIC;
CREATE TABLE b.t (id int PRIMARY KEY, n text, e ext.citext, u text GENERATED ALWAYS AS (pg_catalog.lower(n)) STORED,
CONSTRAINT ck CHECK (e <> 'q'::ext.citext), CONSTRAINT cl CHECK (b.lower(n) = 'b'));
CREATE INDEX t_e ON b.t (e) WHERE e <> 'z'::ext.citext;
CREATE VIEW b.v AS SELECT public.concat(id, id) AS own, pg_catalog.concat(id, id) AS builtin FROM b.t;
CREATE MATERIALIZED VIEW b.mv AS SELECT id FROM b.t;
CREATE INDEX mv_g ON b.mv (b.g(id));`
	for _, pin := range []string{"b", "public", "b,public", "public,b"} {
		t.Run(pin, func(t *testing.T) {
			c := qt.New(t)
			target, source := declaredSchemaTarget(c, dbtarget.PostgreSQL), declaredSchemaTarget(c, dbtarget.PostgreSQL)
			declaredSchemaExec(c, target, objects)
			declaredSchemaExec(c, source, objects)

			pinned := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()}, "schema", "apply",
				"--db-url", planE2ESearchPath(c, target, pin), "--to", planE2ESearchPath(c, source, pin), "--schemas", "b,public", "--auto-approve")
			unpinned := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()}, "schema", "apply",
				"--db-url", target, "--to", source, "--schemas", "b,public", "--auto-approve")

			c.Assert(pinned.ExitCode, qt.Equals, 0, historyComment(pinned))
			c.Assert(pinned.Stdout, qt.Contains, "Schema is synced, no changes to be made", historyComment(pinned))
			c.Assert(unpinned.ExitCode, qt.Equals, 0, historyComment(unpinned))
			c.Assert(unpinned.Stdout, qt.Contains, "Schema is synced, no changes to be made", historyComment(unpinned))
		})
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
