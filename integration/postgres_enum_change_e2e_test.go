//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
	"ptah.run/internal/enumrebuild"
)

// enumValuesQuery is every enum with its values in the order the type holds
// them, the type left over from an unfinished change among them.
const enumValuesQuery = `SELECT t.typname || ' ' || string_agg(e.enumlabel, ',' ORDER BY e.enumsortorder)
	FROM pg_enum e JOIN pg_type t ON t.oid = e.enumtypid GROUP BY t.oid, t.typname ORDER BY 1`

// enumTableQuery is every column of the table t with its type. A migration run
// keeps its history in tables of the same schema.
const enumTableQuery = `SELECT attname || ' ' || format_type(atttypid, atttypmod)
	FROM pg_attribute WHERE attrelid = 't'::regclass AND attnum > 0 AND NOT attisdropped ORDER BY 1`

// The held enum loses the value c, and with it the type is created again.
const (
	heldEnum     = "CREATE TYPE st AS ENUM ('a','b','c');\n"
	declaredEnum = "CREATE TYPE st AS ENUM ('a','b');\n"
)

// TestSchemaApplyConvertsEnumsOfTheLongestNameE2E removes a value from two enums
// whose 63-byte names differ in the last three bytes. The old type of each waits
// under a name of its own, which the server does not cut back to the held name
// and which the other enum does not take.
func TestSchemaApplyConvertsEnumsOfTheLongestNameE2E(t *testing.T) {
	first, second := strings.Repeat("e", 60)+"abc", strings.Repeat("e", 60)+"xyz"
	schema := func(values string) string {
		return "CREATE TYPE " + first + " AS ENUM (" + values + ");\nCREATE TYPE " + second + " AS ENUM (" + values + ");\n" +
			"CREATE TABLE t (id int PRIMARY KEY, s " + first + ", r " + second + ");\n"
	}
	for _, engine := range []dbtarget.Engine{dbtarget.PostgreSQL, dbtarget.PostgreSQL13} {
		t.Run(engine.String(), func(t *testing.T) {
			c := qt.New(t)
			target := scratchBuiltFrom(c, engine, schema("'a','b'"), "INSERT INTO t VALUES (1, 'a', 'a')")
			declared := writeSchemaSQL(c, schema("'a'"))

			out, err := runPtahNativeOutcome("schema", "apply", "--db-url", target, "--schema-file", declared, "--auto-approve")

			c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
			c.Assert(readStrings(c, target, enumValuesQuery), qt.DeepEquals, []string{first + " a", second + " a"})
			c.Assert(readStrings(c, target, "SELECT s::text || r::text FROM t"), qt.DeepEquals, []string{"aa"})
			again, err := runPtahNativeOutcome("schema", "apply", "--db-url", target, "--schema-file", declared, "--auto-approve")
			c.Assert(err, qt.IsNil, qt.Commentf("%s", again))
			c.Assert(again, qt.Contains, "Schema is synced, no changes to be made.")
		})
	}
}

// TestSchemaApplyConvertsWhatUsesAnEnumThatLosesAValueE2E removes a value from
// an enum other objects use, reads the enum and one more fact back, and
// compares again.
//
// PostgreSQL has no statement that removes a value, so the plan renames the
// type, creates it again and converts the columns that hold it. What the plan
// must follow is what the database holds: a column the same plan adds has the
// new type already, one it drops or retypes needs no conversion, and what reads
// a converted column has to leave before and come back after.
func TestSchemaApplyConvertsWhatUsesAnEnumThatLosesAValueE2E(t *testing.T) {
	tests := []struct {
		name string
		held string
		want string
		// query reads one fact about the object, and fact is its answer.
		query string
		fact  []string
	}{
		{name: "a column with a default and rows",
			held:  "CREATE TABLE t (id int PRIMARY KEY, s st NOT NULL DEFAULT 'a'); INSERT INTO t VALUES (1, 'b');",
			want:  "CREATE TABLE t (id int PRIMARY KEY, s st NOT NULL DEFAULT 'a');",
			query: "SELECT s::text || ' ' || (SELECT column_default FROM information_schema.columns WHERE column_name = 's') FROM t", fact: []string{"b 'a'::st"}},
		{name: "a new table",
			held:  "CREATE TABLE t (id int PRIMARY KEY, s st);",
			want:  "CREATE TABLE t (id int PRIMARY KEY, s st); CREATE TABLE t2 (id int PRIMARY KEY, s st);",
			query: "SELECT 't2' FROM pg_class WHERE relname = 't2'", fact: []string{"t2"}},
		{name: "a new column",
			held:  "CREATE TABLE t (id int PRIMARY KEY, s st);",
			want:  "CREATE TABLE t (id int PRIMARY KEY, s st, s2 st);",
			query: "SELECT udt_name FROM information_schema.columns WHERE column_name = 's2'", fact: []string{"st"}},
		{name: "a removed table",
			held:  "CREATE TABLE t (id int PRIMARY KEY, s st); CREATE TABLE t2 (id int PRIMARY KEY, s st);",
			want:  "CREATE TABLE t (id int PRIMARY KEY, s st);",
			query: "SELECT count(*)::text FROM pg_class WHERE relname = 't2'", fact: []string{"0"}},
		{name: "a column that becomes text",
			held:  "CREATE TABLE t (id int PRIMARY KEY, s st, k st);",
			want:  "CREATE TABLE t (id int PRIMARY KEY, s text, k st);",
			query: "SELECT udt_name FROM information_schema.columns WHERE table_name = 't' ORDER BY ordinal_position", fact: []string{"int4", "text", "st"}},
		{name: "an array with a default and rows",
			held:  "CREATE TABLE t (id int PRIMARY KEY, s st[] NOT NULL DEFAULT '{a}'); INSERT INTO t VALUES (1, '{a,b}');",
			want:  "CREATE TABLE t (id int PRIMARY KEY, s st[] NOT NULL DEFAULT '{a}');",
			query: "SELECT s::text FROM t", fact: []string{"{a,b}"}},
		{name: "a default the declaration drops",
			held:  "CREATE TABLE t (id int PRIMARY KEY, s st DEFAULT 'c');",
			want:  "CREATE TABLE t (id int PRIMARY KEY, s st);",
			query: "SELECT COALESCE(column_default, 'none') FROM information_schema.columns WHERE column_name = 's'", fact: []string{"none"}},
		{name: "a removed domain",
			held:  "CREATE DOMAIN d AS st; CREATE TABLE t (id int PRIMARY KEY, s st, k d);",
			want:  "CREATE TABLE t (id int PRIMARY KEY, s st);",
			query: "SELECT count(*)::text FROM pg_type WHERE typname = 'd'", fact: []string{"0"}},
		{name: "a view and a materialized view",
			held:  "CREATE TABLE t (id int PRIMARY KEY, s st); CREATE VIEW v AS SELECT id, s FROM t; CREATE MATERIALIZED VIEW m AS SELECT id, s FROM t;",
			want:  "CREATE TABLE t (id int PRIMARY KEY, s st); CREATE VIEW v AS SELECT id, s FROM t; CREATE MATERIALIZED VIEW m AS SELECT id, s FROM t;",
			query: "SELECT relname FROM pg_class WHERE relkind IN ('v','m') AND relnamespace = 'public'::regnamespace ORDER BY 1", fact: []string{"m", "v"}},
		{name: "a stored generated column",
			held:  "CREATE TABLE t (id int PRIMARY KEY, s st, g boolean GENERATED ALWAYS AS (s = 'a') STORED); INSERT INTO t VALUES (1, 'a');",
			want:  "CREATE TABLE t (id int PRIMARY KEY, s st, g boolean GENERATED ALWAYS AS (s = 'a') STORED);",
			query: "SELECT g::text FROM t", fact: []string{"true"}},
		{name: "a partial index with a comment",
			held:  "CREATE TABLE t (id int PRIMARY KEY, s st); CREATE INDEX i ON t (id) WHERE s = 'a'; COMMENT ON INDEX i IS 'open';",
			want:  "CREATE TABLE t (id int PRIMARY KEY, s st); CREATE INDEX i ON t (id) WHERE s = 'a'; COMMENT ON INDEX i IS 'open';",
			query: "SELECT indexdef || ' ' || obj_description('i'::regclass) FROM pg_indexes WHERE indexname = 'i'",
			fact:  []string{"CREATE INDEX i ON public.t USING btree (id) WHERE (s = 'a'::st) open"}},
		{name: "a partial index that stops naming the value",
			held:  "CREATE TABLE t (id int PRIMARY KEY, s st); CREATE INDEX i ON t (id) WHERE s = 'c';",
			want:  "CREATE TABLE t (id int PRIMARY KEY, s st); CREATE INDEX i ON t (id) WHERE s = 'b';",
			query: "SELECT indexdef FROM pg_indexes WHERE indexname = 'i'", fact: []string{"CREATE INDEX i ON public.t USING btree (id) WHERE (s = 'b'::st)"}},
		{name: "a check",
			held:  "CREATE TABLE t (id int PRIMARY KEY, s st, CONSTRAINT ck CHECK (s <> 'b'));",
			want:  "CREATE TABLE t (id int PRIMARY KEY, s st, CONSTRAINT ck CHECK (s <> 'b'));",
			query: "SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conname = 'ck'", fact: []string{"CHECK ((s <> 'b'::st))"}},
		{name: "a check that stops naming the value",
			held:  "CREATE TABLE t (id int PRIMARY KEY, s st, CONSTRAINT ck CHECK (s <> 'c'));",
			want:  "CREATE TABLE t (id int PRIMARY KEY, s st, CONSTRAINT ck CHECK (s <> 'b'));",
			query: "SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conname = 'ck'", fact: []string{"CHECK ((s <> 'b'::st))"}},
		{name: "a check no child inherits and one that is not valid",
			held: "CREATE TABLE t (id int PRIMARY KEY, s st); INSERT INTO t VALUES (1, 'a'); ALTER TABLE t ADD CONSTRAINT own CHECK (s <> 'b') NO INHERIT; " +
				"ALTER TABLE t ADD CONSTRAINT late CHECK (s <> 'a') NOT VALID;",
			want:  "CREATE TABLE t (id int PRIMARY KEY, s st, CONSTRAINT own CHECK (s <> 'b')); ALTER TABLE t ADD CONSTRAINT late CHECK (s <> 'a') NOT VALID;",
			query: "SELECT conname || ' ' || pg_get_constraintdef(oid) FROM pg_constraint WHERE conrelid = 't'::regclass AND contype = 'c' ORDER BY 1",
			fact:  []string{"late CHECK ((s <> 'a'::st)) NOT VALID", "own CHECK ((s <> 'b'::st)) NO INHERIT"}},
		{name: "a check that is not enforced",
			held:  "CREATE TABLE t (id int PRIMARY KEY, s st, CONSTRAINT ck CHECK (s <> 'a') NOT ENFORCED); INSERT INTO t VALUES (1, 'a');",
			want:  "CREATE TABLE t (id int PRIMARY KEY, s st, CONSTRAINT ck CHECK (s <> 'a') NOT ENFORCED);",
			query: "SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conname = 'ck'", fact: []string{"CHECK ((s <> 'a'::st)) NOT ENFORCED"}},
		{name: "a routine the plan drops, beside an overload it keeps",
			held: "CREATE TABLE t (id int PRIMARY KEY, s st); CREATE FUNCTION f(x st) RETURNS int LANGUAGE sql AS 'SELECT 1'; CREATE PROCEDURE p(x st[]) LANGUAGE sql AS 'SELECT 1'; " +
				"CREATE FUNCTION f(x text) RETURNS int LANGUAGE sql AS 'SELECT 1';",
			want:  "CREATE TABLE t (id int PRIMARY KEY, s st); CREATE FUNCTION f(x text) RETURNS int LANGUAGE sql AS 'SELECT 1';",
			query: "SELECT oid::regprocedure::text FROM pg_proc WHERE pronamespace = 'public'::regnamespace", fact: []string{"f(text)"}},
		{name: "an owner and privileges of its own",
			held:  "CREATE TABLE t (id int PRIMARY KEY, s st); REVOKE USAGE ON TYPE st FROM PUBLIC; GRANT USAGE ON TYPE st TO pg_monitor WITH GRANT OPTION; ALTER TYPE st OWNER TO pg_read_all_data;",
			want:  "CREATE TABLE t (id int PRIMARY KEY, s st);",
			query: "SELECT pg_get_userbyid(typowner) || ' ' || typacl::text FROM pg_type WHERE typname = 'st'",
			fact:  []string{"pg_read_all_data {pg_read_all_data=U/pg_read_all_data,pg_monitor=U*/pg_read_all_data}"}},
		{name: "a policy over a column of the name in another table, and one that calls a function of the name",
			held: "CREATE TABLE t (id int PRIMARY KEY, s st); CREATE TABLE m (id int, s text); CREATE FUNCTION s(int) RETURNS boolean LANGUAGE sql IMMUTABLE AS 'SELECT true'; " +
				"ALTER TABLE t ENABLE ROW LEVEL SECURITY; CREATE POLICY p ON t USING (EXISTS (SELECT 1 FROM m WHERE m.id = t.id AND m.s = 'x')); CREATE POLICY q ON t USING (s(id));",
			want: "CREATE TABLE t (id int PRIMARY KEY, s st); CREATE TABLE m (id int, s text); CREATE FUNCTION s(int) RETURNS boolean LANGUAGE sql IMMUTABLE AS 'SELECT true'; " +
				"ALTER TABLE t ENABLE ROW LEVEL SECURITY; CREATE POLICY p ON t USING (EXISTS (SELECT 1 FROM m WHERE m.id = t.id AND m.s = 'x')); CREATE POLICY q ON t USING (s(id));",
			query: "SELECT polname::text FROM pg_policy ORDER BY 1", fact: []string{"p", "q"}},
		{name: "a trigger whose condition calls a function of the name",
			held: "CREATE TABLE t (id int PRIMARY KEY, s st); CREATE FUNCTION s(int) RETURNS boolean LANGUAGE sql IMMUTABLE AS 'SELECT true'; " +
				"CREATE FUNCTION tf() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RETURN new; END'; CREATE TRIGGER tr AFTER INSERT ON t FOR EACH ROW WHEN (s(new.id)) EXECUTE FUNCTION tf();",
			want: "CREATE TABLE t (id int PRIMARY KEY, s st); CREATE FUNCTION s(int) RETURNS boolean LANGUAGE sql IMMUTABLE AS 'SELECT true'; " +
				"CREATE FUNCTION tf() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RETURN new; END'; CREATE TRIGGER tr AFTER INSERT ON t FOR EACH ROW WHEN (s(new.id)) EXECUTE FUNCTION tf();",
			query: "SELECT tgname::text FROM pg_trigger WHERE NOT tgisinternal", fact: []string{"tr"}},
		{name: "a new routine",
			held:  "CREATE TABLE t (id int PRIMARY KEY, s st);",
			want:  "CREATE TABLE t (id int PRIMARY KEY, s st); CREATE FUNCTION f(x st) RETURNS st LANGUAGE sql AS 'SELECT x';",
			query: "SELECT f('b')::text", fact: []string{"b"}},
		{name: "a partitioned table",
			held:  "CREATE TABLE t (id int, s st) PARTITION BY LIST (id); CREATE TABLE t1 PARTITION OF t FOR VALUES IN (1); INSERT INTO t VALUES (1, 'b');",
			want:  "CREATE TABLE t (id int, s st) PARTITION BY LIST (id); CREATE TABLE t1 PARTITION OF t FOR VALUES IN (1);",
			query: "SELECT s::text FROM t1", fact: []string{"b"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			target := databaseBuiltFrom(c, heldEnum+test.held)
			schema := writeSchemaSQL(c, declaredEnum+test.want)

			runPtahNative(c, "schema", "apply", "--db-url", target, "--schema-file", schema, "--auto-approve")
			again := runPtahNative(c, "schema", "apply", "--db-url", target, "--schema-file", schema, "--dry-run")

			c.Assert(readStrings(c, target, enumValuesQuery), qt.DeepEquals, []string{"st a,b"})
			c.Assert(readStrings(c, target, test.query), qt.DeepEquals, test.fact)
			c.Assert(again, qt.Contains, "Schema is synced")
		})
	}
}

// TestSchemaApplyRefusesAnEnumItCannotConvertE2E_FailurePath removes a value
// from an enum something else is built from. PostgreSQL has no statement that
// gives a domain, a composite type, a routine or a foreign key the new type, so
// the plan is refused before its first statement, and the refusal names the
// object.
func TestSchemaApplyRefusesAnEnumItCannotConvertE2E_FailurePath(t *testing.T) {
	tests := []struct {
		name, objects, want string
	}{
		{name: "a domain", objects: "CREATE DOMAIN d AS st; CREATE TABLE t (id int PRIMARY KEY, s d);", want: "domain public.d"},
		{name: "a composite type", objects: "CREATE TYPE pair AS (x st, y int); CREATE TABLE t (id int PRIMARY KEY, s pair);", want: "composite type public.pair"},
		{name: "a routine", objects: "CREATE FUNCTION f(x st) RETURNS int LANGUAGE sql AS 'SELECT 1';", want: "function public.f"},
		{name: "a foreign key", objects: "CREATE TABLE p (s st PRIMARY KEY); CREATE TABLE t (id int PRIMARY KEY, s st REFERENCES p (s));",
			want: "foreign key t_s_fkey of table public.t"},
		{name: "a policy", objects: "CREATE TABLE t (id int PRIMARY KEY, s st); ALTER TABLE t ENABLE ROW LEVEL SECURITY; CREATE POLICY seen ON t USING (s = 'a');",
			want: "policy seen of table public.t"},
		{name: "a policy of another table", objects: "CREATE TABLE t (id int PRIMARY KEY, s st); CREATE TABLE m (id int); ALTER TABLE m ENABLE ROW LEVEL SECURITY; " +
			"CREATE POLICY seen ON m USING (EXISTS (SELECT 1 FROM t WHERE t.id = m.id AND t.s = 'a'));", want: "policy seen of table public.m"},
		{name: "a trigger on the column", objects: "CREATE TABLE t (id int PRIMARY KEY, s st); CREATE FUNCTION tf() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RETURN new; END'; " +
			"CREATE TRIGGER tr AFTER UPDATE OF s ON t FOR EACH ROW EXECUTE FUNCTION tf();", want: "trigger tr of table public.t"},
		{name: "a partition key", objects: "CREATE TABLE t (id int, s st) PARTITION BY LIST (s); CREATE TABLE t1 PARTITION OF t FOR VALUES IN ('a');",
			want: "the partition key of table public.t"},
		{name: "an exclusion constraint", objects: "CREATE TABLE t (id int PRIMARY KEY, s st, CONSTRAINT apart EXCLUDE USING btree (id WITH =) WHERE (s = 'a'));",
			want: "exclusion constraint apart of table public.t"},
		{name: "an index of one partition", objects: "CREATE TABLE t (id int, s st) PARTITION BY LIST (id); CREATE TABLE t1 PARTITION OF t FOR VALUES IN (1); CREATE INDEX alone ON t1 (id) WHERE s = 'a';",
			want: "index alone of partition public.t1"},
		{name: "a generated column", objects: "CREATE TABLE t (id int PRIMARY KEY, g st GENERATED ALWAYS AS (CASE WHEN id > 0 THEN 'a'::st ELSE 'b'::st END) STORED);",
			want: "generated column g of table public.t"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			target := databaseBuiltFrom(c, heldEnum+test.objects)

			run := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()}, "schema", "apply", "--db-url", target,
				"--schema-file", writeSchemaSQL(c, declaredEnum+test.objects), "--auto-approve")

			c.Assert(run.ExitCode, qt.Not(qt.Equals), 0)
			c.Assert(run.Stderr, qt.Contains, "enum public.st loses 'c'")
			c.Assert(run.Stderr, qt.Contains, test.want)
			c.Assert(readStrings(c, target, enumValuesQuery), qt.DeepEquals, []string{"st a,b,c"})
		})
	}
}

// TestSchemaApplyLooksForRowsOfARemovedValueE2E_FailurePath removes a value rows
// hold, in every transaction mode. Without a transaction around the plan a
// conversion that fails leaves the type renamed and other columns converted, so
// the rows are looked for ahead of the first change.
func TestSchemaApplyLooksForRowsOfARemovedValueE2E_FailurePath(t *testing.T) {
	for _, mode := range []string{"all", "file", "none"} {
		t.Run(mode, func(t *testing.T) {
			c := qt.New(t)
			tables := "CREATE TABLE a (s st NOT NULL DEFAULT 'a'); CREATE TABLE t (id int PRIMARY KEY, s st, many st[]);"
			target := databaseBuiltFrom(c, heldEnum+tables+"INSERT INTO t VALUES (1, 'c', '{a}'), (2, 'c', '{b,c}'), (3, 'a', NULL);")
			held := readStrings(c, target, enumTableQuery)

			run := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()}, "schema", "apply", "--db-url", target,
				"--schema-file", writeSchemaSQL(c, declaredEnum+tables+"CREATE TABLE added (id int);"), "--auto-approve", "--tx-mode", mode)

			c.Assert(run.ExitCode, qt.Not(qt.Equals), 0)
			c.Assert(run.Stderr, qt.Contains, "refusing to take 'c' out of enum public.st while rows hold it: column many of table public.t (rows: 1), column s of table public.t (rows: 2)")
			c.Assert(readStrings(c, target, enumValuesQuery), qt.DeepEquals, []string{"st a,b,c"})
			c.Assert(readStrings(c, target, enumTableQuery), qt.DeepEquals, held)
			c.Assert(readStrings(c, target, "SELECT relname FROM pg_class WHERE relname = 'added'"), qt.HasLen, 0)
		})
	}
}

// TestSchemaCompareShowsARefusedEnumChangeE2E compares a database whose enum has
// another order, which a domain keeps from changing, and holds a table without a
// declared column. The plan that would run is refused; a report shows both
// differences, and what stops the first one.
func TestSchemaCompareShowsARefusedEnumChangeE2E(t *testing.T) {
	t.Setenv(enumrebuild.ReorderEnvVar, "1")
	const objects = "CREATE DOMAIN d AS st; CREATE TABLE t (id int PRIMARY KEY, s st, e d"
	target := func(c *qt.C) (database, schema string) {
		return databaseBuiltFrom(c, "CREATE TYPE st AS ENUM ('a','b');"+objects+");"), writeSchemaSQL(c, "CREATE TYPE st AS ENUM ('b','a');"+objects+", added int);")
	}
	const refusal = "enum public.st changes the order of its values from ('a', 'b') to ('b', 'a'), so the plan creates the type again"

	t.Run("schema compare", func(t *testing.T) {
		c := qt.New(t)
		database, schema := target(c)
		out := runPtahNative(c, "schema", "compare", "--db-url", database, "--schema-file", schema)
		c.Assert(out, qt.Contains, "enums_modified (1): public.st")
		c.Assert(out, qt.Contains, `ADD COLUMN "added" int`)
		c.Assert(out, qt.Contains, "Not planned (1):\n  "+refusal)
	})
	t.Run("schema diff", func(t *testing.T) {
		c := qt.New(t)
		database, schema := target(c)
		out := runPtahNative(c, "schema", "diff", "--from", database, "--to", "file://"+filepath.ToSlash(schema))
		c.Assert(out, qt.Contains, `ADD COLUMN "added" int`)
		c.Assert(out, qt.Contains, "-- NOT PLANNED: "+refusal)
	})
	t.Run("schema apply", func(t *testing.T) {
		c := qt.New(t)
		database, schema := target(c)
		out, err := runPtahNativeOutcome("schema", "apply", "--db-url", database, "--schema-file", schema, "--auto-approve")
		c.Assert(err, qt.ErrorMatches, "(?s).*domain public.d; .* --exclude 'public.st\\[type=enum\\]'.*", qt.Commentf("%s", out))
		runPtahNative(c, "schema", "apply", "--db-url", database, "--schema-file", schema, "--auto-approve", "--exclude", "public.st[type=enum]")
		c.Assert(readStrings(c, database, enumTableQuery), qt.DeepEquals, []string{"added integer", "e d", "id integer", "s st"})
	})
}

// TestSchemaApplyKeepsRevokedEnumAccessE2E creates an enum again after its owner
// took USAGE from PUBLIC. CREATE TYPE gives PUBLIC the privilege back, and the
// default privileges of the role give another role one that it never had.
func TestSchemaApplyKeepsRevokedEnumAccessE2E(t *testing.T) {
	c := qt.New(t)
	role := roleWithoutTemporary(c, dbtarget.URL(c, dbtarget.PostgreSQL), "CREATE ROLE %s")
	target := databaseBuiltFrom(c, heldEnum+"REVOKE USAGE ON TYPE st FROM PUBLIC; ALTER DEFAULT PRIVILEGES GRANT USAGE ON TYPES TO "+role+";")
	schema := writeSchemaSQL(c, declaredEnum)

	run := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()}, "schema", "apply", "--db-url", target,
		"--schema-file", schema, "--auto-approve")

	c.Assert(run.ExitCode, qt.Equals, 0, qt.Commentf("%s", run.Stderr))
	c.Assert(readStrings(c, target, enumValuesQuery), qt.DeepEquals, []string{"st a,b"})
	c.Assert(readStrings(c, target, `SELECT p.grantee::regrole::text || ' ' || p.privilege_type FROM pg_type t,
		aclexplode(COALESCE(t.typacl, acldefault('T', t.typowner))) p
		WHERE t.oid = 'st'::regtype AND p.grantee <> t.typowner`), qt.HasLen, 0)
}

// TestSchemaApplyKeepsTheOrderOfEnumValuesE2E pins that the type holds its
// values in the declared order once the plan changed it, on request where the
// order alone differs. PostgreSQL compares an enum by that order, so a value in
// another place changes what `s >= 'error'` reads.
func TestSchemaApplyKeepsTheOrderOfEnumValuesE2E(t *testing.T) {
	t.Setenv(enumrebuild.ReorderEnvVar, "1")
	tests := []struct {
		name, held, want string
		values           []string
	}{
		{name: "a value ahead of the first and one between two", held: "'info','error'", want: "'debug','info','warning','error'", values: []string{"sev debug,info,warning,error"}},
		{name: "several values at the end", held: "'low'", want: "'low','medium','high','urgent'", values: []string{"sev low,medium,high,urgent"}},
		{name: "several values at the start", held: "'z'", want: "'a','b','z'", values: []string{"sev a,b,z"}},
		{name: "the same values in another order", held: "'low','medium','high'", want: "'high','medium','low'", values: []string{"sev high,medium,low"}},
		{name: "a value in the place of another", held: "'a','b'", want: "'a','z'", values: []string{"sev a,z"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			table := "); CREATE TABLE t (id int PRIMARY KEY, s sev);"
			target := databaseBuiltFrom(c, "CREATE TYPE sev AS ENUM ("+test.held+table)
			schema := writeSchemaSQL(c, "CREATE TYPE sev AS ENUM ("+test.want+table)

			runPtahNative(c, "schema", "apply", "--db-url", target, "--schema-file", schema, "--auto-approve")
			again := runPtahNative(c, "schema", "apply", "--db-url", target, "--schema-file", schema, "--dry-run")

			c.Assert(readStrings(c, target, enumValuesQuery), qt.DeepEquals, test.values)
			c.Assert(again, qt.Contains, "Schema is synced")
		})
	}
}

// TestMigrationsGenerateEnumChangeRunsBothWaysE2E generates a migration that
// changes an enum, applies it and rolls it back, and reads the enums and the
// table back each time. It then runs again: a value the rollback leaves in the
// type is no reason for the second run to fail.
//
// A plan that adds a value beside another change writes the addition to a file
// of its own, whose rollback runs last. That rollback takes the value out again,
// so it converts the columns the database holds then.
func TestMigrationsGenerateEnumChangeRunsBothWaysE2E(t *testing.T) {
	tests := []struct {
		name, held, want string
		// reorder asks for the declared order of the values.
		reorder bool
		// after is what the enums hold once the migration ran, and rolledBack
		// once it is taken back.
		after, rolledBack []string
	}{
		{name: "one enum gains a value and another loses one",
			held:       "CREATE TYPE color AS ENUM ('red'); CREATE TYPE st AS ENUM ('a','b'); CREATE TABLE t (id int PRIMARY KEY, s st NOT NULL DEFAULT 'a', c color);",
			want:       "CREATE TYPE color AS ENUM ('red','blue'); CREATE TYPE st AS ENUM ('a'); CREATE TABLE t (id int PRIMARY KEY, s st NOT NULL DEFAULT 'a', c color);",
			after:      []string{"color red,blue", "st a"},
			rolledBack: []string{"color red", "st a,b"}},
		{name: "a value added to an enum an array and a view use",
			held: "CREATE TYPE st AS ENUM ('a','b'); CREATE TABLE t (id int PRIMARY KEY, s st, ss st[] NOT NULL DEFAULT '{a}'); " +
				"CREATE VIEW v AS SELECT id, s FROM t;",
			want: "CREATE TYPE st AS ENUM ('a','b','c'); CREATE TABLE t (id int PRIMARY KEY, s st, ss st[] NOT NULL DEFAULT '{a}'); " +
				"CREATE VIEW v AS SELECT id, s FROM t;",
			after:      []string{"st a,b,c"},
			rolledBack: []string{"st a,b"}},
		{name: "a value added beside a new column and a retyped one",
			held:       "CREATE TYPE st AS ENUM ('a','b'); CREATE TABLE t (id int PRIMARY KEY, s st, r st);",
			want:       "CREATE TYPE st AS ENUM ('a','b','c'); CREATE TABLE t (id int PRIMARY KEY, s st, r text, extra st);",
			after:      []string{"st a,b,c"},
			rolledBack: []string{"st a,b"}},
		{name: "a removed value takes the other order with it, and the rollback brings both back",
			held:       "CREATE TYPE st AS ENUM ('low','high','old','medium'); CREATE TABLE t (id int PRIMARY KEY, s st); CREATE VIEW v AS SELECT id FROM t WHERE s >= 'high';",
			want:       "CREATE TYPE st AS ENUM ('low','medium','high'); CREATE TABLE t (id int PRIMARY KEY, s st); CREATE VIEW v AS SELECT id FROM t WHERE s >= 'high';",
			after:      []string{"st low,medium,high"},
			rolledBack: []string{"st low,high,old,medium"}},
		{name: "a value removed and one added beside another order",
			held:       "CREATE TYPE st AS ENUM ('low','high','old','medium'); CREATE TABLE t (id int PRIMARY KEY, s st);",
			want:       "CREATE TYPE st AS ENUM ('low','medium','new','high'); CREATE TABLE t (id int PRIMARY KEY, s st);",
			after:      []string{"st low,medium,new,high"},
			rolledBack: []string{"st low,high,old,medium"}},
		{name: "a value added beside another order, which stays",
			held:       "CREATE TYPE st AS ENUM ('low','high','medium'); CREATE TABLE t (id int PRIMARY KEY, s st);",
			want:       "CREATE TYPE st AS ENUM ('low','minor','medium','high'); CREATE TABLE t (id int PRIMARY KEY, s st);",
			after:      []string{"st low,minor,high,medium"},
			rolledBack: []string{"st low,high,medium"}},
		{name: "another order beside a removed column", reorder: true,
			held:       "CREATE TYPE st AS ENUM ('a','b'); CREATE TABLE t (id int PRIMARY KEY, s st, r st DEFAULT 'b');",
			want:       "CREATE TYPE st AS ENUM ('b','a','c'); CREATE TABLE t (id int PRIMARY KEY, s st);",
			after:      []string{"st b,a,c"},
			rolledBack: []string{"st a,b"}},
		{name: "a value added to an enum whose namesake a routine and a domain use",
			held: "CREATE SCHEMA x; CREATE TYPE x.st AS ENUM ('a','b'); CREATE TYPE st AS ENUM ('q'); CREATE DOMAIN d AS st; " +
				"CREATE TABLE x.k (s x.st); CREATE TABLE t (id int PRIMARY KEY, s st); CREATE FUNCTION f(v st) RETURNS int LANGUAGE sql AS 'SELECT 1';",
			want: "CREATE SCHEMA x; CREATE TYPE x.st AS ENUM ('a','b','c'); CREATE TYPE st AS ENUM ('q'); CREATE DOMAIN d AS st; " +
				"CREATE TABLE x.k (s x.st); CREATE TABLE t (id int PRIMARY KEY, s st); CREATE FUNCTION f(v st) RETURNS int LANGUAGE sql AS 'SELECT 1';",
			after:      []string{"st a,b,c", "st q"},
			rolledBack: []string{"st a,b", "st q"}},
		{name: "a value added to an enum a domain is built from",
			held:       "CREATE TYPE st AS ENUM ('a','b'); CREATE DOMAIN d AS st; CREATE TABLE t (id int PRIMARY KEY, s d);",
			want:       "CREATE TYPE st AS ENUM ('a','b','c'); CREATE DOMAIN d AS st; CREATE TABLE t (id int PRIMARY KEY, s d);",
			after:      []string{"st a,b,c"},
			rolledBack: []string{"st a,b,c"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			t.Setenv(enumrebuild.ReorderEnvVar, strconv.FormatBool(test.reorder))
			target := databaseBuiltFrom(c, test.held)
			held := readStrings(c, target, enumTableQuery)
			dir := filepath.Join(c.TempDir(), "migrations")
			c.Assert(os.MkdirAll(dir, 0o750), qt.IsNil)

			runPtahNative(c, "migrations", "generate", "--db-url", target, "--migrations-dir", dir, "--schema-file", writeSchemaSQL(c, test.want), "--name", "enum")
			runPtahNative(c, "migrations", "up", "--db-url", target, "--migrations-dir", dir, "--allow-destructive")
			c.Assert(readStrings(c, target, enumValuesQuery), qt.DeepEquals, test.after)
			runPtahNative(c, "migrations", "down", "--db-url", target, "--migrations-dir", dir, "--target", "0", "--confirm")

			c.Assert(readStrings(c, target, enumValuesQuery), qt.DeepEquals, test.rolledBack)
			c.Assert(readStrings(c, target, enumTableQuery), qt.DeepEquals, held)
			runPtahNative(c, "migrations", "up", "--db-url", target, "--migrations-dir", dir, "--allow-destructive")
			c.Assert(readStrings(c, target, enumValuesQuery), qt.DeepEquals, test.after)
		})
	}
}
