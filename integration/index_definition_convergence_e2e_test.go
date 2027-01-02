//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
)

// indexDefinitions reads every index of the public schema as the server prints
// it, and every constraint, in one line each. The table where an apply logs its
// statements is no part of a schema.
const indexDefinitions = `SELECT string_agg(line, E'\n' ORDER BY line) FROM (
	SELECT indexdef AS line FROM pg_indexes WHERE schemaname = 'public'
	UNION ALL
	SELECT conrelid::regclass || ' ' || conname || ' ' || pg_get_constraintdef(oid) FROM pg_constraint WHERE connamespace = 'public'::regnamespace
) lines WHERE line NOT LIKE '%ptah_schema_apply_log%'`

// convergentIndexes are declarations the server prints back in words of its
// own. Each file, loaded into a database as it is, describes that database.
var convergentIndexes = []struct{ name, schema string }{
	{
		name: "expression keys over varchar",
		schema: "CREATE TABLE t (id int PRIMARY KEY, a varchar(20), b varchar(20));\n" +
			"CREATE INDEX two_varchar ON t (lower(a), lower(b));\n" +
			"CREATE INDEX mixed ON t (lower(a), id, upper(b) DESC);\n" +
			"CREATE UNIQUE INDEX uq2 ON t (lower(a), lower(b)) WHERE b IS NOT NULL;\n",
	},
	{
		name: "a collation of a key",
		schema: `CREATE TABLE t (id int PRIMARY KEY, a text, b text COLLATE "C");` + "\n" +
			`CREATE INDEX plain ON t (a COLLATE "C");` + "\n" +
			`CREATE INDEX descending ON t (a COLLATE "C" DESC NULLS LAST);` + "\n" +
			`CREATE INDEX with_class ON t (a COLLATE "C" text_pattern_ops);` + "\n" +
			`CREATE INDEX of_call ON t (lower(a) COLLATE "C");` + "\n" +
			`CREATE INDEX of_expression ON t ((a || b) COLLATE "C", id);` + "\n" +
			`CREATE INDEX of_the_column ON t (b COLLATE "C");` + "\n" +
			`CREATE INDEX of_the_database ON t (a COLLATE "default");` + "\n" +
			`CREATE INDEX with_schema ON t (a COLLATE pg_catalog."C");` + "\n",
	},
	{
		name: "a key in parentheses",
		schema: "CREATE TABLE t (id int PRIMARY KEY, a text, b varchar(20), n int);\n" +
			`CREATE INDEX of_call ON t ((lower(a) COLLATE "C"));` + "\n" +
			`CREATE INDEX of_cast ON t ((n::text COLLATE "C"), ((b)::text COLLATE "C"));` + "\n" +
			`CREATE UNIQUE INDEX of_two ON t ((lower(b) COLLATE pg_catalog."C"), (upper(b) COLLATE "POSIX"));` + "\n" +
			`CREATE INDEX of_column ON t ((a COLLATE "C"), ((n)) DESC, (t.b));` + "\n" +
			`CREATE INDEX of_expression ON t (((a || 'x') COLLATE "C") DESC);` + "\n" +
			`CREATE INDEX of_operand ON t ((a || b COLLATE "C"));` + "\n" +
			"CREATE UNIQUE INDEX of_constant ON t ((true));\n",
	},
	{
		name: "keys that state more than their column",
		schema: "CREATE TABLE t (id int, u int, v int, w int, x int,\n" +
			"  CONSTRAINT t_pkey PRIMARY KEY (id) INCLUDE (v),\n" +
			"  CONSTRAINT t_u_key UNIQUE (u) INCLUDE (v),\n" +
			"  CONSTRAINT w UNIQUE (w) INCLUDE (v),\n" +
			"  CONSTRAINT t_x_key UNIQUE NULLS NOT DISTINCT (x) INCLUDE (v));\n" +
			"CREATE TABLE c (id int PRIMARY KEY, u int REFERENCES t (u));\n",
	},
	{
		name: "storage parameters",
		schema: "CREATE TABLE t (a int, b text, c tsvector);\n" +
			"CREATE INDEX filled ON t (a) WITH (deduplicate_items = off, fillfactor = 70);\n" +
			"CREATE INDEX words ON t USING gin (c) WITH (fastupdate = off);\n",
	},
	{
		name: "words of a clause inside a name or a string",
		schema: "CREATE TABLE t (id integer PRIMARY KEY, included_in integer NOT NULL, tax integer, note text, \"x,y\" integer);\n" +
			"ALTER TABLE t ADD CONSTRAINT t_u UNIQUE (included_in) INCLUDE (tax);\n" +
			"ALTER TABLE t ADD CONSTRAINT t_v UNIQUE (tax) INCLUDE (\"x,y\");\n" +
			"CREATE UNIQUE INDEX t_n ON t (note) WHERE note <> 'nulls not distinct';\n",
	},
	{
		name: "unnamed EXCLUDE constraints over expressions",
		schema: "CREATE TABLE t1 (id int PRIMARY KEY, a int, b int, EXCLUDE USING btree ((a::text || b::text) WITH =));\n" +
			"CREATE TABLE t2 (id int PRIMARY KEY, name text, EXCLUDE USING btree (trim(leading from name) WITH =));\n" +
			"CREATE TABLE t3 (id int PRIMARY KEY, a int, EXCLUDE USING btree ((CASE WHEN a > 0 THEN 1 ELSE 2 END + 1) WITH =));\n" +
			"CREATE TABLE t4 (id int PRIMARY KEY, a int, name text, EXCLUDE USING btree (CAST(a AS text) WITH =),\n" +
			"  EXCLUDE USING btree ((name IS NORMALIZED) WITH =));\n",
	},
}

// TestAnUnchangedIndexPlansNothingE2E loads each file into a database, plans the
// file against it and the database against itself, which finds nothing to do,
// and copies the database through the SQL its inspection writes: the copy has
// the same indexes and constraints.
func TestAnUnchangedIndexPlansNothingE2E(t *testing.T) {
	for _, row := range convergentIndexes {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			held := databaseBuiltFrom(c, row.schema)
			file := filepath.Join(c.TempDir(), "schema.sql")
			c.Assert(os.WriteFile(file, []byte(row.schema), 0o600), qt.IsNil)

			planned := runPtahIn(c, "schema", "apply", "--db-url", held, "--schema-file", file, "--dry-run")
			itself := runPtahIn(c, "schema", "diff", "--from", held, "--to", held)
			inspected := runPtahIn(c, "schema", "inspect", "--db-url", held, "--format", "sql")

			c.Assert(itself.Stdout, qt.Equals, "Schemas are synced, no changes to be made.\n", historyComment(itself))
			c.Assert(planned.ExitCode, qt.Equals, 0, historyComment(planned))
			c.Assert(planned.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", historyComment(planned))
			c.Assert(inspected.ExitCode, qt.Equals, 0, historyComment(inspected))
			copied := databaseBuiltFrom(c, inspected.Stdout)
			c.Assert(includeChildFixture{database: copied}.read(c, indexDefinitions), qt.Equals,
				includeChildFixture{database: held}.read(c, indexDefinitions))
		})
	}
}

// TestInspectedHCLBuildsTheSameIndexesE2E copies a database through the HCL its
// inspection writes. The document holds the text of a key that has a collation
// and the INCLUDE list of a key, so the copy has the same indexes.
func TestInspectedHCLBuildsTheSameIndexesE2E(t *testing.T) {
	for _, row := range convergentIndexes[1:4] {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			held := databaseBuiltFrom(c, row.schema)
			inspected := runPtahIn(c, "schema", "inspect", "--db-url", held)
			c.Assert(inspected.ExitCode, qt.Equals, 0, historyComment(inspected))
			c.Assert(inspected.Stderr, qt.Not(qt.Contains), "warning: indexes")
			file := filepath.Join(c.TempDir(), "schema.hcl")
			c.Assert(os.WriteFile(file, []byte(inspected.Stdout), 0o600), qt.IsNil)
			copied := databaseBuiltFrom(c, "SELECT 1;")

			applied := runPtahIn(c, "schema", "apply", "--db-url", copied, "--schema-file", file, "--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(includeChildFixture{database: copied}.read(c, indexDefinitions), qt.Equals,
				includeChildFixture{database: held}.read(c, indexDefinitions))
		})
	}
}

// TestAPredicateTheServerPrintsAnewE2E compares a database with itself and with
// the SQL its inspection writes. The server prints the predicate with a cast of
// the whole list, and where it reads that text it prints a cast of each
// element, so its answer about the text is not the text it holds.
func TestAPredicateTheServerPrintsAnewE2E(t *testing.T) {
	c := qt.New(t)
	held := databaseBuiltFrom(c, "CREATE TABLE t (id int PRIMARY KEY, b varchar(20));\nCREATE INDEX i ON t (id) WHERE b IN ('x', 'y');\n")
	inspected := runPtahIn(c, "schema", "inspect", "--db-url", held, "--format", "sql")
	c.Assert(inspected.ExitCode, qt.Equals, 0, historyComment(inspected))
	file := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(file, []byte(inspected.Stdout), 0o600), qt.IsNil)

	itself := runPtahIn(c, "schema", "diff", "--from", held, "--to", held)
	planned := runPtahIn(c, "schema", "apply", "--db-url", held, "--schema-file", file, "--dry-run")

	c.Assert(itself.Stdout, qt.Equals, "Schemas are synced, no changes to be made.\n", historyComment(itself))
	c.Assert(planned.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", historyComment(planned))
}

// TestAGoModelKeepsThePayloadOfAKeyE2E writes Go models for a database whose
// primary key and UNIQUE have an INCLUDE list, and plans them against the same
// database: a plan here would drop the lists.
func TestAGoModelKeepsThePayloadOfAKeyE2E(t *testing.T) {
	c := qt.New(t)
	held := databaseBuiltFrom(c, "CREATE TABLE t (id int, u int, v int, PRIMARY KEY (id) INCLUDE (v), UNIQUE (u) INCLUDE (v));\n")
	models := filepath.Join(c.TempDir(), "models")

	introspected := runPtahIn(c, "introspect", "--db-url", held, "--output", models, "--package", "models")
	planned := runPtahIn(c, "schema", "apply", "--db-url", held, "--root-dir", models, "--dry-run")

	c.Assert(introspected.ExitCode, qt.Equals, 0, historyComment(introspected))
	c.Assert(planned.ExitCode, qt.Equals, 0, historyComment(planned))
	c.Assert(planned.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", historyComment(planned))
}

// TestAnInspectedHCLPlansNothingE2E writes each database as HCL, which has no
// attribute for a storage parameter such as fillfactor, and plans the document
// against the same database. What the document cannot say stays on the server:
// a plan here would drop it.
func TestAnInspectedHCLPlansNothingE2E(t *testing.T) {
	for _, row := range convergentIndexes {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			held := databaseBuiltFrom(c, row.schema)
			inspected := runPtahIn(c, "schema", "inspect", "--db-url", held)
			c.Assert(inspected.ExitCode, qt.Equals, 0, historyComment(inspected))
			file := filepath.Join(c.TempDir(), "schema.hcl")
			c.Assert(os.WriteFile(file, []byte(inspected.Stdout), 0o600), qt.IsNil)

			planned := runPtahIn(c, "schema", "apply", "--db-url", held, "--schema-file", file, "--dry-run")

			c.Assert(planned.ExitCode, qt.Equals, 0, historyComment(planned))
			c.Assert(planned.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", historyComment(planned))
		})
	}
}

// TestAChangedIndexClauseIsPlannedOnceE2E changes one clause of an index, or
// takes it out, applies the file and applies it again. The first run builds the
// index the file declares, and the second finds nothing to do.
func TestAChangedIndexClauseIsPlannedOnceE2E(t *testing.T) {
	const table = "CREATE TABLE t (id int PRIMARY KEY, a varchar(20), b varchar(20));\n"
	for _, row := range []struct{ name, from, to, want string }{
		{name: "the second expression", from: "CREATE INDEX i ON t (lower(a), lower(b));", to: "CREATE INDEX i ON t (lower(a), upper(b));",
			want: "CREATE INDEX i ON public.t USING btree (lower((a)::text), upper((b)::text))"},
		{name: "a collation added", from: "CREATE INDEX i ON t (a);", to: `CREATE INDEX i ON t (a COLLATE "C");`,
			want: `CREATE INDEX i ON public.t USING btree (a COLLATE "C")`},
		{name: "a collation taken out", from: `CREATE INDEX i ON t (a COLLATE "C");`, to: "CREATE INDEX i ON t (a);",
			want: "CREATE INDEX i ON public.t USING btree (a)"},
		{name: "another collation", from: `CREATE INDEX i ON t (a COLLATE "C" DESC);`, to: `CREATE INDEX i ON t (a COLLATE "POSIX" DESC);`,
			want: `CREATE INDEX i ON public.t USING btree (a COLLATE "POSIX" DESC)`},
		{name: "the list of a key of the table", from: "ALTER TABLE t ADD CONSTRAINT i UNIQUE (a) INCLUDE (b);", to: "ALTER TABLE t ADD CONSTRAINT i UNIQUE (a) INCLUDE (id);",
			want: "CREATE UNIQUE INDEX i ON public.t USING btree (a) INCLUDE (id)"},
		{name: "a storage parameter", from: "CREATE INDEX i ON t (a) WITH (fillfactor = 70);", to: "CREATE INDEX i ON t (a) WITH (fillfactor = 80);",
			want: "CREATE INDEX i ON public.t USING btree (a) WITH (fillfactor='80')"},
		{name: "a storage parameter taken out", from: "CREATE INDEX i ON t (a) WITH (fillfactor = 70);", to: "CREATE INDEX i ON t (a);",
			want: "CREATE INDEX i ON public.t USING btree (a)"},
	} {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			held := databaseBuiltFrom(c, table+row.from+"\n")
			file := filepath.Join(c.TempDir(), "schema.sql")
			c.Assert(os.WriteFile(file, []byte(table+row.to+"\n"), 0o600), qt.IsNil)

			first := runPtahIn(c, "schema", "apply", "--db-url", held, "--schema-file", file, "--auto-approve")
			second := runPtahIn(c, "schema", "apply", "--db-url", held, "--schema-file", file, "--dry-run")

			c.Assert(first.ExitCode, qt.Equals, 0, historyComment(first))
			c.Assert(includeChildFixture{database: held}.read(c, "SELECT indexdef FROM pg_indexes WHERE indexname = 'i'"), qt.Equals, row.want)
			c.Assert(second.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", historyComment(second))
		})
	}
}

// TestAnOperatorClassOutsideTheSearchPathE2E reads an index whose operator
// class pg_trgm put in a schema the connection does not search. The inspected
// SQL and HCL name the class where it is, so each builds the index in an empty
// database and describes the one it came from. A file that names the schema of
// a class the search path finds describes the index too.
func TestAnOperatorClassOutsideTheSearchPathE2E(t *testing.T) {
	const (
		extension = "CREATE SCHEMA extensions;\nCREATE EXTENSION pg_trgm SCHEMA extensions;\n"
		schema    = "CREATE TABLE t (id integer PRIMARY KEY, name text);\n" +
			"CREATE INDEX t_trgm ON t USING gin (name extensions.gin_trgm_ops);\n"
	)
	for _, format := range []string{"sql", "hcl"} {
		t.Run(format, func(t *testing.T) {
			c := qt.New(t)
			held := boundToPublic(c, databaseBuiltFrom(c, extension+schema))
			inspected := runPtahIn(c, "schema", "inspect", "--db-url", held, "--format", format)
			c.Assert(inspected.ExitCode, qt.Equals, 0, historyComment(inspected))
			c.Assert(inspected.Stdout, qt.Contains, "extensions.gin_trgm_ops")
			file := filepath.Join(c.TempDir(), "schema."+format)
			c.Assert(os.WriteFile(file, []byte(inspected.Stdout), 0o600), qt.IsNil)
			copied := boundToPublic(c, databaseBuiltFrom(c, extension))

			again := runPtahIn(c, "schema", "apply", "--db-url", held, "--schema-file", file, "--dry-run")
			applied := runPtahIn(c, "schema", "apply", "--db-url", copied, "--schema-file", file, "--auto-approve")
			converged := runPtahIn(c, "schema", "apply", "--db-url", copied, "--schema-file", file, "--dry-run")

			c.Assert(again.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", historyComment(again))
			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(converged.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", historyComment(converged))
		})
	}
	t.Run("a schema on a name the search path finds", func(t *testing.T) {
		c := qt.New(t)
		const declared = "CREATE EXTENSION pg_trgm;\nCREATE TABLE t (id integer PRIMARY KEY, name text);\n"
		held := databaseBuiltFrom(c, declared+"CREATE INDEX t_trgm ON t USING gin (name gin_trgm_ops);\n")
		file := filepath.Join(c.TempDir(), "schema.sql")
		c.Assert(os.WriteFile(file, []byte(declared+
			"CREATE INDEX t_trgm ON t USING gin (name public.gin_trgm_ops);\n"), 0o600), qt.IsNil)

		planned := runPtahIn(c, "schema", "apply", "--db-url", boundToPublic(c, held), "--schema-file", file, "--dry-run")

		c.Assert(planned.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", historyComment(planned))
	})
}

// TestIntrospectNamesWhatItLeavesOutOfAnIndexE2E writes Go models for a database
// whose index has a storage parameter and a collation, which an annotation has
// no attribute for. The run names both, and the models plan nothing against the
// database they came from.
func TestIntrospectNamesWhatItLeavesOutOfAnIndexE2E(t *testing.T) {
	c := qt.New(t)
	held := databaseBuiltFrom(c, "CREATE TABLE t (id int PRIMARY KEY, a text);\n"+
		"CREATE INDEX i ON t (a COLLATE \"C\") WITH (fillfactor = 70);\n")
	models := filepath.Join(c.TempDir(), "models")

	introspected := runPtahIn(c, "introspect", "--db-url", held, "--output", models, "--package", "models")
	planned := runPtahIn(c, "schema", "apply", "--db-url", held, "--root-dir", models, "--dry-run")

	c.Assert(introspected.ExitCode, qt.Equals, 0, historyComment(introspected))
	c.Assert(introspected.Stderr, qt.Contains, `index "i" has the collation C of the key a, the storage parameter fillfactor`)
	c.Assert(planned.ExitCode, qt.Equals, 0, historyComment(planned))
	c.Assert(planned.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", historyComment(planned))
}
