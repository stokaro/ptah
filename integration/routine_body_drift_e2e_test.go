//go:build integration

package integration_test

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// routineBodyDriftHistories hold a routine or a view whose body CockroachDB
// stores in a form of its own. Measured on v26.4.1, a body names each relation
// with the database qualified, `INSERT INTO db.public.p VALUES (1);`, a
// relation cast to REGCLASS by its OID, `nextval(2675:::REGCLASS)`, and an
// enum constant as its bytes and the type's OID, `b'@':::@100246`. The replay
// database and the target differ in each, so without the read taking them off
// `migrations drift` reports a change in each routine and view, and exits 1.
var routineBodyDriftHistories = []struct {
	name string
	up   string
}{
	{
		name: "a procedure that writes a table",
		up: `CREATE TABLE p (id int);
CREATE PROCEDURE pc() LANGUAGE plpgsql AS $$ BEGIN INSERT INTO p VALUES (1); END $$;
`,
	},
	{
		name: "a function that reads a table, used as a column default",
		up: `CREATE TABLE src (id int);
CREATE FUNCTION f() RETURNS int8 LANGUAGE sql AS $$ SELECT count(*) FROM src $$;
CREATE TABLE d (id int8 DEFAULT f());
`,
	},
	{
		name: "a view over a function that reads a table",
		up: `CREATE TABLE src (id int);
CREATE FUNCTION g() RETURNS int8 LANGUAGE sql AS $$ SELECT count(*) FROM src $$;
CREATE VIEW v AS SELECT g() AS x;
`,
	},
	{
		name: "a function that takes the next value of a sequence, used as a column default",
		up: `CREATE SEQUENCE s;
CREATE FUNCTION nx() RETURNS int8 LANGUAGE sql AS $$ SELECT nextval('s') $$;
CREATE TABLE t (id int8 DEFAULT nx());
`,
	},
	{
		name: "a view over a table",
		up: `CREATE TABLE p (id int8);
CREATE VIEW v AS SELECT id FROM p WHERE id > 0;
`,
	},
	{
		name: "a materialized view over a table",
		up: `CREATE TABLE p (id int8);
CREATE MATERIALIZED VIEW mv AS SELECT id FROM p WHERE id > 0;
`,
	},
	{
		name: "a function that casts to an enum",
		up: `CREATE TYPE mood AS ENUM ('a', 'b');
CREATE FUNCTION g1() RETURNS mood LANGUAGE sql AS $$ SELECT 'a'::mood $$;
`,
	},
	{
		name: "a view that casts to an enum",
		up: `CREATE TYPE mood AS ENUM ('a', 'b');
CREATE VIEW ve AS SELECT 'b'::mood AS m;
`,
	},
}

// TestMigrationsDriftReadsAStoredRoutineBodyE2E_HappyPath replays each history
// on the shadow database and compares it with the target that applied it:
// nothing drifted, on CockroachDB and on PostgreSQL, the control, and the
// shadow database is empty afterward (stokaro/ptah#6581, stokaro/ptah#6894).
func TestMigrationsDriftReadsAStoredRoutineBodyE2E_HappyPath(t *testing.T) {
	for _, engine := range replayCleanupEngines {
		for _, history := range routineBodyDriftHistories {
			t.Run(engine.name+"/"+history.name, func(t *testing.T) {
				c := qt.New(t)
				ctx, cancel := context.WithTimeout(c.Context(), 5*time.Minute)
				defer cancel()
				replay := newReplayCleanupHistory(c, ctx, engine.engine, history.up)

				got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: replay.dir},
					"migrations", "drift", "--db-url", replay.targetURL,
					"--migrations-dir", filepath.Join(replay.dir, "migrations"), "--shadow-db", replay.shadowURL, "--trust-replay-sql")

				c.Assert(got.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", got.Stdout, got.Stderr))
				c.Assert(got.Stdout, qt.Contains, "No drift: the database matches the schema its 1 applied migration produces.")
				c.Assert(userObjects(c, ctx, replay.shadow), qt.Equals, 0)
			})
		}
	}
}

// TestMigrationsDriftReportsAChangedRoutineBodyE2E is the control: a body
// changed on the target, to read another table and to take the next value of
// another sequence, is still drift. The statements the report proposes name
// neither database, so they run on the target rather than writing to the
// replay database or reading a relation by an OID only the replay holds.
func TestMigrationsDriftReportsAChangedRoutineBodyE2E(t *testing.T) {
	for _, engine := range replayCleanupEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			ctx, cancel := context.WithTimeout(c.Context(), 5*time.Minute)
			defer cancel()
			replay := newReplayCleanupHistory(c, ctx, engine.engine, `CREATE TABLE p (id int);
CREATE TABLE q (id int);
CREATE SEQUENCE s;
CREATE SEQUENCE s2;
CREATE FUNCTION f() RETURNS int8 LANGUAGE sql AS $$ SELECT count(*) FROM p $$;
CREATE FUNCTION nx() RETURNS int8 LANGUAGE sql AS $$ SELECT nextval('s') $$;
`)
			for _, statement := range []string{
				"CREATE OR REPLACE FUNCTION f() RETURNS int8 LANGUAGE sql AS $$ SELECT count(*) FROM q $$",
				"CREATE OR REPLACE FUNCTION nx() RETURNS int8 LANGUAGE sql AS $$ SELECT nextval('s2') $$",
			} {
				_, err := replay.target.ExecContext(ctx, statement)
				c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
			}

			got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: replay.dir},
				"migrations", "drift", "--db-url", replay.targetURL,
				"--migrations-dir", filepath.Join(replay.dir, "migrations"), "--shadow-db", replay.shadowURL, "--trust-replay-sql")

			c.Assert(got.ExitCode, qt.Equals, 1, qt.Commentf("stdout:\n%s\nstderr:\n%s", got.Stdout, got.Stderr))
			c.Assert(got.Stdout, qt.Contains, "function mismatch f: body")
			c.Assert(got.Stdout, qt.Contains, "function mismatch nx: body")
			c.Assert(got.Stdout, qt.Not(qt.Contains), databaseNameOf(c, replay.shadowURL))
			c.Assert(got.Stdout, qt.Not(qt.Contains), databaseNameOf(c, replay.targetURL))
			c.Assert(userObjects(c, ctx, replay.shadow), qt.Equals, 0)
		})
	}
}

// TestSchemaApplySettlesAStoredRoutineBodyE2E applies a schema file whose
// functions read a table, take the next value of a sequence and cast to an
// enum, with views over the table, and plans once more: the plan is empty.
// The comparison asks the server how it stores each declared body and reads
// that answer as the catalog read reads the held body; read two ways, the two
// sides differ in the database qualifier and in the OIDs, and every plan
// replaces each function and view. The cast to text in v2 is a body only the
// server's spelling settles: CockroachDB stores it as `::STRING`.
func TestSchemaApplySettlesAStoredRoutineBodyE2E(t *testing.T) {
	for _, engine := range replayCleanupEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			target := declaredSchemaTarget(c, engine.engine)
			file := writeDeclaredSchemaFile(c, "schema.sql", `CREATE SEQUENCE s;
CREATE TYPE mood AS ENUM ('a', 'b');
CREATE TABLE src (id int8 PRIMARY KEY);
CREATE FUNCTION f() RETURNS int8 LANGUAGE sql AS $$ SELECT count(*) FROM src $$;
CREATE FUNCTION nx() RETURNS int8 LANGUAGE sql AS $$ SELECT nextval('s') $$;
CREATE FUNCTION g1() RETURNS mood LANGUAGE sql AS $$ SELECT 'a'::mood $$;
CREATE VIEW v AS SELECT id FROM src WHERE id > 0;
CREATE VIEW v2 AS SELECT id::text AS s FROM src;
`)

			applied := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", file, "--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
			settled := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", file, "--dry-run")
			c.Assert(settled.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", settled.Stdout, settled.Stderr))
			c.Assert(settled.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n")
		})
	}
}
