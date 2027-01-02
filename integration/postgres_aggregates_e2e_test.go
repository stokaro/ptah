//go:build integration

package integration_test

import (
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// aggregateEngines are the servers with user-defined aggregates: PostgreSQL on
// the newest and the oldest line, and YugabyteDB.
var aggregateEngines = []struct {
	name   string
	engine dbtarget.Engine
}{
	{"postgres", dbtarget.PostgreSQL}, {"postgres 13", dbtarget.PostgreSQL13}, {"yugabytedb", dbtarget.YugabyteDB},
}

// aggregatesHeld reads each aggregate of the schema public back from
// pg_aggregate, with the options the tests change.
func aggregatesHeld(c *qt.C, database string) []string {
	c.Helper()
	db, err := sql.Open("pgx", postgresFamilyDriverURL(c, database))
	c.Assert(err, qt.IsNil)
	defer func() { c.Assert(db.Close(), qt.IsNil) }()
	return queryStrings(c, db, `SELECT p.proname || '(' || pg_get_function_arguments(p.oid) || ') ' || pg_get_function_result(p.oid) ||
		' state=' || a.aggtransfn::regproc || ' ' || a.aggtranstype::regtype || ' initial=' || COALESCE(a.agginitval, 'NULL') ||
		' final=' || a.aggfinalfn || ' moving=' || a.aggminvtransfn || ' kind=' || a.aggkind::text || ' parallel=' || p.proparallel::text ||
		' comment=' || COALESCE(obj_description(p.oid, 'pg_proc'), '')
	FROM pg_aggregate a JOIN pg_proc p ON p.oid = a.aggfnoid WHERE p.pronamespace = 'public'::regnamespace ORDER BY 1`)
}

func applyAggregates(c *qt.C, database, file string, flags ...string) string {
	c.Helper()
	applied := runPtahIn(c, append([]string{"schema", "apply", "--db-url", database, "--schema-file", file, "--auto-approve"}, flags...)...)
	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("%s%s", applied.Stdout, applied.Stderr))
	return applied.Stdout + applied.Stderr
}

const (
	squaresRead = `CREATE TABLE factor (f float8);
CREATE TABLE readings (x float8);
CREATE FUNCTION add_square(float8, float8) RETURNS float8 LANGUAGE sql STABLE AS 'SELECT $1 + $2 * $2 + (SELECT count(*) * 0 FROM factor)';
`
	squaresReaders = `CREATE FUNCTION total() RETURNS float8 LANGUAGE sql STABLE AS 'SELECT sumsq(x) FROM readings';
CREATE VIEW squares AS SELECT sumsq(x) AS s, total() AS t FROM readings;
`
)

// TestApplyPostgreSQLAggregatesE2E declares an aggregate with the function it
// calls and the function and the view that call it, the callers first in the
// document. The first apply creates them in an order the server accepts, and a
// second plans nothing. A changed option replaces the aggregate under its view,
// which the server would refuse to drop. An ordered-set and a moving aggregate
// join it, and an inspected schema applies to an empty database. Another state
// type drops the aggregate and creates it again, with the privilege it had, and
// the last document drops them all.
func TestApplyPostgreSQLAggregatesE2E(t *testing.T) {
	const (
		sum    = "CREATE AGGREGATE sumsq(float8) (SFUNC = add_square, STYPE = float8, INITCOND = '0');\n"
		others = "CREATE AGGREGATE middle(float8 ORDER BY anyelement) (SFUNC = ordered_set_transition, STYPE = internal, FINALFUNC = percentile_disc_final, FINALFUNC_EXTRA);\n" +
			"CREATE AGGREGATE moving_sum(x int) (SFUNC = int4pl, STYPE = int, SSPACE = -1, INITCOND = '0', MSFUNC = int4pl, MINVFUNC = int4mi, MSTYPE = int, MINITCOND = '0');\n"
		heldSum  = "sumsq(double precision) double precision state=add_square double precision initial=0 final=- moving=- kind=n parallel=u comment="
		heldElse = "middle(double precision ORDER BY anyelement) anyelement state=ordered_set_transition internal initial=NULL final=percentile_disc_final moving=- kind=o parallel=u comment="
		heldMove = "moving_sum(x integer) integer state=int4pl integer initial=0 final=- moving=int4mi kind=n parallel=u comment="
		synced   = "Schema is synced, no changes to be made"
	)
	for _, server := range aggregateEngines {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			database := declaredSchemaTarget(c, server.engine)

			first := writeDeclaredSchemaFile(c, "first.sql", squaresReaders+sum+squaresRead)
			applyAggregates(c, database, first)
			declaredSchemaExec(c, database, "INSERT INTO readings VALUES (2), (3); GRANT EXECUTE ON FUNCTION sumsq(float8) TO pg_monitor; REVOKE EXECUTE ON FUNCTION sumsq(float8) FROM PUBLIC;")
			c.Assert(aggregateAnswers(c, database, "SELECT s || ' ' || t FROM squares"), qt.DeepEquals, []string{"13 13"})
			c.Assert(aggregatesHeld(c, database), qt.DeepEquals, []string{heldSum})
			c.Assert(applyAggregates(c, database, first), qt.Contains, synced)

			changed := strings.Replace(sum, "'0'", "'1', PARALLEL = SAFE", 1)
			second := writeDeclaredSchemaFile(c, "second.sql", squaresReaders+changed+others+"COMMENT ON AGGREGATE sumsq(float8) IS 'squares';\n"+squaresRead)
			replaced := applyAggregates(c, database, second)
			c.Assert(replaced, qt.Contains, `CREATE OR REPLACE AGGREGATE "public"."sumsq"(float8)`)
			c.Assert(replaced, qt.Not(qt.Contains), "DROP AGGREGATE")
			c.Assert(aggregateAnswers(c, database, "SELECT s || ' ' || t FROM squares"), qt.DeepEquals, []string{"14 14"})
			c.Assert(aggregatesHeld(c, database), qt.DeepEquals, []string{heldElse, heldMove,
				"sumsq(double precision) double precision state=add_square double precision initial=1 final=- moving=- kind=n parallel=s comment=squares"})
			c.Assert(applyAggregates(c, database, second), qt.Contains, synced)

			for _, format := range []string{"sql", "hcl"} {
				inspected := runPtahIn(c, "schema", "inspect", "--db-url", database, "--format", format)
				c.Assert(inspected.ExitCode, qt.Equals, 0, qt.Commentf("%s", inspected.Stderr))
				copied := declaredSchemaTarget(c, server.engine)
				file := writeDeclaredSchemaFile(c, "inspected."+format, inspected.Stdout)
				applyAggregates(c, copied, file)
				c.Assert(aggregatesHeld(c, copied), qt.DeepEquals, aggregatesHeld(c, database))
				c.Assert(aggregateAnswers(c, copied, "SELECT aggtransspace::text FROM pg_aggregate WHERE aggfnoid = 'moving_sum'::regproc"), qt.DeepEquals, []string{"-1"})
				c.Assert(applyAggregates(c, copied, file), qt.Contains, synced)
			}

			retyped := writeDeclaredSchemaFile(c, "retyped.sql", "CREATE TABLE readings (x float8);\n"+
				"CREATE AGGREGATE sumsq(float8) (SFUNC = add_square, STYPE = numeric, INITCOND = '0');\n"+
				"CREATE FUNCTION add_square(numeric, float8) RETURNS numeric LANGUAGE sql IMMUTABLE AS 'SELECT $1 + ($2 * $2)::numeric';\n")
			declaredSchemaExec(c, database, "DROP VIEW squares")
			applyAggregates(c, database, retyped)
			c.Assert(aggregatesHeld(c, database), qt.DeepEquals, []string{
				"sumsq(double precision) numeric state=add_square numeric initial=0 final=- moving=- kind=n parallel=u comment="})
			c.Assert(aggregateAnswers(c, database, "SELECT has_function_privilege('pg_monitor', 'sumsq(float8)', 'EXECUTE') || ' ' || "+
				"(SELECT count(*) FROM pg_proc, aclexplode(proacl) WHERE proname = 'sumsq' AND grantee = 0)"), qt.DeepEquals, []string{"true 0"})
			c.Assert(aggregateAnswers(c, database, "SELECT pg_get_function_identity_arguments(oid) FROM pg_proc WHERE proname = 'add_square'"), qt.DeepEquals, []string{"numeric, double precision"})
			c.Assert(applyAggregates(c, database, retyped), qt.Contains, synced)

			last := writeDeclaredSchemaFile(c, "last.sql", "CREATE TABLE readings (x float8);\n")
			applyAggregates(c, database, last)
			c.Assert(aggregatesHeld(c, database), qt.HasLen, 0)
			c.Assert(aggregateAnswers(c, database, "SELECT proname::text FROM pg_proc WHERE pronamespace = 'public'::regnamespace"), qt.HasLen, 0)
			c.Assert(applyAggregates(c, database, last), qt.Contains, synced)
		})
	}
}

// aggregateAnswers runs a query of one text column.
func aggregateAnswers(c *qt.C, database, query string) []string {
	c.Helper()
	db, err := sql.Open("pgx", postgresFamilyDriverURL(c, database))
	c.Assert(err, qt.IsNil)
	defer func() { c.Assert(db.Close(), qt.IsNil) }()
	return queryStrings(c, db, query)
}

// TestApplyKeepsAFunctionAnAggregateCallsE2E leaves the state function out of
// the schema, beside the declared aggregate and beside one the selection leaves
// out. The server refuses to drop the function, so the plan keeps it and says
// why. A changed result type needs a drop too, and is refused before the first
// statement runs.
func TestApplyKeepsAFunctionAnAggregateCallsE2E(t *testing.T) {
	const (
		function  = "CREATE FUNCTION add_square(float8, float8) RETURNS float8 LANGUAGE sql IMMUTABLE AS 'SELECT $1 + $2 * $2';\n"
		finish    = "CREATE FUNCTION finish(float8) RETURNS float8 LANGUAGE sql IMMUTABLE AS 'SELECT $1';\n"
		aggregate = "CREATE AGGREGATE sumsq(float8) (SFUNC = add_square, STYPE = float8, FINALFUNC = finish);\n"
		kept      = "UNMANAGED: function public.add_square(double precision, double precision): the schema does not declare it, and it is kept because " +
			"aggregate public.sumsq(double precision) calls it"
		functions = "SELECT proname::text FROM pg_proc WHERE pronamespace = 'public'::regnamespace ORDER BY 1"
	)
	for _, server := range aggregateEngines {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			database := declaredSchemaTarget(c, server.engine)
			declaredSchemaExec(c, database, function+finish+aggregate)

			left := applyAggregates(c, database, writeDeclaredSchemaFile(c, "left.sql", finish+aggregate))
			excluded := applyAggregates(c, database, writeDeclaredSchemaFile(c, "excluded.sql", finish), "--exclude", "*[type=aggregate]")
			refused := runPtahIn(c, "schema", "apply", "--db-url", database, "--auto-approve", "--schema-file",
				writeDeclaredSchemaFile(c, "refused.sql", "CREATE TABLE never (id int);\n"+function+aggregate+
					"CREATE FUNCTION finish(float8) RETURNS text LANGUAGE sql IMMUTABLE AS 'SELECT $1::text';\n"))

			c.Assert(left, qt.Contains, kept)
			c.Assert(left, qt.Contains, "Schema is synced, no changes to be made")
			c.Assert(excluded, qt.Contains, kept)
			c.Assert(excluded, qt.Contains, "Schema is synced, no changes to be made")
			c.Assert(refused.ExitCode, qt.Not(qt.Equals), 0)
			c.Assert(refused.Stderr, qt.Contains, "a changed return type of function public.finish needs a drop, and the server refuses it because aggregate public.sumsq(double precision) calls the function")
			c.Assert(aggregateAnswers(c, database, functions), qt.DeepEquals, []string{"add_square", "finish", "sumsq"})
			c.Assert(aggregateAnswers(c, database, "SELECT count(*)::text FROM pg_class WHERE relname = 'never'"), qt.DeepEquals, []string{"0"})
		})
	}
}

// TestApplyPostgreSQLAggregateOrderE2E creates and drops aggregates that depend on
// more than a function of a table: a state function that calls another aggregate,
// one that reads a view, and a table default that calls an aggregate through a
// function. The server refuses each statement that comes too early.
func TestApplyPostgreSQLAggregateOrderE2E(t *testing.T) {
	const (
		tables  = "CREATE TABLE readings (x float8);\n"
		objects = "CREATE AGGREGATE b_outer(float8) (SFUNC = step, STYPE = float8);\n" +
			"CREATE FUNCTION step(float8, float8) RETURNS float8 LANGUAGE sql STABLE AS 'SELECT $1 + $2 * (SELECT a_inner(x) FROM readings)';\n" +
			"CREATE AGGREGATE a_inner(\"My X\" float8) (SFUNC = add, STYPE = float8);\n" +
			"CREATE FUNCTION add(float8, float8) RETURNS float8 LANGUAGE sql STABLE AS 'SELECT $1 + $2 * (SELECT count(*) FROM all_readings)';\n" +
			"CREATE VIEW all_readings AS SELECT x FROM readings;\n" +
			"CREATE VIEW a_reader AS SELECT b_outer(x) AS s FROM readings;\n"
		defaulted = "CREATE FUNCTION biggest() RETURNS float8 LANGUAGE sql STABLE AS 'SELECT top(x) FROM readings';\n" +
			"CREATE AGGREGATE top(IN x float8) (SFUNC = float8larger, STYPE = float8);\n" +
			"CREATE TABLE peaks (x float8 DEFAULT biggest());\n"
		names = "SELECT proname::text FROM pg_proc WHERE pronamespace = 'public'::regnamespace ORDER BY 1"
	)
	for _, server := range aggregateEngines {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			database := declaredSchemaTarget(c, server.engine)
			whole := writeDeclaredSchemaFile(c, "whole.sql", tables+objects+defaulted)

			applyAggregates(c, database, whole)

			c.Assert(aggregateAnswers(c, database, names), qt.DeepEquals, []string{"a_inner", "add", "b_outer", "biggest", "step", "top"})
			c.Assert(applyAggregates(c, database, whole), qt.Contains, "Schema is synced, no changes to be made")

			inspected := runPtahIn(c, "schema", "inspect", "--db-url", database, "--format", "hcl")
			c.Assert(inspected.ExitCode, qt.Equals, 0, qt.Commentf("%s", inspected.Stderr))
			c.Assert(inspected.Stdout, qt.Contains, `arg "My X" {`)
			copied := declaredSchemaTarget(c, server.engine)
			applyAggregates(c, copied, writeDeclaredSchemaFile(c, "inspected.hcl", inspected.Stdout))
			c.Assert(aggregatesHeld(c, copied), qt.DeepEquals, aggregatesHeld(c, database))

			applyAggregates(c, database, writeDeclaredSchemaFile(c, "tables.sql", tables))
			c.Assert(aggregateAnswers(c, database, names), qt.HasLen, 0)
		})
	}
}

// TestMigrateAPostgreSQLAggregateInUseE2E runs generated migrations both ways
// over what the server holds an aggregate for: a function whose body it parsed
// when it was created, an argument name, and a function of the same name.
func TestMigrateAPostgreSQLAggregateInUseE2E(t *testing.T) {
	const (
		table  = "CREATE TABLE readings (x float8);\n"
		total  = "CREATE AGGREGATE total(float8) (SFUNC = float8pl, STYPE = float8);\n"
		holder = "CREATE FUNCTION a_total() RETURNS float8 LANGUAGE sql BEGIN ATOMIC SELECT total(x) FROM readings; END;\n"
		reader = "CREATE VIEW sums AS SELECT total(x) AS s FROM readings;\n"
		kinds  = "SELECT proname || ' ' || prokind::text || ' ' || pg_get_function_identity_arguments(oid) FROM pg_proc WHERE pronamespace = 'public'::regnamespace ORDER BY 1"
	)
	for _, test := range []struct {
		name, held, declared string
		up, down             []string
	}{
		{name: "dropped with its caller", held: table + total + holder, declared: table, up: make([]string, 0), down: []string{"a_total f ", "total a double precision"}},
		{name: "an argument gains a name, which the server takes away from no argument", held: table + total + reader, declared: table + "CREATE AGGREGATE total(x float8) (SFUNC = float8pl, STYPE = float8);\n" + reader,
			up: []string{"total a x double precision"}, down: []string{"total a x double precision"}},
		{name: "created again beside a view that leaves and a new one", held: table + total + reader,
			declared: table + "CREATE AGGREGATE total(float8) (SFUNC = float8pl, STYPE = float8, FINALFUNC = abs);\n" +
				"CREATE VIEW other_sums AS SELECT total(x) AS s FROM readings;\n",
			up: []string{"total a double precision"}, down: []string{"total a double precision"}},
		{name: "a function takes its place", held: table + total, declared: table + "CREATE FUNCTION total(float8) RETURNS float8 LANGUAGE sql AS 'SELECT $1';\n",
			up: []string{"total f double precision"}, down: []string{"total a double precision"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := declaredSchemaTarget(c, dbtarget.PostgreSQL)
			declaredSchemaExec(c, database, test.held)
			migrations := c.TempDir()
			run := func(args ...string) {
				result := runPtahIn(c, args...)
				c.Assert(result.ExitCode, qt.Equals, 0, qt.Commentf("%s%s", result.Stdout, result.Stderr))
			}

			run("migrations", "generate", "--db-url", database, "--schema-file", writeDeclaredSchemaFile(c, "schema.sql", test.declared), "--migrations-dir", migrations, "--name", "change")
			run("migrations", "up", "--db-url", database, "--migrations-dir", migrations, "--allow-destructive")
			c.Assert(aggregateAnswers(c, database, kinds), qt.DeepEquals, test.up)
			run("migrations", "down", "--db-url", database, "--migrations-dir", migrations, "--target", "0", "--confirm")
			c.Assert(aggregateAnswers(c, database, kinds), qt.DeepEquals, test.down)
		})
	}
}

// TestMigrateAPostgreSQLAggregateChangedInPlaceE2E runs generated migrations both
// ways where an aggregate changes in place and its state function reads a table of
// the same plan. The server checks the body of the function when it creates it, so
// the table comes first and the aggregate last.
func TestMigrateAPostgreSQLAggregateChangedInPlaceE2E(t *testing.T) {
	const (
		held   = "CREATE FUNCTION add(float8, float8) RETURNS float8 LANGUAGE sql STABLE AS 'SELECT $1 + $2';\nCREATE AGGREGATE total(float8) (SFUNC = add, STYPE = float8);\n"
		factor = "CREATE TABLE factor (f float8);\n"
		reads  = " RETURNS float8 LANGUAGE sql STABLE AS 'SELECT $1 + $2 * (SELECT max(f) FROM factor)';\n"
		state  = "SELECT aggtransfn::text || ' ' || coalesce(agginitval, '-') || ' ' || coalesce(obj_description(aggfnoid, 'pg_proc'), '-') || ' ' || " +
			"(SELECT count(*) FROM pg_class WHERE relname = 'factor') FROM pg_aggregate WHERE aggfnoid = 'total(float8)'::regprocedure"
	)
	for _, server := range aggregateEngines {
		for _, test := range []struct{ name, declared, up string }{
			{"another state function", factor + "CREATE FUNCTION scaled(float8, float8)" + reads + "CREATE AGGREGATE total(float8) (SFUNC = scaled, STYPE = float8);\n", "scaled - - 1"},
			{"another option beside another body", factor + "CREATE FUNCTION add(float8, float8)" + reads + "CREATE AGGREGATE total(float8) (SFUNC = add, STYPE = float8, INITCOND = '1');\n", "add 1 - 1"},
			{"a comment alone beside another body", factor + "CREATE FUNCTION add(float8, float8)" + reads + "CREATE AGGREGATE total(float8) (SFUNC = add, STYPE = float8);\nCOMMENT ON AGGREGATE total(float8) IS 'sum';\n", "add - sum 1"},
		} {
			t.Run(server.name+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				database := declaredSchemaTarget(c, server.engine)
				declaredSchemaExec(c, database, held)
				migrations, schema := c.TempDir(), writeDeclaredSchemaFile(c, "schema.sql", test.declared)
				for _, step := range []struct {
					args []string
					want string
				}{
					{[]string{"generate", "--schema-file", schema, "--name", "change"}, "add - - 0"},
					{[]string{"up", "--allow-destructive"}, test.up},
					{[]string{"down", "--target", "0", "--confirm"}, "add - - 0"},
				} {
					result := runPtahIn(c, append([]string{"migrations", step.args[0], "--db-url", database, "--migrations-dir", migrations}, step.args[1:]...)...)
					c.Assert(result.ExitCode, qt.Equals, 0, qt.Commentf("%s%s", result.Stdout, result.Stderr))
					c.Assert(aggregateAnswers(c, database, state), qt.DeepEquals, []string{step.want})
				}
				c.Assert(applyAggregates(c, database, writeDeclaredSchemaFile(c, "held.sql", held)), qt.Contains, "Schema is synced, no changes to be made")
			})
		}
	}
}

// TestInspectNamesWhatAnAggregateNeedsE2E inspects an aggregate that a role may
// execute and that sorts by an operator of the user's. The document defines the
// role it grants to, and the run names the operator the document leaves out.
func TestInspectNamesWhatAnAggregateNeedsE2E(t *testing.T) {
	c := qt.New(t)
	role := fmt.Sprintf("ptah_aggregate_%d", time.Now().UnixNano())
	database := declaredSchemaTarget(c, dbtarget.PostgreSQL)
	declaredSchemaExec(c, database, "CREATE ROLE "+role+"; CREATE FUNCTION before(int, int) RETURNS bool LANGUAGE sql IMMUTABLE AS 'SELECT $1 < $2'; "+
		"CREATE OPERATOR <<< (LEFTARG = int, RIGHTARG = int, FUNCTION = before); "+
		"CREATE AGGREGATE lowest(int) (SFUNC = int4smaller, STYPE = int, SORTOP = <<<); GRANT EXECUTE ON FUNCTION lowest(int) TO "+role+";")
	defer declaredSchemaExec(c, database, "REVOKE ALL ON FUNCTION lowest(int) FROM "+role+"; DROP ROLE "+role+";")

	inspected := runPtahIn(c, "schema", "inspect", "--db-url", database, "--format", "sql")

	c.Assert(inspected.ExitCode, qt.Equals, 0, qt.Commentf("%s", inspected.Stderr))
	c.Assert(inspected.Stdout, qt.Contains, `CREATE ROLE "`+role+`"`)
	c.Assert(inspected.Stdout, qt.Contains, `GRANT EXECUTE ON FUNCTION "lowest"(integer) TO "`+role+`"`)
	c.Assert(inspected.Stderr, qt.Contains, `operator "<<<(integer, integer)" in the database is left out: Ptah does not compare this object kind`)
}

// TestApplyAggregateOnCockroachDBE2E_FailurePath declares an aggregate for
// CockroachDB, which answers CREATE AGGREGATE with `unimplemented: this
// syntax` on the newest line and the oldest. The plan is refused before the
// table beside it is created.
func TestApplyAggregateOnCockroachDBE2E_FailurePath(t *testing.T) {
	for _, server := range []struct {
		name   string
		engine dbtarget.Engine
	}{{"newest", dbtarget.CockroachDB}, {"oldest", dbtarget.CockroachDB25}} {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			database := declaredSchemaTarget(c, server.engine)
			const aggregate = "CREATE AGGREGATE total(int) (SFUNC = int4pl, STYPE = int);"
			file := writeDeclaredSchemaFile(c, "schema.sql", "CREATE TABLE never (id int);\n"+aggregate+"\n")

			refused := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", file, "--auto-approve")

			c.Assert(refused.ExitCode, qt.Not(qt.Equals), 0)
			c.Assert(refused.Stderr, qt.Contains, "AGGREGATE")
			c.Assert(aggregateAnswers(c, database, "SELECT count(*)::text FROM pg_class WHERE relname = 'never'"), qt.DeepEquals, []string{"0"})
			db, err := sql.Open("pgx", postgresFamilyDriverURL(c, database))
			c.Assert(err, qt.IsNil)
			defer func() { c.Assert(db.Close(), qt.IsNil) }()
			_, err = db.ExecContext(c.Context(), aggregate)
			c.Assert(err, qt.ErrorMatches, `(?s).*unimplemented.*`)
		})
	}
}
