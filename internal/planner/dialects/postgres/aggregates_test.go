package postgres_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/convert/goschematodb"
	"ptah.run/internal/sqlschema"
	"ptah.run/migration/generator"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

// The functions, the aggregate and the readers the tests below declare in
// parts. sumsq calls sf, and total and v call sumsq.
const (
	aggregateTable    = "CREATE TABLE t (x float8);\n"
	aggregateState    = "CREATE FUNCTION sf(float8, float8) RETURNS float8 LANGUAGE sql IMMUTABLE AS 'SELECT $1+$2*$2';\n"
	aggregateSum      = "CREATE AGGREGATE sumsq(float8) (SFUNC = sf, STYPE = float8, INITCOND = '0');\n"
	aggregateFunction = "CREATE FUNCTION total() RETURNS float8 LANGUAGE sql STABLE AS 'SELECT sumsq(x) FROM t';\n"
	aggregateView     = "CREATE VIEW v AS SELECT sumsq(x) AS s FROM t;\n"
	// The server records what a body it parses at creation calls.
	aggregateHolder = "CREATE FUNCTION a_total() RETURNS float8 LANGUAGE sql BEGIN ATOMIC SELECT sumsq(x) FROM t; END;\n"
)

func aggregateSchema(c *qt.C, text string) *schemamodel.Database {
	c.Helper()
	source, _, err := sqlschema.ReadWith(c.Context(), []byte(text), "postgres", nil, sqlschema.Options{Owners: builtintest.Runtime().SQL()})
	c.Assert(err, qt.IsNil)
	return &source
}

// aggregatePlan compares a declared document with a held one and returns the
// first line of each planned statement, both ways, and what stays unmanaged.
func aggregatePlan(c *qt.C, held, declared string) (up, down, unmanaged []string, err error) {
	c.Helper()
	runtime := builtintest.Runtime()
	desired := aggregateSchema(c, declared)
	current, err := goschematodb.ToDBSchema(c.Context(), aggregateSchema(c, held), "postgres", runtime)
	c.Assert(err, qt.IsNil)
	diff, err := schemadiff.CompareWithDialect(c.Context(), desired, current, "postgres", runtime)
	c.Assert(err, qt.IsNil)
	for _, object := range diff.UnmanagedFeatures {
		unmanaged = append(unmanaged, object.Note())
	}
	statements, err := planner.GenerateSchemaDiffSQLStatements(c.Context(), runtime, diff, "postgres")
	if err != nil {
		return nil, nil, unmanaged, err
	}
	// One node of a rollback drops the aggregate and creates it again, and only
	// its first statement is kept.
	plan, err := generator.PlanBidirectionalSchemaDiff(c.Context(), generator.BidirectionalSchemaPlanOptions{
		Runtime: runtime, Diff: diff, DesiredSchema: desired, CurrentSchema: current, Dialect: "postgres",
	})
	c.Assert(err, qt.IsNil)
	for _, node := range plan.Reverse.Nodes {
		sql, err := builtin.RenderSQL("postgres", node)
		c.Assert(err, qt.IsNil)
		down = append(down, heads([]string{sql})...)
	}
	return heads(statements), down, unmanaged, nil
}

// heads are the first code line of each statement, without the semicolon that
// ends it.
func heads(statements []string) []string {
	var result []string
	for _, statement := range statements {
		for line := range strings.Lines(statement) {
			if line = strings.TrimSpace(line); line != "" && !strings.HasPrefix(line, "--") {
				result = append(result, strings.TrimSuffix(line, ";"))
				break
			}
		}
	}
	return result
}

// The state function is created before the aggregate and the aggregate before
// what calls it, whatever order the document has, and the drops run the other
// way round.
func TestPlan_Aggregates(t *testing.T) {
	const (
		createState    = `CREATE FUNCTION "sf"(float8, float8) RETURNS float8 AS $$`
		createSum      = `CREATE AGGREGATE "sumsq"(float8) (`
		createFunction = `CREATE FUNCTION "total"() RETURNS float8 AS $$`
		createView     = `CREATE VIEW "v" AS`
		dropState      = `DROP FUNCTION IF EXISTS "sf"(float8, float8)`
		replaceState   = `CREATE OR REPLACE FUNCTION "sf"(float8, float8) RETURNS float8 AS $$`
		replaceSum     = `CREATE OR REPLACE AGGREGATE "sumsq"(float8) (`
		dropSum        = `DROP AGGREGATE IF EXISTS "sumsq"(float8)`
		recreateSum    = `DROP AGGREGATE "sumsq"(float8)`
		grantSum       = `GRANT EXECUTE ON FUNCTION "sumsq"(double precision) TO PUBLIC`
	)
	everything := aggregateTable + aggregateState + aggregateSum + aggregateFunction + aggregateView
	for _, test := range []struct {
		name, held, declared string
		up, down, unmanaged  []string
	}{
		{name: "no change", held: everything, declared: everything},
		{
			name: "created with what it calls and what calls it", held: aggregateTable, declared: everything,
			up:   []string{createState, createSum, createFunction, createView},
			down: []string{`DROP VIEW IF EXISTS "v" CASCADE`, dropSum, dropState, `DROP FUNCTION IF EXISTS "total"()`},
		},
		{
			name: "dropped with what it calls and what calls it", held: everything, declared: aggregateTable,
			up:   []string{`DROP VIEW IF EXISTS "v" CASCADE`, dropSum, dropState, `DROP FUNCTION IF EXISTS "total"`},
			down: []string{createState, createSum, createFunction, createView},
		},
		{
			name: "dropped after a function that holds it and before the function it calls", held: aggregateTable + aggregateState + aggregateSum + aggregateHolder, declared: aggregateTable,
			up:   []string{`DROP FUNCTION IF EXISTS "a_total"`, dropSum, dropState},
			down: []string{createState, createSum, `CREATE FUNCTION "a_total"() RETURNS float8 LANGUAGE sql VOLATILE BEGIN ATOMIC SELECT sumsq(x) FROM t; END`},
		},
		{
			name: "a state function that calls another new aggregate", held: aggregateTable,
			declared: aggregateTable + "CREATE AGGREGATE outer_sum(float8) (SFUNC = step, STYPE = float8);\n" +
				"CREATE FUNCTION step(float8, float8) RETURNS float8 LANGUAGE sql STABLE AS 'SELECT $1 + $2 * (SELECT sumsq(x) FROM t)';\n" +
				aggregateSum + aggregateState + "CREATE VIEW v AS SELECT outer_sum(x) AS s FROM t;",
			up: []string{createState, createSum, `CREATE FUNCTION "step"(float8, float8) RETURNS float8 AS $$`, `CREATE AGGREGATE "outer_sum"(float8) (`, createView},
			down: []string{`DROP VIEW IF EXISTS "v" CASCADE`, `DROP AGGREGATE IF EXISTS "outer_sum"(float8)`, dropSum,
				dropState, `DROP FUNCTION IF EXISTS "step"(float8, float8)`},
		},
		{
			name: "a state function that reads a view", held: aggregateTable,
			declared: aggregateTable + "CREATE VIEW factors AS SELECT x FROM t;\nCREATE VIEW a_reader AS SELECT sumsq(x) AS s FROM t;\n" +
				"CREATE FUNCTION sf(float8, float8) RETURNS float8 LANGUAGE sql STABLE AS 'SELECT $1 + $2 * (SELECT max(x) FROM factors)';\n" + aggregateSum,
			up:   []string{`CREATE VIEW "factors" AS`, createState, createSum, `CREATE VIEW "a_reader" AS`},
			down: []string{`DROP VIEW IF EXISTS "a_reader" CASCADE`, `DROP VIEW IF EXISTS "factors" CASCADE`, dropSum, dropState},
		},
		{
			name: "a table whose default calls a function that calls it", held: aggregateTable,
			declared: aggregateTable + "CREATE TABLE d (x float8 DEFAULT total());\n" + aggregateFunction + aggregateSum + aggregateState,
			up:       []string{createState, createSum, createFunction, `CREATE TABLE "d" (`},
			down:     []string{dropSum, `DROP TABLE IF EXISTS "d" CASCADE`, dropState, `DROP FUNCTION IF EXISTS "total"()`},
		},
		{
			name: "a function in place of an aggregate of its name", held: aggregateSum + aggregateState,
			declared: aggregateState + "CREATE FUNCTION sumsq(float8) RETURNS float8 LANGUAGE sql AS 'SELECT $1';",
			up:       []string{dropSum, `CREATE FUNCTION "sumsq"(float8) RETURNS float8 AS $$`},
			down:     []string{`DROP FUNCTION IF EXISTS "sumsq"(float8)`, createSum},
		},
		{
			name: "an argument that gains a name, which the rollback leaves", held: aggregateState + aggregateSum,
			declared: aggregateState + "CREATE AGGREGATE sumsq(x float8) (SFUNC = sf, STYPE = float8, INITCOND = '0');",
			up:       []string{`CREATE OR REPLACE AGGREGATE "sumsq"(x float8) (`},
			down:     []string{`CREATE OR REPLACE AGGREGATE "sumsq"(x float8) (`},
		},
		{
			name: "another option of an aggregate whose argument name the document leaves out", held: aggregateState + "CREATE AGGREGATE sumsq(x float8) (SFUNC = sf, STYPE = float8);",
			declared: aggregateState + "CREATE AGGREGATE sumsq(IN float8) (SFUNC = sf, STYPE = float8, INITCOND = '1');",
			up:       []string{`CREATE OR REPLACE AGGREGATE "sumsq"(x float8) (`},
			down:     []string{`CREATE OR REPLACE AGGREGATE "sumsq"(x float8) (`},
		},
		{
			name: "another state function, which reads a table the plan creates", held: aggregateState + aggregateSum,
			declared: "CREATE TABLE factor (f float8);\nCREATE FUNCTION scaled(float8, float8) RETURNS float8 LANGUAGE sql STABLE AS 'SELECT $1 + $2 * (SELECT max(f) FROM factor)';\n" +
				"CREATE AGGREGATE sumsq(float8) (SFUNC = scaled, STYPE = float8, INITCOND = '0');",
			up:   []string{`CREATE TABLE "factor" (`, `CREATE FUNCTION "scaled"(float8, float8) RETURNS float8 AS $$`, replaceSum, dropState},
			down: []string{createState, replaceSum, `DROP TABLE IF EXISTS "factor" CASCADE`, `DROP FUNCTION IF EXISTS "scaled"(float8, float8)`},
		},
		{
			name: "a comment beside a state function that starts to read a table the plan creates", held: aggregateState + aggregateSum,
			declared: "CREATE TABLE factor (f float8);\nCREATE FUNCTION sf(float8, float8) RETURNS float8 LANGUAGE sql STABLE AS 'SELECT $1 + $2 * (SELECT max(f) FROM factor)';\n" +
				aggregateSum + "COMMENT ON AGGREGATE sumsq(float8) IS 'scaled';",
			up:   []string{`CREATE TABLE "factor" (`, replaceState, `COMMENT ON AGGREGATE "sumsq"(float8) IS 'scaled'`},
			down: []string{replaceState, `COMMENT ON AGGREGATE "sumsq"(float8) IS NULL`, `DROP TABLE IF EXISTS "factor" CASCADE`},
		},
		{
			name: "a state function that reads a table the plan creates",
			declared: "CREATE TABLE factor (f float8);\n" + aggregateTable +
				"CREATE FUNCTION sf(float8, float8) RETURNS float8 LANGUAGE sql STABLE AS 'SELECT $1 + $2 * (SELECT max(f) FROM factor)';\n" + aggregateSum + aggregateView,
			up:   []string{`CREATE TABLE "factor" (`, `CREATE TABLE "t" (`, createState, createSum, createView},
			down: []string{`DROP VIEW IF EXISTS "v" CASCADE`, dropSum, `DROP TABLE IF EXISTS "factor" CASCADE`, `DROP TABLE IF EXISTS "t" CASCADE`, dropState},
		},
		{
			name: "an option, changed in place", held: aggregateState + aggregateSum,
			declared: aggregateState + "CREATE AGGREGATE sumsq(float8) (SFUNC = sf, STYPE = double precision, INITCOND = '1', PARALLEL = SAFE);",
			up:       []string{`CREATE OR REPLACE AGGREGATE "sumsq"(float8) (`}, down: []string{`CREATE OR REPLACE AGGREGATE "sumsq"(float8) (`},
		},
		{
			name: "another name of an argument, which the server does not replace", held: aggregateState + "CREATE AGGREGATE sumsq(x float8) (SFUNC = sf, STYPE = float8);",
			declared: aggregateState + "CREATE AGGREGATE sumsq(y float8) (SFUNC = sf, STYPE = float8);",
			up:       []string{`DROP AGGREGATE "sumsq"(y float8)`, `CREATE AGGREGATE "sumsq"(y float8) (`, grantSum},
			down:     []string{`DROP AGGREGATE "sumsq"(x float8)`, grantSum},
		},
		{
			name: "created again beside a view that leaves and the views and functions over it",
			held: "CREATE ROLE r;" + aggregateTable + aggregateState + aggregateSum + aggregateView + aggregateHolder +
				"CREATE VIEW w AS SELECT s FROM v;\nGRANT SELECT ON v TO r;",
			declared: "CREATE ROLE r;" + aggregateTable + aggregateState + "CREATE AGGREGATE sumsq(x float8) (SFUNC = sf, STYPE = float8, INITCOND = '0', FINALFUNC = abs);\n" +
				"CREATE VIEW n AS SELECT sumsq(x) AS s FROM t;",
			up: []string{`REVOKE SELECT ON TABLE "v" FROM "r"`, `DROP VIEW IF EXISTS "w" CASCADE`, `DROP VIEW IF EXISTS "v" CASCADE`, `DROP FUNCTION IF EXISTS "a_total"`,
				`DROP AGGREGATE "sumsq"(x float8)`, `CREATE AGGREGATE "sumsq"(x float8) (`, `CREATE VIEW "n" AS`, grantSum},
			down: []string{`DROP VIEW IF EXISTS "n" CASCADE`, recreateSum,
				`CREATE FUNCTION "a_total"() RETURNS float8 LANGUAGE sql VOLATILE BEGIN ATOMIC SELECT sumsq(x) FROM t; END`, createView, `CREATE VIEW "w" AS`,
				grantSum, `GRANT SELECT ON TABLE "v" TO "r"`},
		},
		{
			name: "an argument name the document leaves out", held: aggregateState + "CREATE AGGREGATE sumsq(x float8) (SFUNC = sf, STYPE = float8);",
			declared: aggregateState + "CREATE AGGREGATE sumsq(float8) (SFUNC = sf, STYPE = float8);",
		},
		{
			name: "the comment alone", held: aggregateState + aggregateSum, declared: aggregateState + aggregateSum + "COMMENT ON AGGREGATE sumsq(float8) IS 'squares';",
			up: []string{`COMMENT ON AGGREGATE "sumsq"(float8) IS 'squares'`}, down: []string{`COMMENT ON AGGREGATE "sumsq"(float8) IS NULL`},
		},
		{
			name: "another state type, which needs another overload of the state function", held: aggregateState + aggregateSum,
			declared: "CREATE FUNCTION sf(numeric, float8) RETURNS numeric LANGUAGE sql IMMUTABLE AS 'SELECT $1';\nCREATE AGGREGATE sumsq(float8) (SFUNC = sf, STYPE = numeric);",
			up:       []string{`CREATE FUNCTION "sf"(numeric, float8) RETURNS numeric AS $$`, recreateSum, createSum, grantSum, dropState},
			down:     []string{createState, recreateSum, grantSum, `DROP FUNCTION IF EXISTS "sf"(numeric, float8)`},
		},
		{
			name: "a state function the document leaves out", held: aggregateState + aggregateSum, declared: aggregateSum,
			unmanaged: []string{"function public.sf(double precision, double precision): the schema does not declare it, and it is kept because aggregate sumsq(double precision) calls it"},
		},
		{
			name: "an aggregate and its state function moved to another function", held: aggregateState + aggregateSum,
			declared: "CREATE AGGREGATE sumsq(float8) (SFUNC = float8pl, STYPE = float8, INITCOND = '0');",
			up:       []string{`CREATE OR REPLACE AGGREGATE "sumsq"(float8) (`, dropState}, down: []string{createState, `CREATE OR REPLACE AGGREGATE "sumsq"(float8) (`},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			up, down, unmanaged, err := aggregatePlan(c, test.held, test.declared)

			c.Assert(err, qt.IsNil)
			c.Assert(up, qt.DeepEquals, test.up)
			c.Assert(down, qt.DeepEquals, test.down)
			c.Assert(unmanaged, qt.DeepEquals, test.unmanaged)
		})
	}
}

// PostgreSQL replaces no function whose result type changes and drops none an
// aggregate calls, so the plan is refused before a statement runs.
func TestPlan_ARecreatedFunctionAnAggregateCalls_FailurePath(t *testing.T) {
	c := qt.New(t)
	aggregate := "CREATE AGGREGATE a(float8) (SFUNC = float8pl, STYPE = float8, FINALFUNC = fin);"

	_, _, _, err := aggregatePlan(c, "CREATE FUNCTION fin(float8) RETURNS float8 LANGUAGE sql AS 'SELECT $1';\n"+aggregate,
		"CREATE FUNCTION fin(float8) RETURNS text LANGUAGE sql AS 'SELECT $1::text';\n"+aggregate)

	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(err, qt.ErrorMatches, `.*a changed return type of function fin needs a drop, and the server refuses it because aggregate a\(double precision\) calls the function.*`)
}

// A render puts the aggregate between the function it calls and the ones that
// call it, as a plan does.
func TestRender_AggregateOrder(t *testing.T) {
	c := qt.New(t)
	source := aggregateSchema(c, aggregateView+aggregateFunction+aggregateTable+aggregateSum+aggregateState)

	statements, err := builtin.GetOrderedCreateStatements(source, "postgres")

	c.Assert(err, qt.IsNil)
	c.Assert(heads(statements), qt.DeepEquals, []string{
		`CREATE FUNCTION "sf"(float8, float8) RETURNS float8 AS $$`, `CREATE AGGREGATE "sumsq"(float8) (`, `CREATE TABLE "t" (`,
		`CREATE FUNCTION "total"() RETURNS float8 AS $$`, `CREATE VIEW "v" AS`,
	})
}

// A schema is created before the aggregate it holds, which names nothing else
// the document declares.
func TestRender_AggregateFollowsItsSchema(t *testing.T) {
	c := qt.New(t)
	source := aggregateSchema(c, "CREATE SCHEMA app;\nCREATE AGGREGATE app.total(int) (SFUNC = int4pl, STYPE = int);")

	statements, err := builtin.GetOrderedCreateStatements(source, "postgres")

	c.Assert(err, qt.IsNil)
	c.Assert(heads(statements), qt.DeepEquals, []string{`CREATE SCHEMA IF NOT EXISTS "app"`, `CREATE AGGREGATE "app"."total"(int) (`})
}

// A view that stays calls the aggregate by its definition, so the server drops
// neither it nor the function that takes its name's place.
func TestPlan_AFunctionInPlaceOfAnAggregateAViewReads_FailurePath(t *testing.T) {
	c := qt.New(t)

	_, _, _, err := aggregatePlan(c, aggregateTable+aggregateState+aggregateSum+aggregateView,
		aggregateTable+aggregateState+aggregateView+"CREATE FUNCTION sumsq(float8) RETURNS float8 LANGUAGE sql AS 'SELECT $1';")

	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(err, qt.ErrorMatches, `.*cannot release aggregate sumsq ahead of creating function sumsq while the old object has dependent operations; make the change in two migrations.*`)
}
