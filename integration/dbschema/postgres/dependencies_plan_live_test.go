//go:build integration

package postgres_test

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/platform/capability"
	"ptah.run/internal/dbschema/postgres"
	"ptah.run/internal/dbtarget"
)

// planNode is what EXPLAIN (ANALYZE, FORMAT JSON) reports of a plan step.
type planNode struct {
	TotalCost           float64    `json:"Total Cost"`
	Rows                float64    `json:"Actual Rows"`
	Loops               float64    `json:"Actual Loops"`
	RemovedByFilter     float64    `json:"Rows Removed by Filter"`
	RemovedByJoinFilter float64    `json:"Rows Removed by Join Filter"`
	Plans               []planNode `json:"Plans"`
}

// rowsRead is the number of rows the plan's steps handled together. It grows
// with the square of the schema where a step scans a catalog once for every
// row of another.
func (n planNode) rowsRead() float64 {
	read := (n.Rows + n.RemovedByFilter + n.RemovedByJoinFilter) * n.Loops
	for _, child := range n.Plans {
		read += child.rowsRead()
	}
	return read
}

// dependencyTables builds 300 tables, each with an enum column, a CHECK that
// calls a function and a default that draws from a sequence, and for every
// fifth one a trigger, a domain and a composite type.
const dependencyTables = `CREATE TYPE mood AS ENUM ('a', 'b');
CREATE FUNCTION positive(n int) RETURNS boolean LANGUAGE sql IMMUTABLE AS 'SELECT n > 0';
CREATE FUNCTION touch() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RETURN NEW; END';
DO $$ BEGIN FOR i IN 1..300 LOOP
	EXECUTE format('CREATE TABLE t%s (id serial PRIMARY KEY, m mood, a int CHECK (positive(a)))', i);
	IF i % 5 = 0 THEN
		EXECUTE format('CREATE TRIGGER touched BEFORE INSERT ON t%s FOR EACH ROW EXECUTE FUNCTION touch()', i);
		EXECUTE format('CREATE DOMAIN d%s AS int CHECK (positive(VALUE))', i);
		EXECUTE format('CREATE TYPE c%s AS (x d%s, y mood[])', i, i);
	END IF;
END LOOP; END $$`

// TestReadDependencies_LivePlanStaysCheap reads the dependencies of a schema
// of 300 tables and looks at the plan of the statement the read sent. Its
// estimate stays below the cost at which a server with jit on compiles a
// query, which for this one takes longer than running it, and the rows its
// steps handle stay in proportion to the catalogs: a plan that scans one
// catalog for each row of another handles millions.
func TestReadDependencies_LivePlanStaysCheap(t *testing.T) {
	for _, test := range []struct {
		name   string
		engine dbtarget.Engine
		caps   capability.Capabilities
	}{
		{name: "PostgreSQL 13", engine: dbtarget.PostgreSQL13, caps: capability.Postgres13()},
		{name: "PostgreSQL 16", engine: dbtarget.PostgreSQL16, caps: capability.Postgres16()},
		{name: "PostgreSQL", engine: dbtarget.PostgreSQL, caps: capability.Postgres18()},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
			defer cancel()
			database := newPostgresWriterLiveDatabase(c, ctx, requirePostgresWriterFamilyLiveURL(c, test.engine))
			defer database.cleanup()
			_, err := database.db.ExecContext(ctx, dependencyTables)
			c.Assert(err, qt.IsNil)
			log := &statementLog{DB: database.db}

			schema, err := postgres.NewPostgreSQLReaderWithCapabilities(log, "public", test.caps).ReadSchemaContext(ctx)

			c.Assert(err, qt.IsNil)
			mood := catalog.DependencyObject{Kind: catalog.DependencyType, Name: "mood"}
			positive := catalog.DependencyObject{Kind: catalog.DependencyFunction, Name: "positive", Arguments: "n integer"}
			c.Assert(schema.Dependencies[catalog.DependencyObject{Kind: catalog.DependencyTable, Name: "t300"}], qt.DeepEquals, []catalog.DependencyObject{
				positive, {Kind: catalog.DependencyFunction, Name: "touch"}, {Kind: catalog.DependencySequence, Name: "t300_id_seq"}, mood,
			})
			c.Assert(schema.Dependencies[catalog.DependencyObject{Kind: catalog.DependencyType, Name: "d300"}], qt.DeepEquals, []catalog.DependencyObject{positive})
			c.Assert(schema.Dependencies[catalog.DependencyObject{Kind: catalog.DependencyType, Name: "c300"}], qt.DeepEquals, []catalog.DependencyObject{
				{Kind: catalog.DependencyType, Name: "d300"}, mood,
			})

			sent := slices.IndexFunc(log.statements, func(s sentStatement) bool {
				return strings.Contains(s.text, "SELECT DISTINCT") && strings.Contains(s.text, "FROM pg_depend d")
			})
			c.Assert(sent >= 0, qt.IsTrue)
			var explained []byte
			err = database.db.QueryRowContext(ctx, "EXPLAIN (ANALYZE, FORMAT JSON) "+log.statements[sent].text, log.statements[sent].args...).Scan(&explained)
			c.Assert(err, qt.IsNil)
			var plans []struct{ Plan planNode }
			c.Assert(json.Unmarshal(explained, &plans), qt.IsNil)
			var jitAboveCost float64
			c.Assert(database.db.QueryRowContext(ctx, "SELECT boot_val::float8 FROM pg_settings WHERE name = 'jit_above_cost'").Scan(&jitAboveCost), qt.IsNil)
			c.Assert(plans, qt.HasLen, 1)
			c.Assert(plans[0].Plan.TotalCost < jitAboveCost, qt.IsTrue, qt.Commentf("estimated cost %v, jit_above_cost %v", plans[0].Plan.TotalCost, jitAboveCost))
			c.Assert(plans[0].Plan.rowsRead() < 1_000_000, qt.IsTrue, qt.Commentf("the plan handled %v rows", plans[0].Plan.rowsRead()))
		})
	}
}
