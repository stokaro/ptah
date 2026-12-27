//go:build integration

package integration_test

import (
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// aggregateChangesTables is the hypertable every test below reads.
const aggregateChangesTables = `schema "public" {
}

extension "timescaledb" {
  schema = schema.public
}

table "readings" {
  schema = schema.public
  column "time" {
    type = timestamptz
    null = false
  }
  column "t" {
    type = numeric
    null = true
  }
}

hypertable "readings" {
  schema = schema.public
  column = "time"
}
`

// aggregateBlock declares one continuous aggregate; option is a further
// attribute, or empty.
func aggregateBlock(name, body, option string) string {
	return fmt.Sprintf("\ncontinuous_aggregate %q {\n  schema = schema.public\n  as     = %q\n  %s\n}\n", name, body, option)
}

const (
	hourlyBody = "SELECT time_bucket('1 hour', time) AS bucket, avg(t) AS t FROM readings GROUP BY 1"
	dailyBody  = "SELECT time_bucket('1 day', bucket) AS day, avg(t) AS t FROM %s GROUP BY 1"
)

// aggregateTarget is a scratch TimescaleDB database and a directory for its
// schema file and migrations.
type aggregateTarget struct {
	url, dir string
	db       *sql.DB
}

func newAggregateTarget(c *qt.C) aggregateTarget {
	c.Helper()
	target := aggregateTarget{url: postgresScratchURLOn(c, dbtarget.TimescaleDB, "ptah_ts_aggregates"), dir: c.TempDir()}
	db, err := sql.Open("pgx", target.url)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(db.Close(), qt.IsNil) })
	target.db = db
	_, err = db.ExecContext(c.Context(), "CREATE EXTENSION IF NOT EXISTS timescaledb")
	c.Assert(err, qt.IsNil)
	return target
}

func (t aggregateTarget) schemaFile(c *qt.C, aggregates string) string {
	c.Helper()
	path := filepath.Join(t.dir, "schema.hcl")
	c.Assert(os.WriteFile(path, []byte(aggregateChangesTables+aggregates), 0o600), qt.IsNil)
	return path
}

// apply applies aggregates and returns what the binary printed.
func (t aggregateTarget) apply(c *qt.C, aggregates string) clirun.Result {
	c.Helper()
	return clirun.Run(c, clirun.Ptah, clirun.Options{Dir: t.dir}, "schema", "apply", "--db-url", t.url, "--schema-file", t.schemaFile(c, aggregates), "--auto-approve")
}

// aggregates reads back each aggregate with its option.
func (t aggregateTarget) aggregates(c *qt.C) []string {
	c.Helper()
	return queryStrings(c, t.db, "SELECT view_name || ' ' || materialized_only FROM timescaledb_information.continuous_aggregates ORDER BY 1")
}

// TestTimescaleAggregateOptionKeepsItsDataE2E changes materialized_only alone
// on an aggregate that has been refreshed and whose raw rows are gone, as a
// retention policy leaves them. The migration and its rollback set the option
// in place, and the aggregate keeps the data, which no refresh could restore.
func TestTimescaleAggregateOptionKeepsItsDataE2E(t *testing.T) {
	c := qt.New(t)
	target := newAggregateTarget(c)
	created := target.apply(c, aggregateBlock("hourly", hourlyBody, "materialized_only = true"))
	c.Assert(created.ExitCode, qt.Equals, 0, qt.Commentf("%s\n%s", created.Stdout, created.Stderr))
	for _, statement := range []string{
		"INSERT INTO readings SELECT TIMESTAMPTZ '2026-01-01' + n * INTERVAL '10 minutes', n FROM generate_series(1, 100) n",
		"CALL refresh_continuous_aggregate('hourly', NULL, NULL)",
		"SELECT drop_chunks('readings', TIMESTAMPTZ '2026-02-01')",
	} {
		_, err := target.db.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
	}
	history := func() []string { return queryStrings(c, target.db, "SELECT count(*)::text FROM hourly") }
	before := history()
	c.Assert(before, qt.Not(qt.DeepEquals), []string{"0"})
	migrations := filepath.Join(target.dir, "migrations")
	run := func(args ...string) {
		c.Helper()
		got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: target.dir}, args...)
		c.Assert(got.ExitCode, qt.Equals, 0, qt.Commentf("%v\n%s\n%s", args, got.Stdout, got.Stderr))
	}

	run("migrations", "generate", "--db-url", target.url, "--migrations-dir", migrations, "--name", "option",
		"--schema-file", target.schemaFile(c, aggregateBlock("hourly", hourlyBody, "materialized_only = false")))
	run("migrations", "up", "--db-url", target.url, "--migrations-dir", migrations)
	changed, kept := target.aggregates(c), history()
	run("migrations", "down", "--db-url", target.url, "--migrations-dir", migrations, "--target", "0", "--confirm")

	c.Assert(changed, qt.DeepEquals, []string{"hourly false"})
	c.Assert(kept, qt.DeepEquals, before)
	c.Assert(target.aggregates(c), qt.DeepEquals, []string{"hourly true"})
	c.Assert(history(), qt.DeepEquals, before)
}

// TestTimescaleAggregatesThatReadEachOtherE2E creates a daily rollup over an
// hourly aggregate and drops both, with names that sort against the order the
// server needs each time. Replacing the one the other reads is refused with
// the reader's name before the server is asked, and the server is left as it
// was.
func TestTimescaleAggregatesThatReadEachOtherE2E(t *testing.T) {
	c := qt.New(t)
	target := newAggregateTarget(c)

	created := target.apply(c, aggregateBlock("z_hourly", hourlyBody, "")+aggregateBlock("a_daily", fmt.Sprintf(dailyBody, "z_hourly"), ""))
	c.Assert(created.ExitCode, qt.Equals, 0, qt.Commentf("%s\n%s", created.Stdout, created.Stderr))
	c.Assert(target.aggregates(c), qt.HasLen, 2)

	coarser := "SELECT time_bucket('2 hours', time) AS bucket, avg(t) AS t FROM readings GROUP BY 1"
	refused := target.apply(c, aggregateBlock("z_hourly", coarser, "")+aggregateBlock("a_daily", fmt.Sprintf(dailyBody, "z_hourly"), ""))
	c.Assert(refused.ExitCode, qt.Not(qt.Equals), 0)
	c.Assert(refused.Stderr, qt.Contains, "continuous aggregate public.a_daily reads it")
	c.Assert(target.aggregates(c), qt.HasLen, 2)

	dropped := target.apply(c, "")
	c.Assert(dropped.ExitCode, qt.Equals, 0, qt.Commentf("%s\n%s", dropped.Stdout, dropped.Stderr))
	c.Assert(target.aggregates(c), qt.HasLen, 0)

	reversed := target.apply(c, aggregateBlock("a_hourly", hourlyBody, "")+aggregateBlock("z_daily", fmt.Sprintf(dailyBody, "a_hourly"), ""))
	c.Assert(reversed.ExitCode, qt.Equals, 0, qt.Commentf("%s\n%s", reversed.Stdout, reversed.Stderr))
	dropped = target.apply(c, "")
	c.Assert(dropped.ExitCode, qt.Equals, 0, qt.Commentf("%s\n%s", dropped.Stdout, dropped.Stderr))
	c.Assert(target.aggregates(c), qt.HasLen, 0)
}

// devicesTable is an ordinary table an aggregate can join.
const devicesTable = `
table "devices" {
  schema = schema.public
  column "id" {
    type = int
    null = false
  }
  column "name" {
    type = text
    null = true
  }
  primary_key {
    columns = [column.id]
  }
}
`

// TestTimescaleAggregateThatReadsAnotherInAJoinE2E stands a daily rollup on an
// hourly aggregate that its query names behind a parenthesis: in a join, which
// the server stores in parentheses, and in a LATERAL subquery, where the
// catalog names the hypertable alone. A replacement of the hourly one is
// refused with the name of the rollup, and a plan that drops both drops the
// rollup first, whichever name sorts first.
func TestTimescaleAggregateThatReadsAnotherInAJoinE2E(t *testing.T) {
	const device = "SELECT time_bucket('%s', time) AS bucket, 1 AS device, avg(t) AS t FROM readings GROUP BY 1"
	const joined = "SELECT time_bucket('1 day', h.bucket) AS day, d.name, avg(h.t) AS t FROM %s h JOIN devices d ON d.id = h.device GROUP BY 1, 2"
	const lateral = "SELECT time_bucket('1 day', r.time) AS day, avg(q.t) AS t FROM readings r JOIN LATERAL (SELECT max(h.t) AS t FROM %s h) q ON true GROUP BY 1"
	for _, test := range []struct{ name, hourly, daily, body string }{
		{name: "a join, the hourly one first", hourly: "a_hourly", daily: "z_daily", body: joined},
		{name: "a join, the daily one first", hourly: "z_hourly", daily: "a_daily", body: joined},
		{name: "a subquery, the hourly one first", hourly: "a_hourly", daily: "z_daily", body: lateral},
		{name: "a subquery, the daily one first", hourly: "z_hourly", daily: "a_daily", body: lateral},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			target := newAggregateTarget(c)
			daily := aggregateBlock(test.daily, fmt.Sprintf(test.body, test.hourly), "")

			created := target.apply(c, devicesTable+aggregateBlock(test.hourly, fmt.Sprintf(device, "1 hour"), "")+daily)
			c.Assert(created.ExitCode, qt.Equals, 0, qt.Commentf("%s\n%s", created.Stdout, created.Stderr))
			c.Assert(target.aggregates(c), qt.HasLen, 2)

			refused := target.apply(c, devicesTable+aggregateBlock(test.hourly, fmt.Sprintf(device, "2 hours"), "")+daily)
			c.Assert(refused.ExitCode, qt.Not(qt.Equals), 0)
			c.Assert(refused.Stderr, qt.Contains, "continuous aggregate public."+test.daily+" reads it")
			c.Assert(target.aggregates(c), qt.HasLen, 2)

			dropped := target.apply(c, devicesTable)
			c.Assert(dropped.ExitCode, qt.Equals, 0, qt.Commentf("%s\n%s", dropped.Stdout, dropped.Stderr))
			c.Assert(target.aggregates(c), qt.HasLen, 0)
		})
	}
}

// TestTimescaleAggregateNamedLikeAColumnOfAnotherE2E replaces and then drops an
// aggregate while another one, over the hypertable, has an output column of the
// same name. The name of a column holds nothing back, so the server takes both
// changes, and the other aggregate is left alone.
func TestTimescaleAggregateNamedLikeAColumnOfAnotherE2E(t *testing.T) {
	c := qt.New(t)
	target := newAggregateTarget(c)
	stats := aggregateBlock("daily_stats", "SELECT time_bucket('1 day', time) AS day, avg(t) AS temperature FROM readings GROUP BY 1", "")
	coarser := "SELECT time_bucket('2 hours', time) AS bucket, avg(t) AS t FROM readings GROUP BY 1"

	created := target.apply(c, aggregateBlock("temperature", hourlyBody, "")+stats)
	replaced := target.apply(c, aggregateBlock("temperature", coarser, "")+stats)
	dropped := target.apply(c, stats)

	c.Assert(created.ExitCode, qt.Equals, 0, qt.Commentf("%s\n%s", created.Stdout, created.Stderr))
	c.Assert(replaced.ExitCode, qt.Equals, 0, qt.Commentf("%s\n%s", replaced.Stdout, replaced.Stderr))
	c.Assert(dropped.ExitCode, qt.Equals, 0, qt.Commentf("%s\n%s", dropped.Stdout, dropped.Stderr))
	c.Assert(target.aggregates(c), qt.HasLen, 1)
}
