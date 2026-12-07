//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// clickHouseViewStorageFixture is a scratch database holding three
// materialized views over one source: plain, stored the way Ptah creates every
// view; keyed, stored with ORDER BY c; and routed, which sends its rows to
// another table with TO. It returns the database URL and its name.
func clickHouseViewStorageFixture(c *qt.C) (url, database string) {
	c.Helper()
	url = createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.ClickHouse), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
	conn := connectDevDialect(c, url)
	c.Assert(conn.QueryRowContext(c.Context(), "SELECT currentDatabase()").Scan(&database), qt.IsNil)
	for _, statement := range []string{
		"CREATE TABLE src (id UInt64, c UInt64) ENGINE = MergeTree ORDER BY id",
		"CREATE TABLE dst (c UInt64) ENGINE = MergeTree ORDER BY c",
		"CREATE MATERIALIZED VIEW plain ENGINE = MergeTree ORDER BY tuple() AS SELECT c FROM " + database + ".src",
		"CREATE MATERIALIZED VIEW keyed ENGINE = MergeTree ORDER BY c AS SELECT c FROM " + database + ".src",
		"CREATE MATERIALIZED VIEW routed TO " + database + ".dst AS SELECT c FROM " + database + ".src",
	} {
		_, err := conn.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
	}
	return url, database
}

// A view stored any way but the one Ptah creates is not described as stored
// that way: `schema inspect --format sql` wrote `ENGINE = MergeTree ORDER BY
// tuple()` for a view sorted by c, and `schema drift` against that file
// reported no drift, so the view's real storage was lost without a word. The
// description names the stored clause, and drift reports such a view
// undecided. A view that sends its rows to a table is described with TO, so
// drift reports nothing for it (stokaro/ptah#7131).
func TestClickHouseUndescribedViewStorageIsNotReadAsPtahStorageE2E(t *testing.T) {
	c := qt.New(t)
	url, database := clickHouseViewStorageFixture(c)

	inspected := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "inspect", "--db-url", url, "--format", "sql")

	c.Assert(inspected.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s", inspected.Stderr))
	c.Assert(inspected.Stdout, qt.Contains, "-- materialized view keyed: ptah.run/clickhouse/view-storage was not captured "+
		"(the view stores its rows with ENGINE = MergeTree ORDER BY c SETTINGS index_granularity = 8192, which Ptah does not model)")
	c.Assert(inspected.Stdout, qt.Contains, "CREATE MATERIALIZED VIEW `routed` TO `dst` AS\nSELECT c FROM src\n;")
	c.Assert(inspected.Stdout, qt.Not(qt.Contains), "routed: ptah.run/clickhouse/view-storage")
	c.Assert(inspected.Stdout, qt.Not(qt.Contains), "plain: ptah.run/clickhouse/view-storage")
	schema := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(schema, []byte(inspected.Stdout), 0o600), qt.IsNil)

	drift := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "drift", "--db-url", url, "--schema-file", schema)

	c.Assert(drift.ExitCode, qt.Equals, 1, qt.Commentf("stdout:\n%s\nstderr:\n%s", drift.Stdout, drift.Stderr))
	c.Assert(drift.Stdout, qt.Contains, `- ptah.run/clickhouse/view-storage "`+database+`.keyed"`)
	c.Assert(drift.Stdout, qt.Not(qt.Contains), `"`+database+`.routed"`)
	c.Assert(drift.Stdout, qt.Not(qt.Contains), `"plain"`)
}

// inspectedWithChangedQuery inspects url as SQL and returns the description
// with the query of one view changed, written to a file. storage is the clause
// the description writes between the view's name and AS.
func inspectedWithChangedQuery(c *qt.C, url, view, storage string) string {
	c.Helper()
	inspected := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "inspect", "--db-url", url, "--format", "sql")
	c.Assert(inspected.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s", inspected.Stderr))
	head := "`" + view + "` " + storage + " AS\n"
	changed := strings.Replace(inspected.Stdout, head+"SELECT c FROM src", head+"SELECT c + 1 AS c FROM src", 1)
	c.Assert(changed, qt.Not(qt.Equals), inspected.Stdout)
	schema := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(schema, []byte(changed), 0o600), qt.IsNil)
	return schema
}

// A changed query replaces a materialized view, and a replacement creates it
// with Ptah's storage. For a view whose storage the read could not describe,
// that would change its storage silently, so the plan is refused.
func TestClickHouseUndescribedViewStorageRefusesAReplacementE2E(t *testing.T) {
	c := qt.New(t)
	url, _ := clickHouseViewStorageFixture(c)
	schema := inspectedWithChangedQuery(c, url, "keyed", "ENGINE = MergeTree ORDER BY tuple()")

	apply := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "apply", "--db-url", url, "--schema-file", schema, "--dry-run")

	c.Assert(apply.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", apply.Stdout, apply.Stderr))
	c.Assert(apply.Stderr, qt.Contains, "materialized view keyed is replaced, and its \"ptah.run/clickhouse/view-storage\" could not be read")
}

// The control: the same change to a view stored the way Ptah creates one
// plans its replacement with that storage, and leaves the other views alone.
// A view that sends its rows to a table is created again with TO and the
// same table, so its rows keep going there.
func TestClickHouseDescribedViewStoragePlansAReplacementE2E(t *testing.T) {
	tests := []struct {
		view, storage, want string
	}{
		{view: "plain", storage: "ENGINE = MergeTree ORDER BY tuple()",
			want: "CREATE MATERIALIZED VIEW `plain` ENGINE = MergeTree ORDER BY tuple() AS\nSELECT c + 1 AS c FROM src;"},
		{view: "routed", storage: "TO `dst`",
			want: "CREATE MATERIALIZED VIEW `routed` TO `dst` AS\nSELECT c + 1 AS c FROM src;"},
	}
	for _, test := range tests {
		t.Run(test.view, func(t *testing.T) {
			c := qt.New(t)
			url, _ := clickHouseViewStorageFixture(c)
			schema := inspectedWithChangedQuery(c, url, test.view, test.storage)

			apply := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "apply", "--db-url", url, "--schema-file", schema, "--dry-run")

			c.Assert(apply.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", apply.Stdout, apply.Stderr))
			c.Assert(apply.Stdout, qt.Contains, "DROP VIEW `"+test.view+"`;")
			c.Assert(apply.Stdout, qt.Contains, test.want)
			c.Assert(apply.Stdout, qt.Not(qt.Contains), "`keyed`")
		})
	}
}
