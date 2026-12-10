//go:build integration

package integration_test

import (
	"fmt"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// A shadow replay runs a migration directory on a scratch database of a
// server that holds other databases. These tests replay statements that reach
// past the scratch database in ways no ENGINE clause shows, through the
// shipped binary, and read back what the other databases and the scratch ones
// hold afterwards.

// victimDatabase creates, on the server adminURL names, a database holding the
// table prod with two rows, dropped when the test ends, and returns its URL.
func victimDatabase(c *qt.C, adminURL string) string {
	c.Helper()
	victim := createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
	conn := connectDevDialect(c, victim)
	for _, statement := range []string{
		"CREATE TABLE prod (x Int32) ENGINE = MergeTree ORDER BY x",
		"INSERT INTO prod VALUES (1), (2)",
	} {
		_, err := conn.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
	}
	return victim
}

// victimRows reads the rows of the victim database's table prod.
const victimRows = "SELECT toString(count()) FROM prod"

// A query parameter is a {name:Type} placeholder the server fills in after it
// parses a statement, from the session's SET param_name or, on 26.11, from the
// statement's own SETTINGS param_name. formatQuery prints the placeholder as
// written, so neither the guard nor the server's printed reading sees which
// database the statement acts on. Measured with the guard's two refusals
// taken out: replaying the session row truncated victim.prod on 26.11 and
// dropped it on 24.10, and the statement-settings row truncated it on 26.11.
// 24.10 does not fill in a placeholder from the statement's settings and
// refuses it itself (code 456), so on that line the row pins that the replay
// refuses first. The replay refuses either half on both lines, and the other
// database keeps its rows.
func TestCheckpointShadowRefusesAQueryParameterE2E(t *testing.T) {
	halves := []struct {
		name    string
		history func(victim string) []string
		wantErr string
	}{
		{
			name: "parameters the session sets",
			history: func(victim string) []string {
				return []string{
					"CREATE TABLE local_t (x Int32) ENGINE = MergeTree ORDER BY x",
					fmt.Sprintf("SET param_d = '%s'", victim),
					"SET param_t = 'prod'",
					"TRUNCATE TABLE {d:Identifier}.{t:Identifier}",
					"DROP TABLE {d:Identifier}.{t:Identifier} SYNC",
				}
			},
			wantErr: `(?s).*clickhouse migration replay rejects query parameter SET because .*`,
		},
		{
			name: "parameters the statement's settings set",
			history: func(victim string) []string {
				return []string{
					"CREATE TABLE local_t (x Int32) ENGINE = MergeTree ORDER BY x",
					fmt.Sprintf("TRUNCATE TABLE {d:Identifier}.{t:Identifier} SETTINGS param_d = '%s', param_t = 'prod'", victim),
				}
			},
			wantErr: `(?s).*clickhouse migration replay rejects query parameter because the server fills in .*`,
		},
	}
	type row struct {
		name    string
		engine  dbtarget.Engine
		history func(victim string) []string
		wantErr string
	}
	var tests []row
	for _, half := range halves {
		tests = append(tests,
			row{name: "26.11 " + half.name, engine: dbtarget.ClickHouse, history: half.history, wantErr: half.wantErr},
			row{name: "24.10 " + half.name, engine: dbtarget.ClickHouse2410, history: half.history, wantErr: half.wantErr},
		)
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			adminURL := dbtarget.URL(c, test.engine)
			victim := victimDatabase(c, adminURL)
			shadow := createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			dir := writeStepDirectory(c, [][]string{
				{"CREATE TABLE seed (x Int32) ENGINE = MergeTree ORDER BY x"},
				test.history(databaseNameOf(c, victim)),
			})

			got := runPtahIn(c, "migrations", "checkpoint",
				"--migrations-dir", dir,
				"--shadow-db", shadow,
				"--dry-run",
			)

			c.Assert(got.ExitCode, qt.Not(qt.Equals), 0, historyComment(got))
			c.Assert(got.Stderr, qt.Matches, test.wantErr)
			c.Assert(catalogReadBack(c, victim, []string{victimRows}), qt.DeepEquals, [][]string{{"2"}})
			c.Assert(catalogReadBack(c, shadow, []string{heldTables}), qt.DeepEquals, [][]string{{}})
		})
	}
}

// inlineDiskTimeout bounds a run whose statement would make the server
// contact a disk's endpoint. Measured on 26.11, CREATE TABLE with an inline
// s3 disk at a closed port was still retrying after 190 s, with
// retry_attempts = 0 and timeouts of 200 ms; a refused run ends in seconds.
const inlineDiskTimeout = 90 * time.Second

// A table setting can define a disk in the statement, and the server contacts
// an s3 disk's endpoint while it creates the table: a replay that ran it would
// reach whatever host the migration names. The replay refuses the statement by
// the setting's name before the shadow runs it, on either line, and the target
// and the shadow hold nothing.
func TestBaselineShadowRefusesAnInlineDiskE2E(t *testing.T) {
	tests := []struct {
		name   string
		engine dbtarget.Engine
	}{
		{name: "26.11", engine: dbtarget.ClickHouse},
		{name: "24.10", engine: dbtarget.ClickHouse2410},
	}
	history := [][]string{{
		"CREATE TABLE events (id UInt64) ENGINE = MergeTree ORDER BY id SETTINGS disk = disk(type = 's3', " +
			"endpoint = 'http://127.0.0.1:1/bucket/root/', access_key_id = 'a', secret_access_key = 'b')",
	}}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			adminURL := dbtarget.URL(c, test.engine)
			target := createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			shadow := createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)

			got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir(), Timeout: inlineDiskTimeout},
				"migrations", "baseline",
				"--db-url", target,
				"--migrations-dir", writeStepDirectory(c, history),
				"--shadow-db", shadow,
			)

			c.Assert(got.ExitCode, qt.Not(qt.Equals), 0, historyComment(got))
			c.Assert(got.Stderr, qt.Matches, `(?s).*clickhouse migration replay rejects inline disk definition because .*`)
			c.Assert(catalogReadBack(c, target, []string{heldTables}), qt.DeepEquals, [][]string{{}})
			c.Assert(catalogReadBack(c, shadow, []string{heldTables}), qt.DeepEquals, [][]string{{}})
		})
	}
}

// ClickHouse reads \x5f in a string as the byte 5f, an underscore, and
// formatQuery prints it as one. The replay reads the Merge engine's pattern
// as the server does, so the two readings agree and the replay runs it, on
// either line. A reader with MySQL's escapes reads x5f and refuses the
// statement as one the server reads otherwise.
func TestCheckpointShadowReplaysAHexEscapeE2E(t *testing.T) {
	tests := []struct {
		name   string
		engine dbtarget.Engine
	}{
		{name: "26.11", engine: dbtarget.ClickHouse},
		{name: "24.10", engine: dbtarget.ClickHouse2410},
	}
	history := [][]string{
		{"CREATE TABLE fr_t (id UInt64) ENGINE = MergeTree ORDER BY id"},
		{`CREATE TABLE events (id UInt64) ENGINE = Merge(currentDatabase(), '^fr\x5ft$')`},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			shadow := createdDevDialectDatabase(c, dbtarget.URL(c, test.engine), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)

			got := runPtahIn(c, "migrations", "checkpoint",
				"--migrations-dir", writeStepDirectory(c, history),
				"--shadow-db", shadow,
				"--dry-run",
			)

			c.Assert(got.ExitCode, qt.Equals, 0, historyComment(got))
			c.Assert(catalogReadBack(c, shadow, []string{heldTables}), qt.DeepEquals, [][]string{{}})
		})
	}
}
