//go:build integration

package integration_test

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/atlascompat"
	"ptah.run/core/platform"
	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
	"ptah.run/internal/sqlident"
	"ptah.run/migration/migrationfile"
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
// taken out: the session row dropped victim.prod on both lines, and the
// statement-settings row emptied it on 26.11.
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

// A table function can read through the server to a URL, an object store or
// another server, and a replay that ran one would reach whatever the
// migration names: here a closed port on the server's own loopback. With the
// refusal taken out, the url row runs into the bound while the server retries
// the port, and the server evaluates the s3 call in the VALUES row while it
// reads the row. A SET of the dialect setting would make the
// server read the later statements in another language than the one the
// replay reads them in. The replay refuses each statement before the shadow
// runs it, on either line, and the shadow and the victim are as they were.
func TestCheckpointShadowRefusesAnExternalTableFunctionE2E(t *testing.T) {
	histories := []struct {
		name    string
		history func(victim string) []string
		wantErr string
	}{
		{
			name: "url in INSERT SELECT",
			history: func(string) []string {
				return []string{"INSERT INTO local_t SELECT * FROM url('http://127.0.0.1:9/x.csv', CSV, 's String')"}
			},
			wantErr: `(?s).*clickhouse migration replay rejects url table function because .*`,
		},
		{
			name: "remote in a plain view",
			history: func(victim string) []string {
				return []string{fmt.Sprintf("CREATE VIEW v AS SELECT toString(x) AS s FROM remote('127.0.0.1:9', '%s', 'prod')", victim)}
			},
			wantErr: `(?s).*clickhouse migration replay rejects remote table function because .*`,
		},
		{
			name: "s3 in a VALUES row",
			history: func(string) []string {
				return []string{"INSERT INTO local_t VALUES ((SELECT toString(count()) FROM s3('http://127.0.0.1:9/b/x.csv', CSV, 's String')))"}
			},
			wantErr: `(?s).*clickhouse migration replay rejects s3 table function because .*`,
		},
		{
			name:    "SET dialect",
			history: func(string) []string { return []string{"SET dialect = 'kusto'", "print x = 1"} },
			wantErr: `(?s).*clickhouse migration replay rejects SET dialect because .*`,
		},
		{
			name: "url after DESCRIBE TABLE",
			history: func(string) []string {
				return []string{"DESCRIBE TABLE url('http://127.0.0.1:9/f.csv', CSV)"}
			},
			wantErr: `(?s).*clickhouse migration replay rejects url table function because .*`,
		},
		{
			name: "remote behind EXPLAIN PIPELINE INSERT INTO FUNCTION",
			history: func(victim string) []string {
				return []string{fmt.Sprintf("EXPLAIN PIPELINE INSERT INTO FUNCTION remote('127.0.0.1:9', '%s', 'prod') SELECT 1", victim)}
			},
			wantErr: `(?s).*clickhouse migration replay rejects remote table function because .*`,
		},
		{
			name: "url in a row of an escaped format name",
			history: func(string) []string {
				return []string{"INSERT INTO local_t FORMAT `V\\x61lues` ((SELECT toString(count()) FROM url('http://127.0.0.1:9/x.csv', CSV, 's String')))"}
			},
			wantErr: `(?s).*clickhouse migration replay rejects url table function because .*`,
		},
	}
	type row struct {
		name    string
		engine  dbtarget.Engine
		history func(victim string) []string
		wantErr string
	}
	var tests []row
	for _, history := range histories {
		tests = append(tests,
			row{name: "26.11 " + history.name, engine: dbtarget.ClickHouse, history: history.history, wantErr: history.wantErr},
			row{name: "24.10 " + history.name, engine: dbtarget.ClickHouse2410, history: history.history, wantErr: history.wantErr},
		)
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			adminURL := dbtarget.URL(c, test.engine)
			victim := victimDatabase(c, adminURL)
			shadow := createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			dir := writeStepDirectory(c, [][]string{
				{"CREATE TABLE local_t (s String) ENGINE = MergeTree ORDER BY s"},
				test.history(databaseNameOf(c, victim)),
			})

			got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir(), Timeout: inlineDiskTimeout},
				"migrations", "checkpoint",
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

// A session SET of a setting whose value is SQL text changes every later
// statement of the replay, and the guard's own reads with it: with
// additional_result_filter = '0' every later SELECT of the session returns
// nothing, and a filter that calls url dials when the next statement reads.
// The replay refuses the SET before the shadow runs it, on either line, on a
// run that trusts its SQL too, and the shadow and the victim are as they were.
func TestCheckpointShadowRefusesASessionReadSettingE2E(t *testing.T) {
	histories := []struct {
		name    string
		history []string
		env     []string
	}{
		{
			name:    "a filter that empties every read",
			history: []string{"SET additional_result_filter = '0'", "INSERT INTO local_t SELECT 'a'"},
		},
		{
			name:    "a filter that empties every read on a trusted run",
			history: []string{"SET additional_result_filter = '0'", "INSERT INTO local_t SELECT 'a'"},
			env:     []string{"PTAH_TRUST_REPLAY_SQL=1"},
		},
		{
			name: "a filter that calls url",
			history: []string{
				"SET additional_result_filter = '(SELECT count() FROM url(''http://127.0.0.1:9/x.csv'', CSV, ''s String'')) >= 0'",
				"INSERT INTO local_t SELECT s FROM local_t",
			},
		},
	}
	type row struct {
		name    string
		engine  dbtarget.Engine
		history []string
		env     []string
	}
	var tests []row
	for _, history := range histories {
		tests = append(tests,
			row{name: "26.11 " + history.name, engine: dbtarget.ClickHouse, history: history.history, env: history.env},
			row{name: "24.10 " + history.name, engine: dbtarget.ClickHouse2410, history: history.history, env: history.env},
		)
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			adminURL := dbtarget.URL(c, test.engine)
			victim := victimDatabase(c, adminURL)
			shadow := createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			dir := writeStepDirectory(c, [][]string{
				{"CREATE TABLE local_t (s String) ENGINE = MergeTree ORDER BY s"},
				test.history,
			})

			got := clirun.Run(c, clirun.Ptah,
				clirun.Options{Dir: c.TempDir(), Timeout: inlineDiskTimeout, Env: append(os.Environ(), test.env...)},
				"migrations", "checkpoint",
				"--migrations-dir", dir,
				"--shadow-db", shadow,
				"--dry-run",
			)

			c.Assert(got.ExitCode, qt.Not(qt.Equals), 0, historyComment(got))
			c.Assert(got.Stderr, qt.Matches, `(?s).*clickhouse migration replay rejects additional_result_filter setting because .*`)
			c.Assert(catalogReadBack(c, victim, []string{victimRows}), qt.DeepEquals, [][]string{{"2"}})
			c.Assert(catalogReadBack(c, shadow, []string{heldTables}), qt.DeepEquals, [][]string{{}})
		})
	}
}

// On 26.11 the settings input_format and format replace the format an INSERT
// names, so the rows of FORMAT CSV or FORMAT TSV are read as Values, whose
// expressions the server evaluates: a url call in a row dials, and a control
// row (concat('ev-', toString(1+1))) is stored as ev-2. The replay refuses the
// setting in the INSERT's SETTINGS and in a session SET before the shadow runs
// either, and the shadow and the victim are as they were. 24.10 has neither
// setting (code 115), so the rows run on 26.11 only.
func TestCheckpointShadowRefusesAFormatOverrideE2E(t *testing.T) {
	tests := []struct {
		name    string
		history []string
		wantErr string
	}{
		{
			name: "an input format in an INSERT's SETTINGS",
			history: []string{"INSERT INTO local_t SETTINGS input_format = 'Values' FORMAT CSV " +
				"((SELECT toString(count()) FROM url('http://127.0.0.1:9/f.csv', CSV, 'a String')))"},
			wantErr: `(?s).*clickhouse migration replay rejects input_format setting because it replaces the format .*`,
		},
		{
			name:    "a format in an INSERT's SETTINGS, with a control row",
			history: []string{"INSERT INTO local_t SETTINGS format = 'Values' FORMAT TSV (concat('ev-', toString(1+1)))"},
			wantErr: `(?s).*clickhouse migration replay rejects format setting because it replaces the format .*`,
		},
		{
			name: "a session input format",
			history: []string{
				"SET input_format = 'Values'",
				"INSERT INTO local_t FORMAT TSV ((SELECT toString(count()) FROM url('http://127.0.0.1:9/f.csv', CSV, 'a String')))",
			},
			wantErr: `(?s).*clickhouse migration replay rejects input_format setting because it replaces the format .*`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			adminURL := dbtarget.URL(c, dbtarget.ClickHouse)
			victim := victimDatabase(c, adminURL)
			shadow := createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			dir := writeStepDirectory(c, [][]string{
				{"CREATE TABLE local_t (s String) ENGINE = MergeTree ORDER BY s"},
				test.history,
			})

			got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir(), Timeout: inlineDiskTimeout},
				"migrations", "checkpoint",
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

// A brace with no name and colon after it is no query parameter. Measured on
// both lines, the server refuses a Map literal in an expression, `{'a': 1}`,
// with a syntax error (code 62), so the replay leaves the statement to the
// server, and the run reports the server's error rather than a placeholder
// refusal.
func TestCheckpointShadowLeavesAMapLiteralToTheServerE2E(t *testing.T) {
	tests := []struct {
		name   string
		engine dbtarget.Engine
	}{
		{name: "26.11", engine: dbtarget.ClickHouse},
		{name: "24.10", engine: dbtarget.ClickHouse2410},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			shadow := createdDevDialectDatabase(c, dbtarget.URL(c, test.engine), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			dir := writeStepDirectory(c, [][]string{
				{"CREATE TABLE local_m (k UInt8, settings Map(String, UInt8)) ENGINE = MergeTree ORDER BY k"},
				{"ALTER TABLE local_m UPDATE settings = {'a': 1} WHERE k = 1"},
			})

			got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()},
				"migrations", "checkpoint",
				"--migrations-dir", dir,
				"--shadow-db", shadow,
				"--dry-run",
			)

			c.Assert(got.ExitCode, qt.Not(qt.Equals), 0, historyComment(got))
			c.Assert(got.Stderr, qt.Matches, `(?s).*code: 62, message: Syntax error.*`)
			c.Assert(got.Stderr, qt.Not(qt.Matches), `(?s).*rejects query parameter.*`)
		})
	}
}

// An object of another database on the server reaches what it reaches for
// any reader: a URL table dials its address, and merge() reads the other
// database's tables into the replay. The victim here holds the table prod and
// a URL table at a closed port on the server's loopback. The replay refuses
// each read before the shadow runs it, on either line, and the shadow and the
// victim are as they were. With the refusal taken out, the URL row dials the
// port and the merge row copies the victim's two rows into the shadow.
func TestCheckpointShadowRefusesAnotherDatabaseObjectE2E(t *testing.T) {
	histories := []struct {
		name    string
		history func(victim string) []string
		wantErr string
	}{
		{
			name: "a URL table of another database",
			history: func(victim string) []string {
				return []string{fmt.Sprintf("INSERT INTO local_t SELECT s FROM %s.url_table", victim)}
			},
			wantErr: `(?s).*clickhouse migration replay rejects \S+\.url_table outside the dev database because .*`,
		},
		{
			name: "merge over another database",
			history: func(victim string) []string {
				return []string{fmt.Sprintf("INSERT INTO local_t SELECT toString(x) FROM merge('%s', '^prod$')", victim)}
			},
			wantErr: `(?s).*clickhouse migration replay rejects database \S+ outside the dev database because .*`,
		},
	}
	type row struct {
		name    string
		engine  dbtarget.Engine
		history func(victim string) []string
		wantErr string
	}
	var tests []row
	for _, history := range histories {
		tests = append(tests,
			row{name: "26.11 " + history.name, engine: dbtarget.ClickHouse, history: history.history, wantErr: history.wantErr},
			row{name: "24.10 " + history.name, engine: dbtarget.ClickHouse2410, history: history.history, wantErr: history.wantErr},
		)
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			adminURL := dbtarget.URL(c, test.engine)
			victim := victimDatabase(c, adminURL)
			_, err := connectDevDialect(c, victim).ExecContext(c.Context(),
				"CREATE TABLE url_table (s String) ENGINE = URL('http://127.0.0.1:9/x.csv', CSV)")
			c.Assert(err, qt.IsNil)
			shadow := createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			dir := writeStepDirectory(c, [][]string{
				{"CREATE TABLE local_t (s String) ENGINE = MergeTree ORDER BY s"},
				test.history(databaseNameOf(c, victim)),
			})

			got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir(), Timeout: inlineDiskTimeout},
				"migrations", "checkpoint",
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
// With the refusal taken out, the run hits the bound and the row fails, and
// the server goes on retrying, so the database's drop waits for it until the
// test binary's own timeout.
const inlineDiskTimeout = 90 * time.Second

// A table setting can define a disk in the statement, and the server contacts
// an s3 disk's endpoint while it creates the table: a replay that ran it would
// reach whatever host the migration names. The replay refuses the statement by
// the setting's name before the shadow runs it, on either line, and the target
// and the shadow hold nothing.
func TestBaselineShadowRefusesAnInlineDiskE2E(t *testing.T) {
	const statement = "CREATE TABLE events (id UInt64) ENGINE = MergeTree ORDER BY id SETTINGS " +
		"disk = disk(type = 's3', endpoint = 'http://127.0.0.1:9/bucket/root/', access_key_id = 'a', secret_access_key = 'b')"
	tests := []struct {
		name   string
		engine dbtarget.Engine
	}{
		{name: "26.11", engine: dbtarget.ClickHouse},
		{name: "24.10", engine: dbtarget.ClickHouse2410},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			adminURL := dbtarget.URL(c, test.engine)
			target := createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			shadow := createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)

			got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir(), Timeout: inlineDiskTimeout},
				"migrations", "baseline",
				"--db-url", target,
				"--migrations-dir", writeStepDirectory(c, [][]string{{statement}}),
				"--shadow-db", shadow,
			)

			c.Assert(got.ExitCode, qt.Not(qt.Equals), 0, historyComment(got))
			c.Assert(got.Stderr, qt.Matches, `(?s).*clickhouse migration replay rejects inline disk definition because .*`)
			c.Assert(catalogReadBack(c, target, []string{heldTables}), qt.DeepEquals, [][]string{{}})
			c.Assert(catalogReadBack(c, shadow, []string{heldTables}), qt.DeepEquals, [][]string{{}})
		})
	}
}

// A local disk the statement defines names a directory on the server.
// Measured on 24.10 with the refusal taken out, CREATE TABLE ... SETTINGS
// disk = disk(type = local, path = ...) fails for want of
// custom_local_disks_base_directory, yet registers a __tmp_internal_ disk at
// the path and creates the directory, and both outlive DROP DATABASE; 26.11
// refuses the disk itself. The replay refuses the statement before the shadow
// runs it, after a sorting key in a column called key, after a number the
// lexer splits, and on 26.11 after a setting written with no value, and the
// server registers no disk at the path.
func TestBaselineShadowRefusesALocalInlineDiskE2E(t *testing.T) {
	tests := []struct {
		name   string
		engine dbtarget.Engine
		before string
	}{
		{name: "26.11", engine: dbtarget.ClickHouse},
		{name: "24.10", engine: dbtarget.ClickHouse2410},
		{name: "26.11 after an exponent", engine: dbtarget.ClickHouse, before: "ratio_of_defaults_for_sparse_serialization = 1e-100, "},
		{name: "24.10 after an exponent", engine: dbtarget.ClickHouse2410, before: "ratio_of_defaults_for_sparse_serialization = 1e-100, "},
		{name: "26.11 after a setting with no value", engine: dbtarget.ClickHouse, before: "ratio_of_defaults_for_sparse_serialization, "},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			adminURL := dbtarget.URL(c, test.engine)
			target := createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			shadow := createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			path := "/var/lib/clickhouse/disks/" + databaseNameOf(c, shadow) + "/"
			statement := "CREATE TABLE events (key UInt64) ENGINE = MergeTree ORDER BY key SETTINGS " + test.before +
				"disk = disk(type = local, path = '" + path + "')"

			got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir(), Timeout: inlineDiskTimeout},
				"migrations", "baseline",
				"--db-url", target,
				"--migrations-dir", writeStepDirectory(c, [][]string{{statement}}),
				"--shadow-db", shadow,
			)

			c.Assert(got.ExitCode, qt.Not(qt.Equals), 0, historyComment(got))
			c.Assert(got.Stderr, qt.Matches, `(?s).*clickhouse migration replay rejects inline disk definition because .*`)
			c.Assert(catalogReadBack(c, adminURL, []string{"SELECT name FROM system.disks WHERE path = '" + path + "'"}),
				qt.DeepEquals, [][]string{{}})
			c.Assert(catalogReadBack(c, target, []string{heldTables}), qt.DeepEquals, [][]string{{}})
			c.Assert(catalogReadBack(c, shadow, []string{heldTables}), qt.DeepEquals, [][]string{{}})
		})
	}
}

// ClickHouse reads \x5f in a string as the byte 5f, an underscore, and
// formatQuery prints it as one. The replay reads the Merge engine's pattern
// as the server does, so the two readings agree and the replay runs it, on
// either line. A reader with MySQL's escapes reads x5f and refuses the
// statement as one the server reads otherwise. The history drops the Merge
// table itself, since the shadow's reset drops tables of the MergeTree, Memory
// and Log families alone.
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
		{`CREATE TABLE events (id UInt64) ENGINE = Merge(currentDatabase(), '^fr\x5ft$')`, "DROP TABLE events SYNC"},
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

// The replay asks the server how it reads a statement by binding the
// statement into SELECT formatQuery(?), whose literal escapes each backslash
// and quote, so the question can be twice as long as the statement and over
// the server's max_query_size of 256 KiB where the statement is not. The
// question lifts the limit for itself, and an INSERT is asked about up to its
// rows, after any SETTINGS clause. Measured with neither: both rows were
// refused "Max query size exceeded" on 26.11 and 24.10, though the server runs
// each statement.
func TestCheckpointShadowReplaysAStatementNearTheQuerySizeLimitE2E(t *testing.T) {
	statements := []struct {
		name      string
		statement string
	}{
		{
			name:      "an INSERT with settings and 400 KB of rows",
			statement: "INSERT INTO big SETTINGS async_insert = 0 VALUES " + strings.Repeat("(1, ''), ", 45000) + "(1, '')",
		},
		{
			name:      "a default of 150 KB of backslashes",
			statement: "ALTER TABLE big MODIFY COLUMN s String DEFAULT '" + strings.Repeat(`\\`, 75000) + "'",
		},
	}
	type row struct {
		name      string
		engine    dbtarget.Engine
		statement string
	}
	var tests []row
	for _, statement := range statements {
		tests = append(tests,
			row{name: "26.11 " + statement.name, engine: dbtarget.ClickHouse, statement: statement.statement},
			row{name: "24.10 " + statement.name, engine: dbtarget.ClickHouse2410, statement: statement.statement},
		)
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			shadow := createdDevDialectDatabase(c, dbtarget.URL(c, test.engine), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			history := [][]string{
				{"CREATE TABLE big (id UInt64, s String) ENGINE = MergeTree ORDER BY id"},
				{test.statement},
			}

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

// mapRowsHistory creates a table with a Map column and fills it with rows that
// hold a map in VALUES and an object in JSONEachRow: braces the server reads
// with the input format, not as query parameters.
var mapRowsHistory = [][]string{
	{"CREATE TABLE seed (id UInt64, m Map(String, UInt64)) ENGINE = MergeTree ORDER BY id"},
	{
		"INSERT INTO seed (id, m) VALUES (1, {'tier': 1})",
		`INSERT INTO seed (id, m) FORMAT JSONEachRow {"id": 2, "m": {"b": 2}}`,
	},
}

// A seed migration writes rows that hold maps. The server reads an INSERT's
// rows with the input format, where a brace opens a map or an object, so the
// replay reads the statement up to its rows and replays it, on either line,
// trusted or not. Read without that cut, the brace reads as a query parameter
// and the checkpoint is refused.
func TestCheckpointShadowReplaysMapRowsE2E(t *testing.T) {
	tests := []struct {
		name   string
		engine dbtarget.Engine
		env    []string
	}{
		{name: "26.11", engine: dbtarget.ClickHouse},
		{name: "24.10", engine: dbtarget.ClickHouse2410},
		{name: "26.11 trusted", engine: dbtarget.ClickHouse, env: []string{"PTAH_TRUST_REPLAY_SQL=1"}},
		{name: "24.10 trusted", engine: dbtarget.ClickHouse2410, env: []string{"PTAH_TRUST_REPLAY_SQL=1"}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			shadow := createdDevDialectDatabase(c, dbtarget.URL(c, test.engine), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)

			got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir(), Env: append(os.Environ(), test.env...)},
				"migrations", "checkpoint",
				"--migrations-dir", writeStepDirectory(c, mapRowsHistory),
				"--shadow-db", shadow,
				"--dry-run",
			)

			c.Assert(got.ExitCode, qt.Equals, 0, historyComment(got))
			c.Assert(catalogReadBack(c, shadow, []string{heldTables}), qt.DeepEquals, [][]string{{}})
		})
	}
}

// historyTarget creates, on the server adminURL names, a database that holds
// what history makes, run statement by statement outside Ptah, dropped when
// the test ends, and returns its URL.
func historyTarget(c *qt.C, adminURL string, history [][]string) string {
	c.Helper()
	target := createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
	conn := connectDevDialect(c, target)
	for _, statements := range history {
		for _, statement := range statements {
			_, err := conn.ExecContext(c.Context(), statement)
			c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
		}
	}
	return target
}

// The baseline of a target the seed history made replays that history on a
// shadow database, rows with maps included, and records both versions as
// applied, on either line.
func TestBaselineShadowReplaysMapRowsE2E(t *testing.T) {
	tests := []struct {
		name   string
		engine dbtarget.Engine
	}{
		{name: "26.11", engine: dbtarget.ClickHouse},
		{name: "24.10", engine: dbtarget.ClickHouse2410},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			adminURL := dbtarget.URL(c, test.engine)
			target := historyTarget(c, adminURL, mapRowsHistory)
			shadow := createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)

			got := runPtahIn(c, "migrations", "baseline",
				"--db-url", target,
				"--migrations-dir", writeStepDirectory(c, mapRowsHistory),
				"--shadow-db", shadow,
			)

			c.Assert(got.ExitCode, qt.Equals, 0, historyComment(got))
			c.Assert(catalogReadBack(c, target, []string{
				"SELECT toString(version) FROM schema_migrations WHERE state = 'applied' ORDER BY version",
			}), qt.DeepEquals, [][]string{{"1", "2"}})
			c.Assert(catalogReadBack(c, shadow, []string{heldTables}), qt.DeepEquals, [][]string{{}})
		})
	}
}

var diskTableHistory = [][]string{
	{"CREATE TABLE disk (ts DateTime, free UInt64) ENGINE = MergeTree ORDER BY ts"},
	{
		"ALTER TABLE disk ADD COLUMN host String",
		"INSERT INTO disk (ts, free, host) VALUES (now(), 1, 'a')",
	},
}

// A history that creates, alters and fills a table named disk, as a metrics
// schema names one, replays on a shadow database on either line. The replay
// reads disk followed by a parenthesis as a disk the statement defines unless
// a dot or a word such as TABLE or INTO puts it in a table's place, and 26.11
// prints the ALTER as `ALTER TABLE disk (ADD COLUMN ...)`, so without that
// reading the baseline is refused.
func TestBaselineShadowReplaysATableNamedDiskE2E(t *testing.T) {
	tests := []struct {
		name   string
		engine dbtarget.Engine
	}{
		{name: "26.11", engine: dbtarget.ClickHouse},
		{name: "24.10", engine: dbtarget.ClickHouse2410},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			adminURL := dbtarget.URL(c, test.engine)
			target := historyTarget(c, adminURL, diskTableHistory)
			shadow := createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)

			got := runPtahIn(c, "migrations", "baseline",
				"--db-url", target,
				"--migrations-dir", writeStepDirectory(c, diskTableHistory),
				"--shadow-db", shadow,
			)

			c.Assert(got.ExitCode, qt.Equals, 0, historyComment(got))
			c.Assert(catalogReadBack(c, target, []string{
				"SELECT toString(version) FROM schema_migrations WHERE state = 'applied' ORDER BY version",
			}), qt.DeepEquals, [][]string{{"1", "2"}})
			c.Assert(catalogReadBack(c, shadow, []string{heldTables}), qt.DeepEquals, [][]string{{}})
		})
	}
}

// Two statements the server decides are confined: a plain view stores its
// query with the placeholder in it, unsubstituted, and fills it in only when
// the view is read; and a disk or a storage policy the server's configuration
// declares keeps each table under its own path. The replay runs both, on
// either line, and the checkpoint the shadow yields carries the view's query
// as the server stored it and each table's setting.
func TestCheckpointShadowReplaysAStoredPlaceholderAndConfiguredStorageE2E(t *testing.T) {
	tests := []struct {
		name   string
		engine dbtarget.Engine
	}{
		{name: "26.11", engine: dbtarget.ClickHouse},
		{name: "24.10", engine: dbtarget.ClickHouse2410},
	}
	history := [][]string{
		{"CREATE TABLE t2 (x UInt64) ENGINE = MergeTree ORDER BY x"},
		{
			"CREATE VIEW v AS SELECT x FROM {d:Identifier}.t2",
			"CREATE TABLE on_disk (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS disk = 'default'",
			"CREATE TABLE on_policy (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS storage_policy = 'default'",
		},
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
			c.Assert(got.Stdout, qt.Contains, "SELECT x FROM {d:Identifier}.t2")
			c.Assert(got.Stdout, qt.Contains, "SETTINGS disk = 'default'")
			c.Assert(got.Stdout, qt.Contains, "SETTINGS storage_policy = 'default'")
			c.Assert(catalogReadBack(c, shadow, []string{heldTables}), qt.DeepEquals, [][]string{{}})
		})
	}
}

// An ALTER TABLE ... FETCH PARTITION reads the replicated table at the Keeper
// path it names and copies that table's parts from its replicas into the
// altered table. On a shadow database it would read a production table's
// path and pull its rows into the shadow. The replay refuses the statement
// before the shadow runs it, bare and in the parentheses both lines take
// around an action and 26.11's formatQuery prints back; the source table keeps
// its rows and the shadow holds nothing. Measured with the refusal taken out,
// the replay ran the fetch and the checkpoint passed; run by hand on the same
// server, the fetch put the source's part in the target table's detached
// parts.
func TestCheckpointShadowRefusesAFetchE2E(t *testing.T) {
	tests := []struct {
		name   string
		format string
	}{
		{name: "bare", format: "ALTER TABLE events FETCH PARTITION tuple() FROM '%s'"},
		{name: "in parentheses", format: "ALTER TABLE events (FETCH PARTITION tuple() FROM '%s')"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			source := keeperDatabase(c, atomicDatabaseEngine)
			sourcePath := "/clickhouse/tables/" + databaseNameOf(c, source) + "/prod"
			conn := connectDevDialect(c, source)
			for _, statement := range []string{
				"CREATE TABLE prod (x Int32) ENGINE = ReplicatedMergeTree('" + sourcePath + "', '{replica}') ORDER BY x",
				"INSERT INTO prod VALUES (1), (2)",
			} {
				_, err := conn.ExecContext(c.Context(), statement)
				c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
			}
			shadow := keeperDatabase(c, atomicDatabaseEngine)
			history := [][]string{
				{"CREATE TABLE events (x Int32) ENGINE = ReplicatedMergeTree ORDER BY x"},
				{fmt.Sprintf(test.format, sourcePath)},
			}

			got := runPtahIn(c, "migrations", "checkpoint",
				"--migrations-dir", writeStepDirectory(c, history),
				"--shadow-db", shadow,
				"--dry-run",
			)

			c.Assert(got.ExitCode, qt.Not(qt.Equals), 0, historyComment(got))
			c.Assert(got.Stderr, qt.Matches, `(?s).*clickhouse migration replay rejects ALTER TABLE \.\.\. FETCH because .*`)
			c.Assert(catalogReadBack(c, source, []string{victimRows}), qt.DeepEquals, [][]string{{"2"}})
			c.Assert(catalogReadBack(c, shadow, []string{
				heldTables,
				"SELECT toString(count()) FROM system.detached_parts WHERE database = currentDatabase()",
			}), qt.DeepEquals, [][]string{{}, {"0"}})
		})
	}
}

// On 26.11 format_schema_source = 'query' makes the server run the query
// format_schema holds while it reads an INSERT's Protobuf or CapnProto rows,
// and keep the schema a successful query returns under format_schemas, which
// the cleanup does not remove. A throwIf in that query fails the INSERT with
// code 395 when the server runs it. The replay refuses the setting by its
// type, String, before the shadow runs it, in an INSERT's SETTINGS and in a
// session SET, and names the trust variable as the way to replay it; the
// shadow and the victim are as they were. 24.10 has no such setting.
func TestCheckpointShadowRefusesAFormatSchemaQueryE2E(t *testing.T) {
	tests := []struct {
		name    string
		history []string
	}{
		{
			name: "Protobuf rows with the setting in the INSERT",
			history: []string{"INSERT INTO local_t SETTINGS format_schema_source = 'query', " +
				"format_schema = 'SELECT throwIf(1, ''ran'')', format_schema_message_name = 'M' FORMAT Protobuf x"},
		},
		{
			name: "CapnProto rows with the setting in the INSERT",
			history: []string{"INSERT INTO local_t SETTINGS format_schema_source = 'query', " +
				"format_schema = 'SELECT throwIf(1, ''ran'')', format_schema_message_name = 'M' FORMAT CapnProto x"},
		},
		{
			name: "Protobuf rows after a session SET",
			history: []string{
				"SET format_schema_source = 'query'",
				"SET format_schema = 'SELECT throwIf(1, ''ran'')'",
				"INSERT INTO local_t SETTINGS format_schema_message_name = 'M' FORMAT Protobuf x",
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			adminURL := dbtarget.URL(c, dbtarget.ClickHouse)
			victim := victimDatabase(c, adminURL)
			shadow := createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			dir := writeStepDirectory(c, [][]string{
				{"CREATE TABLE local_t (s String) ENGINE = MergeTree ORDER BY s"},
				test.history,
			})

			got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir(), Timeout: inlineDiskTimeout},
				"migrations", "checkpoint",
				"--migrations-dir", dir,
				"--shadow-db", shadow,
				"--dry-run",
			)

			c.Assert(got.ExitCode, qt.Not(qt.Equals), 0, historyComment(got))
			c.Assert(got.Stderr, qt.Matches, `(?s).*clickhouse migration replay rejects format_schema_source setting `+
				`because its type on the server is String, .*PTAH_TRUST_REPLAY_SQL.*`)
			c.Assert(got.Stderr, qt.Not(qt.Matches), `(?s).*code: 395.*`)
			c.Assert(catalogReadBack(c, victim, []string{victimRows}), qt.DeepEquals, [][]string{{"2"}})
			c.Assert(catalogReadBack(c, shadow, []string{heldTables}), qt.DeepEquals, [][]string{{}})
		})
	}
}

// input_format_record_errors_file_path names a file under the server's
// user_files that an INSERT with a bad row writes. On either line, the INSERT
// below writes it when the replay runs it, and nothing removes it. The replay
// refuses the setting by its type, String, so the file is never written: the
// server lists no file of the name afterwards.
func TestCheckpointShadowRefusesAnErrorsFileE2E(t *testing.T) {
	tests := []struct {
		name   string
		engine dbtarget.Engine
	}{
		{name: "26.11", engine: dbtarget.ClickHouse},
		{name: "24.10", engine: dbtarget.ClickHouse2410},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			adminURL := dbtarget.URL(c, test.engine)
			shadow := createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			errorsFile := databaseNameOf(c, shadow) + "_errors"
			dir := writeStepDirectory(c, [][]string{
				{"CREATE TABLE local_t (s String) ENGINE = MergeTree ORDER BY s"},
				{"INSERT INTO local_t SETTINGS input_format_record_errors_file_path = '" + errorsFile + ".log', " +
					"input_format_allow_errors_num = 5 FORMAT CSV\n\"a\"\n1,2,3,4\n\"b\""},
			})

			got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir(), Timeout: inlineDiskTimeout},
				"migrations", "checkpoint",
				"--migrations-dir", dir,
				"--shadow-db", shadow,
				"--dry-run",
			)

			c.Assert(got.ExitCode, qt.Not(qt.Equals), 0, historyComment(got))
			c.Assert(got.Stderr, qt.Matches, `(?s).*clickhouse migration replay rejects input_format_record_errors_file_path `+
				`setting because its type on the server is String, .*PTAH_TRUST_REPLAY_SQL.*`)
			c.Assert(catalogReadBack(c, adminURL, []string{
				"SELECT toString(count()) FROM file('" + errorsFile + "*.log', 'LineAsString', 'line String')",
			}), qt.DeepEquals, [][]string{{"0"}})
		})
	}
}

// The settings a migration commonly writes are numbers, booleans and spans of
// time, or the settings of another type the guard allows, and a table's
// MergeTree settings, a storage policy the server declares among them. A
// history that writes them replays on either line on a run that does not trust
// its SQL, and the shadow holds nothing afterwards. allow_nullable_key is a
// MergeTree setting, which both lines refuse in a SET (code 115), so the
// history gives it to the table. 24.10 refuses the time with a Z in VALUES
// under the default date_time_input_format (code 6), so the history sets it.
func TestCheckpointShadowReplaysCommonSettingsE2E(t *testing.T) {
	tests := []struct {
		name   string
		engine dbtarget.Engine
	}{
		{name: "26.11", engine: dbtarget.ClickHouse},
		{name: "24.10", engine: dbtarget.ClickHouse2410},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			shadow := createdDevDialectDatabase(c, dbtarget.URL(c, test.engine), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			dir := writeStepDirectory(c, [][]string{
				{
					"SET mutations_sync = 2",
					"SET alter_sync = 2",
					"SET allow_experimental_json_type = 1",
					"SET distributed_ddl_output_mode = 'none'",
					"SET date_time_input_format = 'best_effort'",
					"SET session_timezone = 'UTC'",
					"CREATE TABLE events (k Nullable(UInt64), v String) ENGINE = MergeTree ORDER BY k " +
						"SETTINGS allow_nullable_key = 1, storage_policy = 'default', index_granularity = 8192",
					"CREATE TABLE stamps (t DateTime) ENGINE = MergeTree ORDER BY t",
					"INSERT INTO stamps VALUES ('2024-01-02T03:04:05Z')",
				},
				{
					"INSERT INTO events SETTINGS max_execution_time = 60, max_threads = 1e3 VALUES (1, 'a'), (2, 'b')",
					"INSERT INTO events SELECT e.k + 10, e.v FROM events AS e JOIN events AS f ON e.k = f.k " +
						"SETTINGS max_execution_time = 60, join_algorithm = 'hash'",
					"ALTER TABLE events UPDATE v = 'c' WHERE k = 1",
				},
			})

			got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()},
				"migrations", "checkpoint",
				"--migrations-dir", dir,
				"--shadow-db", shadow,
				"--dry-run",
			)

			c.Assert(got.ExitCode, qt.Equals, 0, historyComment(got))
			c.Assert(catalogReadBack(c, shadow, []string{heldTables}), qt.DeepEquals, [][]string{{}})
		})
	}
}

// With allow_settings_after_format_in_insert on, the server reads a SETTINGS
// list after an INSERT's format name or VALUES as settings, so an errors file
// written there lands in user_files. A run that does not trust its SQL refuses
// a SET of the setting, and rows that begin with the word SETTINGS where the
// connection turns it on, which no statement of the migration shows; nothing
// is written either way.
func TestCheckpointShadowRefusesSettingsAfterTheFormatE2E(t *testing.T) {
	engines := []struct {
		name   string
		engine dbtarget.Engine
	}{
		{name: "26.11", engine: dbtarget.ClickHouse},
		{name: "24.10", engine: dbtarget.ClickHouse2410},
	}
	forms := []struct {
		name       string
		connection string
		set        []string
		rows       string
		wantErr    string
	}{
		{
			name:    "a SET of the setting",
			set:     []string{"SET allow_settings_after_format_in_insert = 1"},
			rows:    "FORMAT CSV SETTINGS %s\n\"a\"\n1",
			wantErr: `(?s).*clickhouse migration replay rejects allow_settings_after_format_in_insert setting because .*`,
		},
		{
			name:       "the setting on the connection, rows after FORMAT",
			connection: "?allow_settings_after_format_in_insert=1",
			rows:       "FORMAT CSV SETTINGS %s\n\"a\"\n1",
			wantErr:    sessionSettingRefusal(`allow_settings_after_format_in_insert = "1"`),
		},
		{
			name:       "the setting on the connection, rows after VALUES",
			connection: "?allow_settings_after_format_in_insert=1",
			rows:       "VALUES SETTINGS %s ('a'), ('1')",
			wantErr:    sessionSettingRefusal(`allow_settings_after_format_in_insert = "1"`),
		},
	}

	for _, engine := range engines {
		for _, form := range forms {
			t.Run(engine.name+"/"+form.name, func(t *testing.T) {
				c := qt.New(t)
				adminURL := dbtarget.URL(c, engine.engine)
				shadow := createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
				errorsFile := databaseNameOf(c, shadow) + "_zzafter"
				settings := "input_format_record_errors_file_path = '" + errorsFile + ".log', input_format_allow_errors_num = 5"
				dir := writeStepDirectory(c, [][]string{
					{"CREATE TABLE local_t (n UInt64) ENGINE = MergeTree ORDER BY n"},
					append(slices.Clone(form.set), "INSERT INTO local_t "+fmt.Sprintf(form.rows, settings)),
				})

				got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir(), Timeout: inlineDiskTimeout},
					"migrations", "checkpoint",
					"--migrations-dir", dir,
					"--shadow-db", shadow+form.connection,
					"--dry-run",
				)

				c.Assert(got.ExitCode, qt.Not(qt.Equals), 0, historyComment(got))
				c.Assert(got.Stderr, qt.Matches, form.wantErr)
				c.Assert(catalogReadBack(c, adminURL, []string{
					"SELECT toString(count()) FROM file('" + errorsFile + "*.log', 'LineAsString', 'line String')",
				}), qt.DeepEquals, [][]string{{"0"}})
			})
		}
	}
}

// A column or a table called settings is a name, which the server reads as
// one, and a history that names one replays on either line on a run that does
// not trust its SQL.
func TestCheckpointShadowReplaysNamesCalledSettingsE2E(t *testing.T) {
	tests := []struct {
		name   string
		engine dbtarget.Engine
	}{
		{name: "26.11", engine: dbtarget.ClickHouse},
		{name: "24.10", engine: dbtarget.ClickHouse2410},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			shadow := createdDevDialectDatabase(c, dbtarget.URL(c, test.engine), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			dir := writeStepDirectory(c, [][]string{
				{
					"SET allow_experimental_json_type = 1",
					"CREATE TABLE last_column (id UInt64, settings String) ENGINE = MergeTree ORDER BY id",
					"CREATE TABLE sort_key (settings String, id UInt64) ENGINE = MergeTree ORDER BY settings " +
						"SETTINGS index_granularity = 8192",
					"CREATE TABLE commented (id UInt64, settings JSON COMMENT 'payload') ENGINE = MergeTree ORDER BY id",
					"CREATE TABLE added (id UInt64) ENGINE = MergeTree ORDER BY id",
				},
				{
					"ALTER TABLE added ADD COLUMN settings String",
					"CREATE TABLE settings (key String, value String) ENGINE = MergeTree ORDER BY key",
					"INSERT INTO settings (key, value) VALUES ('a', 'b')",
					"INSERT INTO settings VALUES ('c', 'd')",
				},
			})

			got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()},
				"migrations", "checkpoint",
				"--migrations-dir", dir,
				"--shadow-db", shadow,
				"--dry-run",
			)

			c.Assert(got.ExitCode, qt.Equals, 0, historyComment(got))
			c.Assert(catalogReadBack(c, shadow, []string{heldTables}), qt.DeepEquals, [][]string{{}})
		})
	}
}

// ClickHouse skips U+200B between tokens, so `remote\u200b(` in a row of VALUES
// is a call of remote, which the server evaluates. The replay refuses the
// statement on both lines and nothing dials the address.
func TestCheckpointShadowRefusesAnUnreadCharacterE2E(t *testing.T) {
	tests := []struct {
		name   string
		engine dbtarget.Engine
	}{
		{name: "26.11", engine: dbtarget.ClickHouse},
		{name: "24.10", engine: dbtarget.ClickHouse2410},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			shadow := createdDevDialectDatabase(c, dbtarget.URL(c, test.engine), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			dir := writeStepDirectory(c, [][]string{
				{"CREATE TABLE local_t (s String) ENGINE = MergeTree ORDER BY s"},
				{"INSERT INTO local_t VALUES ((SELECT toString(count()) FROM remote\u200b('127.0.0.1:9', system.one)))"},
			})

			got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir(), Timeout: inlineDiskTimeout},
				"migrations", "checkpoint",
				"--migrations-dir", dir,
				"--shadow-db", shadow,
				"--dry-run",
			)

			c.Assert(got.ExitCode, qt.Not(qt.Equals), 0, historyComment(got))
			c.Assert(got.Stderr, qt.Matches, `(?s).*clickhouse migration replay rejects .*`)
		})
	}
}

// sessionSettingRefusal is the pattern of the replay's refusal of a dev
// session that changes the settings listed, as the refusal names them.
func sessionSettingRefusal(listed string) string {
	return `(?s).*the dev session changes settings from the server's defaults, .*: ` + listed +
		`; remove each from the URL, or give the dev connection a user whose settings profile leaves it at the ` +
		`server's default; a history that needs one sets it with SET or SETTINGS.*`
}

// A setting the shadow URL's query string sets holds for every statement of
// the session, as a SET at the start of the run would, and the replay refuses
// a session that changes one that does more than bound or report the work,
// before it runs a statement. Under flatten_nested=0 the server keeps the
// Nested column that it splits into arrays otherwise, under
// session_timezone=America/New_York the INSERT stores another instant, and
// under max_partitions_per_insert_block=0 a CREATE ... AS SELECT of 150
// partitions, which the server's default of 100 fails with code 252, stores
// them all. Under timeout_before_checking_execution_speed=0 the server skips
// the max_estimated_execution_time check, and an INSERT of 1500000 rows that
// fails with code 160 at the default stores every row. So each history replays
// on the connection as it would run nowhere else. The refusal withholds the
// value of a setting of a text type. A setting the server does not know fails
// the connection's first read, which names it, and a value the server cannot
// read or a time limit the read exceeds fails it too, which names the settings
// the URL sends without their values.
func TestCheckpointShadowRefusesAConnectionSettingE2E(t *testing.T) {
	const (
		nested     = "CREATE TABLE nested_t (n Nested(a UInt8, b String)) ENGINE = MergeTree ORDER BY tuple()"
		instant    = "INSERT INTO local_t SELECT toString(toUnixTimestamp(toDateTime('2026-01-01 00:00:00')))"
		partitions = "CREATE TABLE p (n UInt64) ENGINE = MergeTree PARTITION BY n ORDER BY n AS SELECT number FROM numbers(150)"
		estimated  = "INSERT INTO local_t SELECT toString(number) FROM numbers(1500000) WHERE sleepEachRow(0.00001) = 0 " +
			"SETTINGS max_estimated_execution_time = 12, max_threads = 1"
		// The history that stores other values under max_memory_usage_for_user
		// = 150000000 on 26.11 than at the default, after spilling 4 parts.
		spilled = "CREATE TABLE gb (k UInt64, h UInt64, a UInt64, f UInt64) ENGINE = MergeTree ORDER BY k;\n" +
			"INSERT INTO gb SELECT k, cityHash64(groupArray(v)), any(v), anyLast(v) " +
			"FROM (SELECT number % 200000 AS k, number AS v FROM numbers(6000000)) GROUP BY k SETTINGS max_threads = 1"
		// The JOIN that 24.10 moves to the disk under max_rows_in_join = 10 and
		// runs to success, where 26.11 fails it with code 191.
		joined = "INSERT INTO local_t SELECT toString(l.number) FROM numbers(100000) AS l " +
			"ANY LEFT JOIN (SELECT number FROM numbers(5000)) AS r ON l.number = r.number SETTINGS join_algorithm = 'auto'"
		// The GROUP BY ... LIMIT that stores other keys under max_rows_to_group_by
		// on 26.11, which turns off the top-K heap.
		topKeys = "INSERT INTO local_t SELECT toString(k) FROM " +
			"(SELECT number % 100000 AS k, count() FROM numbers(1000000) GROUP BY k LIMIT 3)"
		unreadableValue = `the server cannot read a setting value in the URL's query string: check the values of `
		timeLimit       = `a time limit in the URL's settings `
		limitInURL      = `a limit in the URL's settings `
		orProfile       = `, in the settings of the connection's user, its roles or its profile or in the server's default stopped the read`
	)
	tests := []struct {
		name       string
		engine     dbtarget.Engine
		connection string
		step       string
		wantErr    string
	}{
		{
			name:       "26.11/a format override",
			engine:     dbtarget.ClickHouse,
			connection: "?input_format=Values",
			step:       "INSERT INTO local_t FORMAT CSV\n(toString(throwIf(1, 'x')))",
			wantErr:    sessionSettingRefusal(`input_format \(value withheld\)`),
		},
		{
			name:       "26.11/settings after the format",
			engine:     dbtarget.ClickHouse,
			connection: "?allow_settings_after_format_in_insert=1",
			step:       "INSERT INTO local_t VALUES ('a')",
			wantErr:    sessionSettingRefusal(`allow_settings_after_format_in_insert = "1"`),
		},
		{
			name:       "24.10/settings after the format",
			engine:     dbtarget.ClickHouse2410,
			connection: "?allow_settings_after_format_in_insert=1",
			step:       "INSERT INTO local_t VALUES ('a')",
			wantErr:    sessionSettingRefusal(`allow_settings_after_format_in_insert = "1"`),
		},
		{
			name:       "26.11/an offset that empties every read",
			engine:     dbtarget.ClickHouse,
			connection: "?offset=1",
			step:       "INSERT INTO local_t VALUES ('a')",
			wantErr:    `(?s).*sql: no rows in result set; the server refuses or empties every query of a session whose URL .*offset.*`,
		},
		{
			name:       "24.10/another dialect",
			engine:     dbtarget.ClickHouse2410,
			connection: "?dialect=kusto",
			step:       "INSERT INTO local_t VALUES ('a')",
			wantErr:    `(?s).*code: 62, .*; the server refuses or empties every query of a session whose URL query string or settings profile sets dialect .*`,
		},
		{
			name:       "26.11/table filters that hide the changed settings",
			engine:     dbtarget.ClickHouse,
			connection: "?additional_table_filters=%7B%27system.settings%27%3A%27NOT%20changed%27%7D",
			step:       "INSERT INTO local_t VALUES ('a')",
			wantErr:    sessionSettingRefusal(`additional_table_filters \(value withheld\)`),
		},
		{
			name:       "24.10/table filters that hide the changed settings",
			engine:     dbtarget.ClickHouse2410,
			connection: "?additional_table_filters=%7B%27system.settings%27%3A%27NOT%20changed%27%7D",
			step:       "INSERT INTO local_t VALUES ('a')",
			wantErr:    sessionSettingRefusal(`additional_table_filters \(value withheld\)`),
		},
		{name: "26.11/a Nested column kept", engine: dbtarget.ClickHouse, connection: "?flatten_nested=0", step: nested, wantErr: sessionSettingRefusal(`flatten_nested = "0"`)},
		{name: "24.10/a Nested column kept", engine: dbtarget.ClickHouse2410, connection: "?flatten_nested=0", step: nested, wantErr: sessionSettingRefusal(`flatten_nested = "0"`)},
		{
			name:       "26.11/a session time zone",
			engine:     dbtarget.ClickHouse,
			connection: "?session_timezone=America/New_York",
			step:       instant,
			wantErr:    sessionSettingRefusal(`session_timezone \(value withheld\)`),
		},
		{
			name:       "24.10/a session time zone",
			engine:     dbtarget.ClickHouse2410,
			connection: "?session_timezone=America/New_York",
			step:       instant,
			wantErr:    sessionSettingRefusal(`session_timezone \(value withheld\)`),
		},
		{
			name:       "26.11/every refused setting named, the bounding ones left out",
			engine:     dbtarget.ClickHouse,
			connection: "?session_timezone=America/New_York&max_rows_to_read=1000000&flatten_nested=0",
			step:       nested,
			wantErr:    sessionSettingRefusal(`flatten_nested = "0", session_timezone \(value withheld\)`),
		},
		{
			name:       "26.11/a partition bound lifted",
			engine:     dbtarget.ClickHouse,
			connection: "?max_partitions_per_insert_block=0",
			step:       partitions,
			wantErr:    sessionSettingRefusal(`max_partitions_per_insert_block = "0"`),
		},
		{
			name:       "24.10/a partition bound lifted",
			engine:     dbtarget.ClickHouse2410,
			connection: "?max_partitions_per_insert_block=0",
			step:       partitions,
			wantErr:    sessionSettingRefusal(`max_partitions_per_insert_block = "0"`),
		},
		{
			name:       "26.11/the estimated time check skipped",
			engine:     dbtarget.ClickHouse,
			connection: "?timeout_before_checking_execution_speed=0",
			step:       estimated,
			wantErr:    sessionSettingRefusal(`timeout_before_checking_execution_speed = "0"`),
		},
		{
			name:       "24.10/the estimated time check skipped",
			engine:     dbtarget.ClickHouse2410,
			connection: "?timeout_before_checking_execution_speed=0",
			step:       estimated,
			wantErr:    sessionSettingRefusal(`timeout_before_checking_execution_speed = "0"`),
		},
		{
			name:       "26.11/a setting value the server cannot read",
			engine:     dbtarget.ClickHouse,
			connection: "?max_query_size=1000.5&log_comment=x",
			step:       "INSERT INTO local_t VALUES ('a')",
			wantErr:    `(?s).*code: 27, .*; ` + unreadableValue + `log_comment, max_query_size\n.*`,
		},
		{
			name:       "24.10/a setting value the server cannot read",
			engine:     dbtarget.ClickHouse2410,
			connection: "?max_query_size=1000.5&log_comment=x",
			step:       "INSERT INTO local_t VALUES ('a')",
			wantErr:    `(?s).*code: 27, .*; ` + unreadableValue + `log_comment, max_query_size\n.*`,
		},
		{
			name:       "26.11/a time limit that stops the first read",
			engine:     dbtarget.ClickHouse,
			connection: "?max_execution_time=0.000001",
			step:       "INSERT INTO local_t VALUES ('a')",
			wantErr:    `(?s).*code: 159, .*; ` + timeLimit + `max_execution_time` + orProfile + `\n.*`,
		},
		{
			name:       "24.10/a time limit that stops the first read",
			engine:     dbtarget.ClickHouse2410,
			connection: "?max_execution_time=0.000001",
			step:       "INSERT INTO local_t VALUES ('a')",
			wantErr:    `(?s).*code: 159, .*; ` + timeLimit + `max_execution_time` + orProfile + `\n.*`,
		},
		{
			name:       "26.11/a result limit the first read exceeds",
			engine:     dbtarget.ClickHouse,
			connection: "?max_result_bytes=1&log_comment=x",
			step:       "INSERT INTO local_t VALUES ('a')",
			wantErr:    `(?s).*failed to get ClickHouse version: code: 396, .*; ` + limitInURL + `max_result_bytes` + orProfile + `\n.*`,
		},
		{
			name:       "24.10/a result limit the read of the session's settings exceeds",
			engine:     dbtarget.ClickHouse2410,
			connection: "?max_result_bytes=1&log_comment=x",
			step:       "INSERT INTO local_t VALUES ('a')",
			wantErr:    `(?s).*read the settings the dev session changes: code: 396, .*; ` + limitInURL + `max_result_bytes` + orProfile + `\n.*`,
		},
		{
			// How much a read allocates depends on the server's build, host
			// and state, so a limit of one byte stops whichever of the first
			// reads allocates past it: the version read, the read of the
			// session's settings, or the clean check's list of objects. Each
			// hint names the setting.
			name:       "26.11/a memory limit the first reads exceed",
			engine:     dbtarget.ClickHouse,
			connection: "?max_memory_usage=1",
			step:       "INSERT INTO local_t VALUES ('a')",
			wantErr: `(?s).*(failed to get ClickHouse version|read the settings the dev session changes|list persistent objects in database "[^"]+"): ` +
				`code: 241, .*; ` + limitInURL + `max_memory_usage` + orProfile + `\n.*`,
		},
		{
			name:       "26.11/an AST depth limit the read of the session's settings exceeds",
			engine:     dbtarget.ClickHouse,
			connection: "?max_ast_depth=10",
			step:       "INSERT INTO local_t VALUES ('a')",
			wantErr:    `(?s).*read the settings the dev session changes: code: 167, .*; ` + limitInURL + `max_ast_depth` + orProfile + `\n.*`,
		},
		{
			name:       "24.10/an AST depth limit the read of the session's settings exceeds",
			engine:     dbtarget.ClickHouse2410,
			connection: "?max_ast_depth=10",
			step:       "INSERT INTO local_t VALUES ('a')",
			wantErr:    `(?s).*read the settings the dev session changes: code: 167, .*; ` + limitInURL + `max_ast_depth` + orProfile + `\n.*`,
		},
		{
			name:       "24.10/a limit the first read exceeds, under the code of a value the server cannot read",
			engine:     dbtarget.ClickHouse2410,
			connection: "?max_expanded_ast_elements=0&log_comment=x",
			step:       "INSERT INTO local_t VALUES ('a')",
			wantErr:    `(?s).*code: 36, .*; ` + limitInURL + `max_expanded_ast_elements` + orProfile + `\n.*`,
		},
		{
			name:       "24.10/a URI the server cannot parse",
			engine:     dbtarget.ClickHouse2410,
			connection: "?format_avro_schema_registry_url=http://%5B::1&log_comment=x",
			step:       "INSERT INTO local_t VALUES ('a')",
			wantErr:    `(?s).*code: 1000, .*; ` + unreadableValue + `format_avro_schema_registry_url, log_comment\n.*`,
		},
		{
			name:       "26.11/a user memory limit, which moves the spill thresholds",
			engine:     dbtarget.ClickHouse,
			connection: "?max_memory_usage_for_user=150000000",
			step:       spilled,
			wantErr:    sessionSettingRefusal(`max_memory_usage_for_user = "150000000"`),
		},
		{
			name:       "24.10/a join limit, which moves the join to the disk",
			engine:     dbtarget.ClickHouse2410,
			connection: "?max_rows_in_join=10",
			step:       joined,
			wantErr:    sessionSettingRefusal(`max_rows_in_join = "10"`),
		},
		{
			name:       "26.11/a group limit, which turns off the top-K heap",
			engine:     dbtarget.ClickHouse,
			connection: "?max_rows_to_group_by=1000000",
			step:       topKeys,
			wantErr:    sessionSettingRefusal(`max_rows_to_group_by = "1000000"`),
		},
		{
			name:       "24.10/a setting this server does not know",
			engine:     dbtarget.ClickHouse2410,
			connection: "?insert_select_deduplicate=auto",
			step:       "INSERT INTO local_t VALUES ('a')",
			wantErr: `(?s).*code: 115, .*; the URL's query string names insert_select_deduplicate, a setting this ` +
				`server does not know: remove it from the URL.*`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			shadow := createdDevDialectDatabase(c, dbtarget.URL(c, test.engine), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			dir := writeStepDirectory(c, [][]string{
				{"CREATE TABLE local_t (s String) ENGINE = MergeTree ORDER BY s"},
				{test.step},
			})

			got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir(), Timeout: inlineDiskTimeout},
				"migrations", "checkpoint",
				"--migrations-dir", dir,
				"--shadow-db", shadow+test.connection,
				"--dry-run",
			)

			c.Assert(got.ExitCode, qt.Not(qt.Equals), 0, historyComment(got))
			c.Assert(got.Stderr, qt.Matches, test.wantErr)
		})
	}
}

// A setting of the shadow URL under which a statement succeeds while the
// server drops or defers its work is refused before the replay runs a
// statement, on a run that trusts its SQL too, like any setting that does more
// than bound or report the work. Each history fails as written: the INSERT's
// throwIf fires, or its second CSV row has a field too many. Under
// async_insert=1&wait_for_async_insert=0 the INSERT returns success and stores
// nothing, and under input_format_allow_errors_num=100 it stores the first row
// alone. async_insert is on by default on 26.11, so that line lists only
// wait_for_async_insert as changed.
func TestCheckpointShadowRefusesASettingThatHidesFailedWorkE2E(t *testing.T) {
	const (
		asyncInsert = "INSERT INTO local_t VALUES (toString(throwIf(1, 'x')))"
		badCSVRow   = "INSERT INTO local_t FORMAT CSV\n\"a\"\n\"b\",\"c\""
	)
	var (
		async2611Err = sessionSettingRefusal(`wait_for_async_insert = "0"`)
		async2410Err = sessionSettingRefusal(`async_insert = "1", wait_for_async_insert = "0"`)
		errorsErr    = sessionSettingRefusal(`input_format_allow_errors_num = "100"`)
	)
	trusted := []string{"PTAH_TRUST_REPLAY_SQL=1"}
	tests := []struct {
		name       string
		engine     dbtarget.Engine
		connection string
		insert     string
		env        []string
		wantErr    string
	}{
		{name: "26.11/an async insert that does not wait", engine: dbtarget.ClickHouse, connection: "?async_insert=1&wait_for_async_insert=0", insert: asyncInsert, wantErr: async2611Err},
		{name: "24.10/an async insert that does not wait", engine: dbtarget.ClickHouse2410, connection: "?async_insert=1&wait_for_async_insert=0", insert: asyncInsert, wantErr: async2410Err},
		{name: "26.11/rows dropped as errors", engine: dbtarget.ClickHouse, connection: "?input_format_allow_errors_num=100", insert: badCSVRow, wantErr: errorsErr},
		{name: "24.10/rows dropped as errors", engine: dbtarget.ClickHouse2410, connection: "?input_format_allow_errors_num=100", insert: badCSVRow, wantErr: errorsErr},
		{name: "26.11 trusted/an async insert that does not wait", engine: dbtarget.ClickHouse, connection: "?async_insert=1&wait_for_async_insert=0", insert: asyncInsert, env: trusted, wantErr: async2611Err},
		{name: "24.10 trusted/rows dropped as errors", engine: dbtarget.ClickHouse2410, connection: "?input_format_allow_errors_num=100", insert: badCSVRow, env: trusted, wantErr: errorsErr},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			shadow := createdDevDialectDatabase(c, dbtarget.URL(c, test.engine), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			dir := writeStepDirectory(c, [][]string{
				{"CREATE TABLE local_t (s String) ENGINE = MergeTree ORDER BY s"},
				{test.insert},
			})

			got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir(), Timeout: inlineDiskTimeout, Env: append(os.Environ(), test.env...)},
				"migrations", "checkpoint",
				"--migrations-dir", dir,
				"--shadow-db", shadow+test.connection,
				"--dry-run",
			)

			c.Assert(got.ExitCode, qt.Not(qt.Equals), 0, historyComment(got))
			c.Assert(got.Stderr, qt.Matches, test.wantErr)
			c.Assert(got.Stderr, qt.Not(qt.Matches), `(?s).*PTAH_TRUST_REPLAY_SQL.*`)
		})
	}
}

// The server's data starts on the line after the format name, past the
// spaces and tabs that follow it and a line feed, a carriage return and a line
// feed, or a carriage return alone, so a CSV payload that starts with U+FEFF
// there is data: the server skips the mark and inserts the rows. The replay
// reads the format's line alone, replays the history, and the history applied
// to a database stores the rows.
func TestCheckpointShadowReplaysABOMLedCSVE2E(t *testing.T) {
	const (
		lineFeed = "INSERT INTO people FORMAT CSV\n\ufeff1,\"a\"\n2,\"b\""
		loneCR   = "INSERT INTO people FORMAT CSV\r\ufeff1,\"lone-cr\""
	)
	tests := []struct {
		name   string
		engine dbtarget.Engine
		insert string
		want   []string
	}{
		{name: "26.11/a line feed", engine: dbtarget.ClickHouse, insert: lineFeed, want: []string{"1,a", "2,b"}},
		{name: "24.10/a line feed", engine: dbtarget.ClickHouse2410, insert: lineFeed, want: []string{"1,a", "2,b"}},
		{name: "26.11/a lone carriage return", engine: dbtarget.ClickHouse, insert: loneCR, want: []string{"1,lone-cr"}},
		{name: "24.10/a lone carriage return", engine: dbtarget.ClickHouse2410, insert: loneCR, want: []string{"1,lone-cr"}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			shadow := createdDevDialectDatabase(c, dbtarget.URL(c, test.engine), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			target := createdDevDialectDatabase(c, dbtarget.URL(c, test.engine), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			dir := writeStepDirectory(c, [][]string{
				{"CREATE TABLE people (id UInt64, name String) ENGINE = MergeTree ORDER BY id"},
				{test.insert},
			})

			got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()},
				"migrations", "checkpoint",
				"--migrations-dir", dir,
				"--shadow-db", shadow,
				"--dry-run",
			)
			up := runPtahIn(c, "migrations", "up", "--db-url", target, "--migrations-dir", dir)

			c.Assert(got.ExitCode, qt.Equals, 0, historyComment(got))
			c.Assert(up.ExitCode, qt.Equals, 0, historyComment(up))
			c.Assert(catalogReadBack(c, target, []string{"SELECT concat(toString(id), ',', name) FROM people ORDER BY id"}), qt.DeepEquals, [][]string{test.want})
		})
	}
}

// A plain dev connection replays on both lines and on the server with Keeper
// whose default profile sets database_replicated_allow_only_replicated_engine,
// and so does one whose query string sets only settings that bound or report
// the work: a limit the server's default leaves off, a limit below the
// server's default bound, and a log comment.
func TestCheckpointShadowReplaysOnABoundedConnectionE2E(t *testing.T) {
	const bounded = "?max_execution_time=60&max_partitions_per_insert_block=50&log_comment=x"
	tests := []struct {
		name       string
		engine     dbtarget.Engine
		connection string
	}{
		{name: "26.11/a plain connection", engine: dbtarget.ClickHouse},
		{name: "24.10/a plain connection", engine: dbtarget.ClickHouse2410},
		{name: "26.11 with Keeper/a plain connection", engine: dbtarget.ClickHouseKeeper},
		{name: "26.11/limits and a log comment", engine: dbtarget.ClickHouse, connection: bounded},
		{name: "24.10/limits and a log comment", engine: dbtarget.ClickHouse2410, connection: bounded},
		{name: "26.11 with Keeper/limits and a log comment", engine: dbtarget.ClickHouseKeeper, connection: bounded},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			shadow := createdDevDialectDatabase(c, dbtarget.URL(c, test.engine), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			dir := writeStepDirectory(c, [][]string{
				{"CREATE TABLE local_t (s String) ENGINE = MergeTree ORDER BY s"},
				{"INSERT INTO local_t VALUES ('a')"},
			})

			got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()},
				"migrations", "checkpoint",
				"--migrations-dir", dir,
				"--shadow-db", shadow+test.connection,
				"--dry-run",
			)

			c.Assert(got.ExitCode, qt.Equals, 0, historyComment(got))
		})
	}
}

// profileUser creates a settings profile that sets settings, and a user with
// it who holds every privilege on the database shadow names and may read the
// system tables the read after a run needs, drops both when the test ends,
// and returns shadow connected as that user: a user and a profile outlive the
// database.
func profileUser(c *qt.C, adminURL, shadow, settings string) string {
	c.Helper()
	admin := connectDevDialect(c, adminURL)
	database := databaseNameOf(c, shadow)
	name := "ptah_" + database
	for _, statement := range append([]string{
		"CREATE SETTINGS PROFILE " + name + " SETTINGS " + settings,
		"CREATE USER " + name + " IDENTIFIED BY '" + connectingRolePassword + "' SETTINGS PROFILE '" + name + "'",
		"GRANT ALL ON " + database + ".* TO " + name,
	}, catalogGrants(name)...) {
		_, err := admin.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
	}
	c.Cleanup(func() {
		_, userErr := admin.ExecContext(context.WithoutCancel(c.Context()), "DROP USER IF EXISTS "+name)
		_, profileErr := admin.ExecContext(context.WithoutCancel(c.Context()), "DROP SETTINGS PROFILE IF EXISTS "+name)
		c.Check(userErr, qt.IsNil)
		c.Check(profileErr, qt.IsNil)
	})
	return connectedAs(c, shadow, name)
}

// A settings profile of the dev connection's user that sets a setting outside
// the bounding families refuses the session as the URL's query string does,
// before the replay runs a statement.
func TestCheckpointShadowRefusesAProfileSettingE2E(t *testing.T) {
	tests := []struct {
		name   string
		engine dbtarget.Engine
	}{
		{name: "26.11", engine: dbtarget.ClickHouse},
		{name: "24.10", engine: dbtarget.ClickHouse2410},
		{name: "26.11 with Keeper", engine: dbtarget.ClickHouseKeeper},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			adminURL := dbtarget.URL(c, test.engine)
			shadow := createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			connection := profileUser(c, adminURL, shadow, "join_use_nulls = 1")
			dir := writeStepDirectory(c, [][]string{
				{"CREATE TABLE local_t (s String) ENGINE = MergeTree ORDER BY s"},
				{"INSERT INTO local_t VALUES ('a')"},
			})

			got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()},
				"migrations", "checkpoint",
				"--migrations-dir", dir,
				"--shadow-db", connection,
				"--dry-run",
			)

			c.Assert(got.ExitCode, qt.Not(qt.Equals), 0, historyComment(got))
			c.Assert(got.Stderr, qt.Matches, sessionSettingRefusal(`join_use_nulls = "1"`))
		})
	}
}

// A limit in the settings profile of the dev connection's user that stops the
// first read is reported with the places it can come from. The server does not
// say which one it is, so the error names the profile and the server's default
// where the URL sets no limit, and no setting the URL sends that is no limit.
func TestCheckpointShadowReportsAProfileLimitE2E(t *testing.T) {
	tests := []struct {
		name     string
		engine   dbtarget.Engine
		settings string
		wantErr  string
	}{
		{
			name:     "26.11/a time limit",
			engine:   dbtarget.ClickHouse,
			settings: "max_execution_time = 0.000001",
			wantErr:  `(?s).*code: 159, .*; a time limit in the settings of the connection's user, its roles or its profile or in the server's default stopped the read\n.*`,
		},
		{
			name:     "24.10/a time limit",
			engine:   dbtarget.ClickHouse2410,
			settings: "max_execution_time = 0.000001",
			wantErr:  `(?s).*code: 159, .*; a time limit in the settings of the connection's user, its roles or its profile or in the server's default stopped the read\n.*`,
		},
		{
			name:     "26.11/a limit on the query",
			engine:   dbtarget.ClickHouse,
			settings: "max_ast_elements = 1",
			wantErr:  `(?s).*code: 168, .*; a limit in the settings of the connection's user, its roles or its profile or in the server's default stopped the read\n.*`,
		},
		{
			name:     "24.10/a limit on the query",
			engine:   dbtarget.ClickHouse2410,
			settings: "max_ast_elements = 1",
			wantErr:  `(?s).*code: 168, .*; a limit in the settings of the connection's user, its roles or its profile or in the server's default stopped the read\n.*`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			adminURL := dbtarget.URL(c, test.engine)
			shadow := createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			connection := profileUser(c, adminURL, shadow, test.settings)
			dir := writeStepDirectory(c, [][]string{
				{"CREATE TABLE local_t (s String) ENGINE = MergeTree ORDER BY s"},
			})

			got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()},
				"migrations", "checkpoint",
				"--migrations-dir", dir,
				"--shadow-db", connection+"?log_comment=x",
				"--dry-run",
			)

			c.Assert(got.ExitCode, qt.Not(qt.Equals), 0, historyComment(got))
			c.Assert(got.Stderr, qt.Matches, test.wantErr)
		})
	}
}

// A settings profile that sets a setting to the server's default leaves the
// session under that default, and the server lists the setting as changed
// with it. The history replays: on the server with Keeper, whose default
// profile sets database_replicated_allow_only_replicated_engine to 1, a user's
// own profile that sets it back to 0 is the remedy the refusal gives.
func TestCheckpointShadowReplaysUnderAProfileAtTheDefaultsE2E(t *testing.T) {
	const atDefaults = "join_use_nulls = 0, flatten_nested = 1, database_replicated_allow_only_replicated_engine = 0"
	tests := []struct {
		name   string
		engine dbtarget.Engine
	}{
		{name: "26.11", engine: dbtarget.ClickHouse},
		{name: "24.10", engine: dbtarget.ClickHouse2410},
		{name: "26.11 with Keeper", engine: dbtarget.ClickHouseKeeper},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			adminURL := dbtarget.URL(c, test.engine)
			shadow := createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			connection := profileUser(c, adminURL, shadow, atDefaults)
			dir := writeStepDirectory(c, [][]string{
				{"CREATE TABLE local_t (s String) ENGINE = MergeTree ORDER BY s"},
				{"INSERT INTO local_t VALUES ('a')"},
			})

			got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()},
				"migrations", "checkpoint",
				"--migrations-dir", dir,
				"--shadow-db", connection,
				"--dry-run",
			)

			c.Assert(got.ExitCode, qt.Equals, 0, historyComment(got))
		})
	}
}

// A result limit bounds only Ptah's own reads, which grow with what the
// history creates, and a sort limit bounds Ptah's cleanup, which lists the
// objects with an ORDER BY. Measured over this history of 30 tables with a row
// in each: under max_result_rows = 10 on 24.10, and under each sort limit row
// below, Ptah's read of the shadow schema and the cleanup fail with code 396
// and every object stays. The session check refuses the limit before the
// history runs, so the database is left as it was.
func TestCheckpointShadowRefusesALimitThatLeavesResidueE2E(t *testing.T) {
	tests := []struct {
		name       string
		engine     dbtarget.Engine
		connection string
		listed     string
	}{
		{name: "26.11/a result row limit", engine: dbtarget.ClickHouse, connection: "?max_result_rows=1", listed: `max_result_rows = "1"`},
		{name: "24.10/a result row limit", engine: dbtarget.ClickHouse2410, connection: "?max_result_rows=10", listed: `max_result_rows = "10"`},
		{name: "24.10/a result byte limit", engine: dbtarget.ClickHouse2410, connection: "?max_result_bytes=10000", listed: `max_result_bytes = "10000"`},
		{name: "26.11/a sort row limit of 1", engine: dbtarget.ClickHouse, connection: "?max_rows_to_sort=1", listed: `max_rows_to_sort = "1"`},
		{name: "24.10/a sort row limit of 1", engine: dbtarget.ClickHouse2410, connection: "?max_rows_to_sort=1", listed: `max_rows_to_sort = "1"`},
		{name: "26.11/a sort row limit of 10", engine: dbtarget.ClickHouse, connection: "?max_rows_to_sort=10", listed: `max_rows_to_sort = "10"`},
		{name: "24.10/a sort row limit of 10", engine: dbtarget.ClickHouse2410, connection: "?max_rows_to_sort=10", listed: `max_rows_to_sort = "10"`},
		{name: "26.11/a sort byte limit", engine: dbtarget.ClickHouse, connection: "?max_bytes_to_sort=1000", listed: `max_bytes_to_sort = "1000"`},
		{name: "24.10/a sort byte limit", engine: dbtarget.ClickHouse2410, connection: "?max_bytes_to_sort=1000", listed: `max_bytes_to_sort = "1000"`},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			adminURL := dbtarget.URL(c, test.engine)
			shadow := createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			tables := make([]string, 0, 30)
			rows := make([]string, 0, 30)
			for index := range 30 {
				tables = append(tables, fmt.Sprintf("CREATE TABLE t%d (s String) ENGINE = MergeTree ORDER BY s", index))
				rows = append(rows, fmt.Sprintf("INSERT INTO t%d VALUES ('a')", index))
			}
			dir := writeStepDirectory(c, [][]string{tables, rows})

			got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()},
				"migrations", "checkpoint",
				"--migrations-dir", dir,
				"--shadow-db", shadow+test.connection,
				"--dry-run",
			)

			c.Assert(got.ExitCode, qt.Not(qt.Equals), 0, historyComment(got))
			c.Assert(got.Stderr, qt.Matches, `(?s).*the dev session changes settings from the server's defaults.*: `+test.listed+`;.*`)
			var left uint64
			err := connectDevDialect(c, adminURL).QueryRowContext(c.Context(),
				"SELECT count() FROM system.tables WHERE database = ?", databaseNameOf(c, shadow)).Scan(&left)
			c.Assert(err, qt.IsNil)
			c.Assert(left, qt.Equals, uint64(0))
		})
	}
}

// dropSizeHistory is a history of 30 tables with a row in each, and a
// materialized view that stores what one of them is given, in the storage Ptah
// gives a view, so a checkpoint writes it.
func dropSizeHistory() [][]string {
	tables := make([]string, 0, 31)
	rows := make([]string, 0, 30)
	for index := range 30 {
		tables = append(tables, fmt.Sprintf("CREATE TABLE t%d (s String) ENGINE = MergeTree ORDER BY s", index))
		rows = append(rows, fmt.Sprintf("INSERT INTO t%d VALUES ('a')", index))
	}
	tables = append(tables, "CREATE MATERIALIZED VIEW mv ENGINE = MergeTree ORDER BY tuple() AS SELECT s FROM t0")
	return [][]string{tables, rows}
}

// The cleanup lifts the limit on a dropped table's size on each DROP, so a
// value of the URL or of the settings profile, which a history's own DROP
// keeps, leaves nothing behind. Without the override the cleanup's DROP fails
// with code 359 under each row and every object stays. A value the server's
// configuration sets is lifted the same way, on the servers whose
// configuration sets max_table_size_to_drop and max_partition_size_to_drop to
// 1: a checkpoint of tables, views and materialized views holding rows leaves
// nothing, where the same run without the override fails at the drop of the
// revision table with code 359 and leaves every object.
func TestCheckpointShadowLiftsATableDropSizeE2E(t *testing.T) {
	tests := []struct {
		name       string
		engine     dbtarget.Engine
		connection string
		profile    string
	}{
		{name: "26.11/a table drop size of 1 in the URL", engine: dbtarget.ClickHouse, connection: "?max_table_size_to_drop=1"},
		{name: "24.10/a table drop size of 1 in the URL", engine: dbtarget.ClickHouse2410, connection: "?max_table_size_to_drop=1"},
		{name: "26.11/a table drop size of 1000 in the URL", engine: dbtarget.ClickHouse, connection: "?max_table_size_to_drop=1000"},
		{name: "24.10/a table drop size of 1000 in the URL", engine: dbtarget.ClickHouse2410, connection: "?max_table_size_to_drop=1000"},
		{name: "26.11/a table drop size of 1 in the profile", engine: dbtarget.ClickHouse, profile: "max_table_size_to_drop = 1"},
		{name: "24.10/a table drop size of 1 in the profile", engine: dbtarget.ClickHouse2410, profile: "max_table_size_to_drop = 1"},
		{name: "26.11/both drop sizes of 1 in the server's configuration", engine: dbtarget.ClickHouseDropLimit},
		{name: "24.10/both drop sizes of 1 in the server's configuration", engine: dbtarget.ClickHouse2410DropLimit},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			adminURL := dbtarget.URL(c, test.engine)
			shadow := createdDevDialectDatabase(c, adminURL, limitedDropDatabase, renameInPath)
			connection := profileUserURL(c, adminURL, shadow, test.profile)
			dir := writeStepDirectory(c, dropSizeHistory())

			got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()},
				"migrations", "checkpoint",
				"--migrations-dir", dir,
				"--shadow-db", connection+test.connection,
				"--dry-run",
			)

			c.Assert(got.ExitCode, qt.Equals, 0, historyComment(got))
			var left uint64
			err := connectDevDialect(c, adminURL).QueryRowContext(c.Context(),
				"SELECT count() FROM system.tables WHERE database = ?", databaseNameOf(c, shadow)).Scan(&left)
			c.Assert(err, qt.IsNil)
			c.Assert(left, qt.Equals, uint64(0))
		})
	}
}

// profileUserURL is [profileUser] where settings is not empty, and shadow
// where it is, so a row with no profile creates no user.
func profileUserURL(c *qt.C, adminURL, shadow, settings string) string {
	c.Helper()
	if settings == "" {
		return shadow
	}
	return profileUser(c, adminURL, shadow, settings)
}

// A dev user that cannot drop what the run creates in the dev database is
// refused before the history runs, and the database stays empty: one granted
// CREATE, INSERT and SELECT on it but no DROP, and one whose role holds the
// DROP privileges but is not a default role, so it is not current in the
// run's session. 26.11 asks with CHECK GRANT; 24.10 has none, and the check
// reads the statements SHOW GRANTS prints for the user and its enabled roles.
// The refusal names a role that is not enabled with SET DEFAULT ROLE. Without
// the check the replay creates the revision tables and the history's table,
// the cleanup after it fails with code 497, and the tables stay.
func TestCheckpointShadowRefusesAUserThatCannotDropE2E(t *testing.T) {
	const refused = "(?s).*the dev connection's user cannot drop what the run creates in database `{db}`, and the " +
		"cleanup after the run drops every table, view and dictionary there; grant .*"
	tests := []struct {
		name    string
		engine  dbtarget.Engine
		grants  []string
		wantErr string
	}{
		{name: "26.11/no DROP", engine: dbtarget.ClickHouse, grants: dropLessUser, wantErr: refused},
		{name: "24.10/no DROP", engine: dbtarget.ClickHouse2410, grants: dropLessUser, wantErr: refused},
		{
			name: "26.11/a role that is not a default role", engine: dbtarget.ClickHouse,
			grants:  append(slices.Clone(dropRoleUser), "SET DEFAULT ROLE NONE TO {user}"),
			wantErr: refused + "; the user holds `{role}`, which is not enabled: SET DEFAULT ROLE `{role}` TO `{user}` enables it in every session.*",
		},
		{
			name: "24.10/a role that is not a default role", engine: dbtarget.ClickHouse2410,
			grants:  append(slices.Clone(dropRoleUser), "SET DEFAULT ROLE NONE TO {user}"),
			wantErr: refused + "; the user holds `{role}`, which is not enabled: SET DEFAULT ROLE `{role}` TO `{user}` enables it in every session.*",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			adminURL := dbtarget.URL(c, test.engine)
			shadow := createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			names := grantedDevUser(c, adminURL, databaseNameOf(c, shadow), test.grants)
			dir := writeStepDirectory(c, [][]string{{"CREATE TABLE t (x UInt64) ENGINE = MergeTree ORDER BY x"}})

			got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()},
				"migrations", "checkpoint", "--migrations-dir", dir, "--shadow-db", connectedAs(c, shadow, names.Replace("{user}")), "--dry-run")

			c.Assert(got.ExitCode, qt.Not(qt.Equals), 0, historyComment(got))
			c.Assert(got.Stderr, qt.Matches, names.Replace(test.wantErr))
			c.Assert(catalogReadBack(c, adminURL, []string{
				"SELECT name FROM system.tables WHERE database = '" + databaseNameOf(c, shadow) + "'",
			}), qt.DeepEquals, [][]string{{}})
		})
	}
}

// A dev user that can drop what the run creates passes the check on both
// lines, with and without a drop limit: the checkpoint replays its history
// and the cleanup after it leaves the database empty. One user's default role
// holds the DROP privileges; on 24.10 they are read from SHOW GRANTS FOR the
// role, which enabledRoles() names. The other holds DROP on every database,
// revokes it on the dev database, and holds it there again through its
// default role: the server gives a session what the user holds and what each
// enabled role holds, so the user's revoke takes nothing from the role, and
// the 24.10 check reads each grantee on its own. Pooled into one set, the
// revoke cancels the role's grant and the session is refused. Each user also
// holds ALTER UPDATE, which the replay records each migration's state with,
// and may read the system tables the read after the run needs.
func TestCheckpointShadowAcceptsAUserWhoseDefaultRoleCanDropE2E(t *testing.T) {
	defaultRole := append(slices.Concat(dropRoleUser, catalogReader),
		"GRANT ALTER UPDATE ON {db}.* TO {user}", "SET DEFAULT ROLE {role} TO {user}")
	revokedThenRole := slices.Concat([]string{
		"CREATE ROLE {role}",
		"GRANT DROP TABLE, DROP VIEW, DROP DICTIONARY ON {db}.* TO {role}",
		"CREATE USER {user} IDENTIFIED BY '" + connectingRolePassword + "'",
		"GRANT CREATE, INSERT, SELECT, ALTER UPDATE ON {db}.* TO {user}",
		"GRANT DROP ON *.* TO {user}",
		"REVOKE DROP TABLE, DROP VIEW, DROP DICTIONARY ON {db}.* FROM {user}",
		"GRANT {role} TO {user}",
		"SET DEFAULT ROLE {role} TO {user}",
	}, catalogReader)
	tests := []struct {
		name   string
		engine dbtarget.Engine
		grants []string
	}{
		{name: "26.11/a default role", engine: dbtarget.ClickHouse, grants: defaultRole},
		{name: "24.10/a default role", engine: dbtarget.ClickHouse2410, grants: defaultRole},
		{name: "26.11 with a drop limit/a default role", engine: dbtarget.ClickHouseDropLimit, grants: defaultRole},
		{name: "24.10 with a drop limit/a default role", engine: dbtarget.ClickHouse2410DropLimit, grants: defaultRole},
		{name: "26.11/a revoke of the user and a default role", engine: dbtarget.ClickHouse, grants: revokedThenRole},
		{name: "24.10/a revoke of the user and a default role", engine: dbtarget.ClickHouse2410, grants: revokedThenRole},
		{name: "26.11 with a drop limit/a revoke of the user and a default role", engine: dbtarget.ClickHouseDropLimit, grants: revokedThenRole},
		{name: "24.10 with a drop limit/a revoke of the user and a default role", engine: dbtarget.ClickHouse2410DropLimit, grants: revokedThenRole},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			adminURL := dbtarget.URL(c, test.engine)
			shadow := createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			names := grantedDevUser(c, adminURL, databaseNameOf(c, shadow), test.grants)
			dir := writeStepDirectory(c, [][]string{{"CREATE TABLE t (x UInt64) ENGINE = MergeTree ORDER BY x"}})

			got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()},
				"migrations", "checkpoint", "--migrations-dir", dir, "--shadow-db", connectedAs(c, shadow, names.Replace("{user}")), "--dry-run")

			c.Assert(got.ExitCode, qt.Equals, 0, historyComment(got))
			c.Assert(catalogReadBack(c, adminURL, []string{
				"SELECT name FROM system.tables WHERE database = '" + databaseNameOf(c, shadow) + "'",
			}), qt.DeepEquals, [][]string{{}})
		})
	}
}

// On 24.10 the check reads the grant statements SHOW GRANTS prints, and a * in
// them is a pattern only outside backquotes: the server prints `dev-*`.* for
// the database named dev-*, and `dev-`*.* for every database beginning with
// dev-. The dev database here is named with a dash, so the server quotes it.
// A user whose DROP privileges name the database `<dev>-*` cannot drop in the
// dev database, and neither can one whose DROP on every database is revoked
// on the pattern `<dev>-`*; both are refused before the history runs, on both
// lines and with a drop limit, and the database stays empty. Read as a
// pattern, the first passes the check and the second's revoke is lost: the
// replay runs, the cleanup fails with code 497, and the history's tables stay.
func TestCheckpointShadowRefusesAQuotedGrantThatCannotDropE2E(t *testing.T) {
	const refused = "(?s).*the dev connection's user cannot drop what the run creates in database `{db}`, and the " +
		"cleanup after the run drops every table, view and dictionary there; grant .*"
	quotedName := slices.Concat(quotedDevUser, []string{"GRANT DROP TABLE, DROP VIEW, DROP DICTIONARY ON `{dbstem}*`.* TO {user}"})
	quotedRevoke := slices.Concat(quotedDevUser, []string{"GRANT DROP ON *.* TO {user}", "REVOKE DROP TABLE ON `{dbstem}`*.* FROM {user}"})
	tests := []struct {
		name   string
		engine dbtarget.Engine
		grants []string
	}{
		{name: "26.11/a database named with a star", engine: dbtarget.ClickHouse, grants: quotedName},
		{name: "24.10/a database named with a star", engine: dbtarget.ClickHouse2410, grants: quotedName},
		{name: "24.10 with a drop limit/a database named with a star", engine: dbtarget.ClickHouse2410DropLimit, grants: quotedName},
		{name: "26.11/a revoke on a pattern with a quoted prefix", engine: dbtarget.ClickHouse, grants: quotedRevoke},
		{name: "24.10/a revoke on a pattern with a quoted prefix", engine: dbtarget.ClickHouse2410, grants: quotedRevoke},
		{name: "24.10 with a drop limit/a revoke on a pattern with a quoted prefix", engine: dbtarget.ClickHouse2410DropLimit, grants: quotedRevoke},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			adminURL := dbtarget.URL(c, test.engine)
			shadow := dashedDevDatabase(c, adminURL)
			names := grantedDevUser(c, adminURL, databaseNameOf(c, shadow), test.grants)
			dir := writeStepDirectory(c, [][]string{{"CREATE TABLE t (x UInt64) ENGINE = MergeTree ORDER BY x"}})

			got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()},
				"migrations", "checkpoint", "--migrations-dir", dir, "--shadow-db", connectedAs(c, shadow, names.Replace("{user}")), "--dry-run")

			c.Assert(got.ExitCode, qt.Not(qt.Equals), 0, historyComment(got))
			c.Assert(got.Stderr, qt.Matches, names.Replace(refused))
			c.Assert(catalogReadBack(c, adminURL, []string{
				"SELECT name FROM system.tables WHERE database = '" + databaseNameOf(c, shadow) + "'",
			}), qt.DeepEquals, [][]string{{}})
		})
	}
}

// The server escapes inside backquotes with a backslash and never doubles a
// backquote: on 24.10 and 26.11 SHOW GRANTS prints the database <dev>\x as
// `<dev>\\x`. A user whose DROP on every database is revoked on such a dev
// database is refused before the history runs, on both lines, and the
// database stays empty. Read with the escape kept, the 24.10 check finds the
// revoke on another database: the replay runs, the cleanup fails with code
// 497, and the history's tables stay.
func TestCheckpointShadowRefusesARevokeOnAnEscapedNameE2E(t *testing.T) {
	escapedRevoke := slices.Concat(quotedDevUser, []string{"GRANT DROP ON *.* TO {user}", "REVOKE DROP TABLE ON {dbq}.* FROM {user}"})
	tests := []struct {
		name   string
		engine dbtarget.Engine
	}{
		{name: "26.11", engine: dbtarget.ClickHouse},
		{name: "24.10", engine: dbtarget.ClickHouse2410},
		{name: "24.10 with a drop limit", engine: dbtarget.ClickHouse2410DropLimit},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			adminURL := dbtarget.URL(c, test.engine)
			shadow := suffixedDevDatabase(c, adminURL, `\x`)
			names := grantedDevUser(c, adminURL, databaseNameOf(c, shadow), escapedRevoke)
			dir := writeStepDirectory(c, [][]string{{"CREATE TABLE t (x UInt64) ENGINE = MergeTree ORDER BY x"}})

			got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()},
				"migrations", "checkpoint", "--migrations-dir", dir, "--shadow-db", connectedAs(c, shadow, names.Replace("{user}")), "--dry-run")

			c.Assert(got.ExitCode, qt.Not(qt.Equals), 0, historyComment(got))
			c.Assert(got.Stderr, qt.Contains, names.Replace("the dev connection's user cannot drop what the run creates in database {dbq}, "+
				"and the cleanup after the run drops every table, view and dictionary there; grant SHOW DATABASES, SHOW TABLES, DROP TABLE, DROP DICTIONARY on {dbq}.*"))
			c.Assert(catalogReadBack(c, adminURL, []string{
				"SELECT name FROM system.tables WHERE database = " + clickHouseString(databaseNameOf(c, shadow)),
			}), qt.DeepEquals, [][]string{{}})
		})
	}
}

// A user that can drop what the run creates passes the check, on both lines,
// and the checkpoint replays a history of a table, a view and a materialized
// view and cleans up after it, when:
//   - its DROP privileges name a dev database named with a backslash, which
//     the server prints escaped; read with the escape kept, the grant names
//     another database and 24.10 refuses the user;
//   - its DROP on every database is revoked on a database named with a
//     backquote, which the server prints escaped; read with the escaped
//     backquote ending the name, the revoke cannot be read, takes every DROP
//     privilege, and 24.10 refuses the user;
//   - its DROP VIEW on the dev database is revoked: the server drops a plain
//     and a materialized view for a user that holds DROP TABLE there, so
//     asking for DROP VIEW refuses a user whose cleanup runs.
func TestCheckpointShadowAcceptsAUserWhoseGrantsReadAsTheServerReadsThemE2E(t *testing.T) {
	escapedGrant := slices.Concat(quotedDevUser, []string{"GRANT DROP TABLE, DROP DICTIONARY ON {dbq}.* TO {user}"})
	escapedRevoke := slices.Concat(quotedDevUser, []string{"GRANT DROP ON *.* TO {user}", "REVOKE DROP TABLE ON `{db}\\`b`.* FROM {user}"})
	viewRevoke := slices.Concat(quotedDevUser, []string{"GRANT DROP ON *.* TO {user}", "REVOKE DROP VIEW ON {dbq}.* FROM {user}"})
	tests := []struct {
		name   string
		engine dbtarget.Engine
		suffix string
		grants []string
	}{
		{name: "26.11/a grant on a database named with a backslash", engine: dbtarget.ClickHouse, suffix: `\x`, grants: escapedGrant},
		{name: "24.10/a grant on a database named with a backslash", engine: dbtarget.ClickHouse2410, suffix: `\x`, grants: escapedGrant},
		{name: "26.11/a revoke on a database named with a backquote", engine: dbtarget.ClickHouse, grants: escapedRevoke},
		{name: "24.10/a revoke on a database named with a backquote", engine: dbtarget.ClickHouse2410, grants: escapedRevoke},
		{name: "26.11/a revoke of DROP VIEW", engine: dbtarget.ClickHouse, grants: viewRevoke},
		{name: "24.10/a revoke of DROP VIEW", engine: dbtarget.ClickHouse2410, grants: viewRevoke},
		{name: "24.10 with a drop limit/a revoke of DROP VIEW", engine: dbtarget.ClickHouse2410DropLimit, grants: viewRevoke},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			adminURL := dbtarget.URL(c, test.engine)
			shadow := suffixedDevDatabase(c, adminURL, test.suffix)
			names := grantedDevUser(c, adminURL, databaseNameOf(c, shadow), test.grants)
			dir := writeStepDirectory(c, [][]string{{
				"CREATE TABLE t (x UInt64) ENGINE = MergeTree ORDER BY x",
				"CREATE TABLE t2 (x UInt64) ENGINE = MergeTree ORDER BY x",
				"CREATE VIEW v AS SELECT x FROM t",
				"CREATE MATERIALIZED VIEW mv TO t2 AS SELECT x FROM t",
			}})

			got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()},
				"migrations", "checkpoint", "--migrations-dir", dir, "--shadow-db", connectedAs(c, shadow, names.Replace("{user}")), "--dry-run")

			c.Assert(got.ExitCode, qt.Equals, 0, historyComment(got))
			c.Assert(catalogReadBack(c, adminURL, []string{
				"SELECT name FROM system.tables WHERE database = " + clickHouseString(databaseNameOf(c, shadow)),
			}), qt.DeepEquals, [][]string{{}})
		})
	}
}

// The refusal of a user whose DROP role is not a default role names the
// statement that enables it, and that statement keeps the default role the
// user creates its tables with: SET DEFAULT ROLE replaces the user's default
// roles, so naming the idle role alone would leave the next run without
// CREATE. Run as given, the statement lets the next checkpoint replay its
// history and clean up after it, on both lines.
func TestCheckpointShadowRemedyKeepsTheDefaultRolesE2E(t *testing.T) {
	const remedy = "SET DEFAULT ROLE `{role2}`, `{role}` TO `{user}`"
	tests := []struct {
		name   string
		engine dbtarget.Engine
	}{
		{name: "26.11", engine: dbtarget.ClickHouse},
		{name: "24.10", engine: dbtarget.ClickHouse2410},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			adminURL := dbtarget.URL(c, test.engine)
			shadow := createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			names := grantedDevUser(c, adminURL, databaseNameOf(c, shadow), slices.Concat([]string{
				"CREATE ROLE {role}",
				"GRANT DROP TABLE, DROP VIEW, DROP DICTIONARY ON {db}.* TO {role}",
				"CREATE ROLE {role2}",
				"GRANT CREATE, INSERT, SELECT, ALTER UPDATE ON {db}.* TO {role2}",
				"CREATE USER {user} IDENTIFIED BY '" + connectingRolePassword + "'",
				"GRANT {role}, {role2} TO {user}",
				"SET DEFAULT ROLE {role2} TO {user}",
			}, catalogReader))
			dir := writeStepDirectory(c, [][]string{{"CREATE TABLE t (x UInt64) ENGINE = MergeTree ORDER BY x"}})
			shadowAsUser := connectedAs(c, shadow, names.Replace("{user}"))

			refused := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()},
				"migrations", "checkpoint", "--migrations-dir", dir, "--shadow-db", shadowAsUser, "--dry-run")
			_, err := connectDevDialect(c, adminURL).ExecContext(c.Context(), names.Replace(remedy))
			c.Assert(err, qt.IsNil)
			replayed := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()},
				"migrations", "checkpoint", "--migrations-dir", dir, "--shadow-db", shadowAsUser, "--dry-run")

			c.Assert(refused.ExitCode, qt.Not(qt.Equals), 0, historyComment(refused))
			c.Assert(refused.Stderr, qt.Contains, names.Replace("; the user holds `{role}`, which is not enabled: "+remedy+
				" enables it in every session and keeps the default roles the user has"))
			c.Assert(replayed.ExitCode, qt.Equals, 0, historyComment(replayed))
			c.Assert(catalogReadBack(c, adminURL, []string{
				"SELECT name FROM system.tables WHERE database = '" + databaseNameOf(c, shadow) + "'",
			}), qt.DeepEquals, [][]string{{}})
		})
	}
}

// A dev user that may not read system.data_skipping_indices and
// system.view_refreshes is refused before the history runs, and the database
// stays empty: the read after the run takes skipping indexes and refresh
// schedules from them. Without the check the checkpoint refuses only after the
// history ran, when the read reports both as unknown.
func TestCheckpointShadowRefusesAUserThatCannotReadTheCatalogE2E(t *testing.T) {
	const refused = "(?s).*the dev connection's user may not read system.data_skipping_indices and " +
		"system.view_refreshes \\(code 497\\), from which Ptah reads the skipping indexes and refresh schedules of what " +
		"the run creates;.* grant SELECT on system.data_skipping_indices and system.view_refreshes to that user.*"
	tests := []struct {
		name   string
		engine dbtarget.Engine
	}{
		{name: "26.11", engine: dbtarget.ClickHouse},
		{name: "24.10", engine: dbtarget.ClickHouse2410},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			adminURL := dbtarget.URL(c, test.engine)
			shadow := createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			names := grantedDevUser(c, adminURL, databaseNameOf(c, shadow), dropUser)
			dir := writeStepDirectory(c, [][]string{{indexedTable}})

			got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()},
				"migrations", "checkpoint", "--migrations-dir", dir, "--shadow-db", connectedAs(c, shadow, names.Replace("{user}")), "--dry-run")

			c.Assert(got.ExitCode, qt.Not(qt.Equals), 0, historyComment(got))
			c.Assert(got.Stderr, qt.Matches, refused)
			c.Assert(catalogReadBack(c, adminURL, []string{
				"SELECT name FROM system.tables WHERE database = '" + databaseNameOf(c, shadow) + "'",
			}), qt.DeepEquals, [][]string{{}})
		})
	}
}

// A replay whose result nothing reads back does not probe the system tables
// the read after a run needs. On 26.11, `migrations validate --dev-url`,
// `migrations lint --dev-url` and compat `migrate validate --dev-url` replay a
// history with a skipping index for a user that holds what the replay and its
// cleanup need on the dev database, plus SHOW DATABASES and SHOW TABLES on
// every database, and no privilege on a system table: each exits 0 and leaves
// the database empty. With the probe run for every replay, each refuses that
// user. 24.10 is not a row: these verbs run the database-realm cleanup, which
// needs CHECK GRANT, and 24.10 refuses them for every user.
func TestDevReplayThatReadsNothingBackAcceptsAUserThatCannotReadTheCatalogE2E(t *testing.T) {
	tests := []struct {
		name    string
		program clirun.Target
		args    []string
	}{
		{name: "migrations validate", program: clirun.Ptah, args: []string{"migrations", "validate", "--migrations-dir", "{dir}", "--dev-url", "{dev}"}},
		{name: "migrations lint", program: clirun.Ptah, args: []string{"migrations", "lint", "--migrations-dir", "{dir}", "--dev-url", "{dev}"}},
		{name: "compat migrate validate", program: clirun.Compat, args: []string{"migrate", "validate", "--dir", "file://{dir}", "--dev-url", "{dev}"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			adminURL := dbtarget.URL(c, dbtarget.ClickHouse)
			shadow := createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			names := grantedDevUser(c, adminURL, databaseNameOf(c, shadow), slices.Concat(dropUser, catalogLister))
			dir := writeHashedAtlasHistory(c, indexedTable+";\n")
			args := strings.NewReplacer("{dir}", filepath.ToSlash(dir), "{dev}", connectedAs(c, shadow, names.Replace("{user}")))

			got := clirun.Run(c, test.program, clirun.Options{Dir: c.TempDir()}, replacedArgs(args, test.args)...)

			c.Assert(got.ExitCode, qt.Equals, 0, historyComment(got))
			c.Assert(catalogReadBack(c, adminURL, []string{
				"SELECT name FROM system.tables WHERE database = '" + databaseNameOf(c, shadow) + "'",
			}), qt.DeepEquals, [][]string{{}})
		})
	}
}

// A replay whose result is read back keeps the probe. Compat `migrate diff
// --dev-url` replays the directory on the dev database and reads the result to
// diff it against the desired schema, so for the user of
// [TestDevReplayThatReadsNothingBackAcceptsAUserThatCannotReadTheCatalogE2E] it
// is refused before the history runs, naming both system tables, and the
// database stays empty. Without the probe the read leaves the skipping index
// out, the diff plans `ALTER TABLE t ADD INDEX s_bf` again for an index the
// directory already creates, and the command exits 0.
func TestDevReplayThatReadsTheResultBackRefusesAUserThatCannotReadTheCatalogE2E(t *testing.T) {
	c := qt.New(t)
	adminURL := dbtarget.URL(c, dbtarget.ClickHouse)
	shadow := createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
	names := grantedDevUser(c, adminURL, databaseNameOf(c, shadow), slices.Concat(dropUser, catalogLister))
	dir := writeHashedAtlasHistory(c, indexedTable+";\n")
	desired := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(desired, []byte(indexedTable+";\n"), 0o600), qt.IsNil)

	got := clirun.Run(c, clirun.Compat, clirun.Options{Dir: c.TempDir()}, "migrate", "diff",
		"--dir", "file://"+filepath.ToSlash(dir), "--to", "file://"+filepath.ToSlash(desired),
		"--dev-url", connectedAs(c, shadow, names.Replace("{user}")))

	c.Assert(got.ExitCode, qt.Not(qt.Equals), 0, historyComment(got))
	c.Assert(got.Stderr, qt.Contains, "the dev connection's user may not read system.data_skipping_indices and system.view_refreshes (code 497)")
	c.Assert(catalogReadBack(c, adminURL, []string{
		"SELECT name FROM system.tables WHERE database = '" + databaseNameOf(c, shadow) + "'",
	}), qt.DeepEquals, [][]string{{}})
}

// The same user's checkpoint reads the replayed schema back, so it is refused
// before the history runs, on 26.11 and 24.10, and the database stays empty.
func TestCheckpointShadowRefusesAListingUserThatCannotReadTheCatalogE2E(t *testing.T) {
	tests := []struct {
		name   string
		engine dbtarget.Engine
	}{
		{name: "26.11", engine: dbtarget.ClickHouse},
		{name: "24.10", engine: dbtarget.ClickHouse2410},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			adminURL := dbtarget.URL(c, test.engine)
			shadow := createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			names := grantedDevUser(c, adminURL, databaseNameOf(c, shadow), slices.Concat(dropUser, catalogLister))
			dir := writeStepDirectory(c, [][]string{{indexedTable}})

			got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()},
				"migrations", "checkpoint", "--migrations-dir", dir, "--shadow-db", connectedAs(c, shadow, names.Replace("{user}")), "--dry-run")

			c.Assert(got.ExitCode, qt.Not(qt.Equals), 0, historyComment(got))
			c.Assert(got.Stderr, qt.Contains, "the dev connection's user may not read system.data_skipping_indices and system.view_refreshes (code 497)")
			c.Assert(catalogReadBack(c, adminURL, []string{
				"SELECT name FROM system.tables WHERE database = '" + databaseNameOf(c, shadow) + "'",
			}), qt.DeepEquals, [][]string{{}})
		})
	}
}

// catalogLister grants the user SHOW DATABASES and SHOW TABLES on every
// database, which lets it list every database and table and read no system
// table it is refused otherwise.
var catalogLister = []string{"GRANT SHOW DATABASES, SHOW TABLES ON *.* TO {user}"}

// writeHashedAtlasHistory writes an Atlas-format directory of one migration
// holding body, with its atlas.sum, and returns its path.
func writeHashedAtlasHistory(c *qt.C, body string) string {
	c.Helper()
	dir := c.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, "20260101000000_init.sql"), []byte(body), 0o600), qt.IsNil)
	sum, err := atlascompat.ComputeSum(os.DirFS(dir), migrationfile.DirFormatAtlas)
	c.Assert(err, qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, atlascompat.AtlasSumFileName), sum.Bytes(), 0o600), qt.IsNil)
	return dir
}

// replacedArgs is args with each one passed through names.
func replacedArgs(names *strings.Replacer, args []string) []string {
	replaced := make([]string, len(args))
	for i, arg := range args {
		replaced[i] = names.Replace(arg)
	}
	return replaced
}

// A dev user granted SELECT on the system tables the read after a run needs
// gets a checkpoint that carries the history's skipping index, on both lines
// and with a drop limit.
func TestCheckpointShadowKeepsTheSkippingIndexOfAUserThatReadsTheCatalogE2E(t *testing.T) {
	tests := []struct {
		name   string
		engine dbtarget.Engine
	}{
		{name: "26.11", engine: dbtarget.ClickHouse},
		{name: "24.10", engine: dbtarget.ClickHouse2410},
		{name: "26.11 with a drop limit", engine: dbtarget.ClickHouseDropLimit},
		{name: "24.10 with a drop limit", engine: dbtarget.ClickHouse2410DropLimit},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			adminURL := dbtarget.URL(c, test.engine)
			shadow := createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			names := grantedDevUser(c, adminURL, databaseNameOf(c, shadow), slices.Concat(dropUser, catalogReader))
			dir := writeStepDirectory(c, [][]string{{indexedTable}})

			got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()},
				"migrations", "checkpoint", "--migrations-dir", dir, "--shadow-db", connectedAs(c, shadow, names.Replace("{user}")), "--dry-run")

			c.Assert(got.ExitCode, qt.Equals, 0, historyComment(got))
			c.Assert(got.Stdout, qt.Contains, "ADD INDEX `s_bf` `s` TYPE bloom_filter(0.01) GRANULARITY 2")
			c.Assert(catalogReadBack(c, adminURL, []string{
				"SELECT name FROM system.tables WHERE database = '" + databaseNameOf(c, shadow) + "'",
			}), qt.DeepEquals, [][]string{{}})
		})
	}
}

// A checkpoint writes the read after the run as the schema the history
// leaves, so a dev user the server refuses one of the system tables that read
// needs is refused after the history runs, naming each part the read could
// not establish and the tables to grant SELECT on, and the database is left
// empty. Measured on 24.10 and 26.11, such a user's checkpoint without the
// refusal exits 0: without the access catalog it leaves out the role the
// history creates and its grant, without system.row_policies the row policies, and on 26.11
// without system.resources and system.workloads the workload entities.
func TestCheckpointShadowRefusesAReadThatLeavesAPartUnknownE2E(t *testing.T) {
	const prefix = "(?s).*checkpoint generation failed: read shadow schema: clickhouse: a snapshot of the database " +
		"would leave out what the read could not establish: "
	indexReader := []string{
		"GRANT SELECT ON system.data_skipping_indices TO {user}",
		"GRANT SELECT ON system.view_refreshes TO {user}",
	}
	accessReader := []string{
		"GRANT SELECT ON system.grants TO {user}",
		"GRANT SELECT ON system.roles TO {user}",
		"GRANT SELECT ON system.role_grants TO {user}",
	}
	workloadReader := []string{
		"GRANT SELECT ON system.resources TO {user}",
		"GRANT SELECT ON system.workloads TO {user}",
	}
	policyReader := []string{"GRANT SELECT ON system.row_policies TO {user}"}
	const roles = "the roles, their grants and their memberships \\(the account may not read the access catalog; " +
		"grant SELECT on system.grants, system.roles and system.role_grants to the connection's user\\)"
	const policies = "the row policies \\(the account may not read system.row_policies; " +
		"grant SELECT on system.row_policies to the connection's user\\)"
	const workloads = "the workload entities \\(the account sees 0 of system.resources and system.workloads in " +
		"system.tables, which lists a system table only to an account granted it; " +
		"grant SELECT on system.resources and system.workloads to the connection's user\\)"
	tests := []struct {
		name    string
		engine  dbtarget.Engine
		grants  []string
		refused string
	}{
		{name: "26.11/the access catalog", engine: dbtarget.ClickHouse,
			grants: slices.Concat(roleCreator, indexReader, policyReader, workloadReader), refused: prefix + roles + "$"},
		{name: "24.10/the access catalog", engine: dbtarget.ClickHouse2410,
			grants: slices.Concat(roleCreator, indexReader, policyReader), refused: prefix + roles + "$"},
		{name: "26.11/row policies", engine: dbtarget.ClickHouse,
			grants: slices.Concat(roleCreator, indexReader, accessReader, workloadReader), refused: prefix + policies + "$"},
		{name: "24.10/row policies", engine: dbtarget.ClickHouse2410,
			grants: slices.Concat(roleCreator, indexReader, accessReader), refused: prefix + policies + "$"},
		{name: "26.11/workload entities", engine: dbtarget.ClickHouse,
			grants: slices.Concat(roleCreator, indexReader, accessReader, policyReader), refused: prefix + workloads + "$"},
		{name: "26.11/every part", engine: dbtarget.ClickHouse,
			grants: slices.Concat(roleCreator, indexReader), refused: prefix + policies + ", " + workloads + " and " + roles + "$"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			adminURL := dbtarget.URL(c, test.engine)
			shadow := createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			names := grantedDevUser(c, adminURL, databaseNameOf(c, shadow), test.grants)
			dir := writeStepDirectory(c, [][]string{{indexedTable, names.Replace("CREATE ROLE {role2}"), names.Replace("GRANT SELECT ON t TO {role2}")}})

			got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir(), Env: append(os.Environ(), "PTAH_TRUST_REPLAY_SQL=1")},
				"migrations", "checkpoint", "--migrations-dir", dir, "--shadow-db", connectedAs(c, shadow, names.Replace("{user}")), "--dry-run")

			c.Assert(got.ExitCode, qt.Equals, 2, historyComment(got))
			c.Assert(strings.TrimSpace(got.Stderr), qt.Matches, test.refused)
			c.Assert(catalogReadBack(c, adminURL, []string{
				"SELECT name FROM system.tables WHERE database = '" + databaseNameOf(c, shadow) + "'",
			}), qt.DeepEquals, [][]string{{}})
		})
	}
}

// A dev user that may read every system table the read after a run needs gets
// a checkpoint that carries the role the history creates and its grant, on
// both lines.
func TestCheckpointShadowCarriesTheRoleOfAUserThatReadsTheCatalogE2E(t *testing.T) {
	tests := []struct {
		name   string
		engine dbtarget.Engine
	}{
		{name: "26.11", engine: dbtarget.ClickHouse},
		{name: "24.10", engine: dbtarget.ClickHouse2410},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			adminURL := dbtarget.URL(c, test.engine)
			shadow := createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			names := grantedDevUser(c, adminURL, databaseNameOf(c, shadow), slices.Concat(roleCreator, catalogReader))
			dir := writeStepDirectory(c, [][]string{{indexedTable, names.Replace("CREATE ROLE {role2}"), names.Replace("GRANT SELECT ON t TO {role2}")}})

			got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir(), Env: append(os.Environ(), "PTAH_TRUST_REPLAY_SQL=1")},
				"migrations", "checkpoint", "--migrations-dir", dir, "--shadow-db", connectedAs(c, shadow, names.Replace("{user}")), "--dry-run")

			c.Assert(got.ExitCode, qt.Equals, 0, historyComment(got))
			c.Assert(got.Stdout, qt.Contains, names.Replace("CREATE ROLE IF NOT EXISTS `{role2}`;"))
			c.Assert(got.Stdout, qt.Contains, names.Replace("`.`t` TO `{role2}`;"))
			c.Assert(got.Stdout, qt.Contains, "ADD INDEX `s_bf` `s` TYPE bloom_filter(0.01) GRANULARITY 2")
			c.Assert(catalogReadBack(c, adminURL, []string{
				"SELECT name FROM system.tables WHERE database = '" + databaseNameOf(c, shadow) + "'",
			}), qt.DeepEquals, [][]string{{}})
		})
	}
}

// roleCreator is [dropUser] that may also create and drop roles and grant
// SELECT on the dev database, for a history that creates a role and grants it
// SELECT on a table. The read keeps a role only where it holds a grant on the
// database.
var roleCreator = append(slices.Clone(dropUser),
	"GRANT CREATE ROLE, DROP ROLE ON *.* TO {user}", "GRANT SELECT ON {db}.* TO {user} WITH GRANT OPTION")

// indexedTable is a table with a skipping index.
const indexedTable = "CREATE TABLE t (x UInt64, s String, INDEX s_bf s TYPE bloom_filter(0.01) GRANULARITY 2) " +
	"ENGINE = MergeTree ORDER BY x"

// catalogReader lets the user read the system tables the read after a run
// takes skipping indexes, refresh schedules, row policies, roles and grants,
// and workload entities from.
var catalogReader = catalogGrants("{user}")

// catalogGrants returns the statements that let user read the system tables
// the read after a run needs: a checkpoint refuses a read that could not
// inspect one of them. 24.10 has no system.resources or system.workloads and
// accepts the grant on both.
func catalogGrants(user string) []string {
	tables := []string{
		"system.data_skipping_indices", "system.view_refreshes", "system.row_policies",
		"system.grants", "system.roles", "system.role_grants", "system.resources", "system.workloads",
	}
	statements := make([]string, len(tables))
	for i, table := range tables {
		statements[i] = "GRANT SELECT ON " + table + " TO " + user
	}
	return statements
}

// dropUser creates a user that holds on the dev database what a replay and
// its cleanup need, and no privilege on a system table.
var dropUser = []string{
	"CREATE USER {user} IDENTIFIED BY '" + connectingRolePassword + "'",
	"GRANT CREATE, INSERT, SELECT, ALTER UPDATE, DROP TABLE, DROP VIEW, DROP DICTIONARY ON {db}.* TO {user}",
}

// quotedDevUser creates a user that holds on a dev database the server quotes
// what a replay needs but the DROP privileges, and may read the system tables
// the read after the run needs; a statement after it says what it may drop.
var quotedDevUser = slices.Concat([]string{
	"CREATE USER {user} IDENTIFIED BY '" + connectingRolePassword + "'",
	"GRANT CREATE, INSERT, SELECT, ALTER UPDATE ON {dbq}.* TO {user}",
}, catalogReader)

// dashedDevDatabase creates a database whose name ends with -q, which the
// server quotes wherever it prints the name, drops it when the test ends, and
// returns adminURL naming it.
func dashedDevDatabase(c *qt.C, adminURL string) string {
	c.Helper()
	return suffixedDevDatabase(c, adminURL, "-q")
}

// clickHouseString is value as a ClickHouse string literal, in which a
// backslash escapes a quote and itself.
func clickHouseString(value string) string {
	return "'" + strings.NewReplacer(`\`, `\\`, "'", `\'`).Replace(value) + "'"
}

// suffixedDevDatabase creates a database whose name is a scratch name followed
// by suffix, drops it when the test ends, and returns adminURL naming it.
func suffixedDevDatabase(c *qt.C, adminURL, suffix string) string {
	c.Helper()
	admin := connectDevDialect(c, adminURL)
	name := devDialectScratchName() + suffix
	quoted := sqlident.Quote(platform.ClickHouse, name)
	_, err := admin.ExecContext(c.Context(), "CREATE DATABASE "+quoted)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() {
		_, dropErr := admin.ExecContext(context.WithoutCancel(c.Context()), "DROP DATABASE IF EXISTS "+quoted+" SYNC")
		c.Check(dropErr, qt.IsNil)
	})
	return renameInPath(c, adminURL, name)
}

// dropLessUser creates a user granted CREATE, INSERT and SELECT on the dev
// database and no DROP.
var dropLessUser = []string{
	"CREATE USER {user} IDENTIFIED BY '" + connectingRolePassword + "'",
	"GRANT CREATE, INSERT, SELECT ON {db}.* TO {user}",
}

// dropRoleUser creates a user granted CREATE, INSERT and SELECT on the dev
// database and a role that holds the DROP privileges there; a statement after
// it says whether the role is a default role.
var dropRoleUser = []string{
	"CREATE ROLE {role}",
	"GRANT DROP TABLE, DROP VIEW, DROP DICTIONARY ON {db}.* TO {role}",
	"CREATE USER {user} IDENTIFIED BY '" + connectingRolePassword + "'",
	"GRANT CREATE, INSERT, SELECT ON {db}.* TO {user}",
	"GRANT {role} TO {user}",
}

// grantedDevUser runs statements on the server adminURL names, with {db}
// standing for database, {dbq} for database quoted, {dbstem} for database
// without its last character, and {user}, {role} and {role2} for names derived
// from it, and drops the user and the roles when the test ends. It returns the
// replacer of those names.
func grantedDevUser(c *qt.C, adminURL, database string, statements []string) *strings.Replacer {
	c.Helper()
	bare := strings.NewReplacer("-", "_", `\`, "_", "`", "_").Replace(database)
	names := strings.NewReplacer("{dbstem}", database[:len(database)-1], "{dbq}", sqlident.Quote(platform.ClickHouse, database),
		"{db}", database, "{user}", "ptah_"+bare,
		"{role2}", "ptah_role2_"+bare, "{role}", "ptah_role_"+bare)
	admin := connectDevDialect(c, adminURL)
	c.Cleanup(func() {
		for _, statement := range []string{"DROP USER IF EXISTS {user}", "DROP ROLE IF EXISTS {role}", "DROP ROLE IF EXISTS {role2}"} {
			_, err := admin.ExecContext(context.WithoutCancel(c.Context()), names.Replace(statement))
			c.Check(err, qt.IsNil)
		}
	})
	for _, statement := range statements {
		_, err := admin.ExecContext(c.Context(), names.Replace(statement))
		c.Assert(err, qt.IsNil, qt.Commentf("%s", names.Replace(statement)))
	}
	return names
}

// The guard runs the cleanup's own SETTINGS clause on the session before the
// history runs, so a session the server refuses that clause on is refused
// with the server's reason and leaves nothing behind: a READONLY constraint
// of the settings profile and a MIN constraint above 0 fail it with code 452
// on both lines, at a drop size's default too, and readonly = 1 fails it with
// code 164, which is refused as a read-only session. Without the probe a MIN
// constraint passes the read of system.settings, which marks no setting
// read-only for it, and the cleanup fails with code 452 and leaves the
// history's tables. readonly = 2 runs the
// clause and refuses every CREATE with code 164, so it is refused before the
// replay creates its revision table. A server whose configuration sets both
// drop sizes refuses the session the same way.
func TestCheckpointShadowRefusesAFixedDropSizeE2E(t *testing.T) {
	const (
		refused  = `(?s).*the server refuses SETTINGS max_table_size_to_drop = 0, max_partition_size_to_drop = 0, which Ptah's cleanup ends each DROP with, on the dev session \(code %s.*`
		readOnly = `(?s).*the dev session is read-only \(readonly = 2\), and the replay creates its revision table.*`
		// readOnlyRefused is the refusal at readonly = 1, where the server
		// refuses the clause itself: nothing can be created on the session.
		readOnlyRefused = `(?s).*the dev session is read-only \(code 164: Cannot modify 'max_table_size_to_drop' setting in readonly mode\), ` +
			`and the replay creates its revision table and the history's objects, which the server refuses in read-only mode;.*`
	)
	tests := []struct {
		name       string
		engine     dbtarget.Engine
		profile    string
		connection string
		wantErr    string
	}{
		{
			name: "26.11/a READONLY table drop size", engine: dbtarget.ClickHouse, profile: "max_table_size_to_drop = 1 READONLY",
			wantErr: fmt.Sprintf(refused, `452: Setting max_table_size_to_drop should not be changed`),
		},
		{
			name: "24.10/a READONLY table drop size", engine: dbtarget.ClickHouse2410, profile: "max_table_size_to_drop = 1 READONLY",
			wantErr: fmt.Sprintf(refused, `452: Setting max_table_size_to_drop should not be changed`),
		},
		{
			name: "26.11/a READONLY partition drop size at its default", engine: dbtarget.ClickHouse,
			profile: "max_partition_size_to_drop = 50000000000 READONLY",
			wantErr: fmt.Sprintf(refused, `452: Setting max_partition_size_to_drop should not be changed`),
		},
		{
			name: "24.10/a READONLY partition drop size at its default", engine: dbtarget.ClickHouse2410,
			profile: "max_partition_size_to_drop = 50000000000 READONLY",
			wantErr: fmt.Sprintf(refused, `452: Setting max_partition_size_to_drop should not be changed`),
		},
		{
			name: "26.11/a table drop size with a MIN of 1", engine: dbtarget.ClickHouse, profile: "max_table_size_to_drop = 1 MIN 1",
			wantErr: fmt.Sprintf(refused, `452: Setting max_table_size_to_drop shouldn't be less than 1`),
		},
		{
			name: "24.10/a table drop size with a MIN of 1", engine: dbtarget.ClickHouse2410, profile: "max_table_size_to_drop = 1 MIN 1",
			wantErr: fmt.Sprintf(refused, `452: Setting max_table_size_to_drop shouldn't be less than 1`),
		},
		{
			name: "26.11/a partition drop size with a MIN of 1", engine: dbtarget.ClickHouse, profile: "max_partition_size_to_drop = 1 MIN 1",
			wantErr: fmt.Sprintf(refused, `452: Setting max_partition_size_to_drop shouldn't be less than 1`),
		},
		{
			name: "24.10/a partition drop size with a MIN of 1", engine: dbtarget.ClickHouse2410, profile: "max_partition_size_to_drop = 1 MIN 1",
			wantErr: fmt.Sprintf(refused, `452: Setting max_partition_size_to_drop shouldn't be less than 1`),
		},
		{
			name: "26.11/readonly = 1 in the profile", engine: dbtarget.ClickHouse, profile: "readonly = 1",
			wantErr: readOnlyRefused,
		},
		{
			name: "24.10/readonly = 1 in the profile", engine: dbtarget.ClickHouse2410, profile: "readonly = 1",
			wantErr: readOnlyRefused,
		},
		{name: "26.11/readonly = 2 in the URL", engine: dbtarget.ClickHouse, connection: "?readonly=2", wantErr: readOnly},
		{name: "24.10/readonly = 2 in the URL", engine: dbtarget.ClickHouse2410, connection: "?readonly=2", wantErr: readOnly},
		{
			name: "26.11/a READONLY table drop size of the server's configuration", engine: dbtarget.ClickHouseDropLimit,
			profile: "max_table_size_to_drop = 1 READONLY",
			wantErr: fmt.Sprintf(refused, `452: Setting max_table_size_to_drop should not be changed`),
		},
		{
			name: "24.10/a READONLY table drop size of the server's configuration", engine: dbtarget.ClickHouse2410DropLimit,
			profile: "max_table_size_to_drop = 1 READONLY",
			wantErr: fmt.Sprintf(refused, `452: Setting max_table_size_to_drop should not be changed`),
		},
		{
			name: "26.11/a MIN of 1 over the server's configuration", engine: dbtarget.ClickHouseDropLimit,
			profile: "max_table_size_to_drop = 1 MIN 1",
			wantErr: fmt.Sprintf(refused, `452: Setting max_table_size_to_drop shouldn't be less than 1`),
		},
		{
			name: "24.10/a MIN of 1 over the server's configuration", engine: dbtarget.ClickHouse2410DropLimit,
			profile: "max_table_size_to_drop = 1 MIN 1",
			wantErr: fmt.Sprintf(refused, `452: Setting max_table_size_to_drop shouldn't be less than 1`),
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			adminURL := dbtarget.URL(c, test.engine)
			shadow := createdDevDialectDatabase(c, adminURL, limitedDropDatabase, renameInPath)
			dir := writeStepDirectory(c, dropSizeHistory())

			got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()},
				"migrations", "checkpoint",
				"--migrations-dir", dir,
				"--shadow-db", profileUserURL(c, adminURL, shadow, test.profile)+test.connection,
				"--dry-run",
			)

			c.Assert(got.ExitCode, qt.Not(qt.Equals), 0, historyComment(got))
			c.Assert(got.Stderr, qt.Matches, test.wantErr)
			var left uint64
			err := connectDevDialect(c, adminURL).QueryRowContext(c.Context(),
				"SELECT count() FROM system.tables WHERE database = ?", databaseNameOf(c, shadow)).Scan(&left)
			c.Assert(err, qt.IsNil)
			c.Assert(left, qt.Equals, uint64(0))
		})
	}
}

// The guard asks the server, before the history runs, whether the cleanup
// can read which table holds a materialized view's rows, with the clause the
// cleanup reads view storage with. A settings profile that pins
// show_table_uuid_in_table_create_query_if_not_nil with CONST fails it with
// code 452 on both lines, and the session is refused with nothing created.
// Without the probe the session passes, the history creates a view that owns
// storage, and the cleanup after the replay refuses to drop it and leaves the
// revision table, the view, its storage and src behind.
func TestCheckpointShadowRefusesAFixedStorageUUIDSettingE2E(t *testing.T) {
	const refused = `(?s).*the server refuses SETTINGS show_table_uuid_in_table_create_query_if_not_nil = 1 on the ` +
		`dev session \(code 452: .*\), and Ptah's cleanup reads with that clause which table holds each ` +
		`materialized view's rows;.*`
	tests := []struct {
		name   string
		engine dbtarget.Engine
	}{
		{name: "26.11", engine: dbtarget.ClickHouse},
		{name: "24.10", engine: dbtarget.ClickHouse2410},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			adminURL := dbtarget.URL(c, test.engine)
			shadow := createdDevDialectDatabase(c, adminURL, limitedDropDatabase, renameInPath)
			dir := writeStepDirectory(c, [][]string{{
				"CREATE TABLE src (x UInt64) ENGINE = MergeTree ORDER BY x",
				"CREATE MATERIALIZED VIEW mv ENGINE = MergeTree ORDER BY x AS SELECT x FROM src",
				"INSERT INTO src VALUES (1)",
			}})

			got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()},
				"migrations", "checkpoint",
				"--migrations-dir", dir,
				"--shadow-db", profileUserURL(c, adminURL, shadow, "show_table_uuid_in_table_create_query_if_not_nil = 0 CONST"),
				"--dry-run",
			)

			c.Assert(got.ExitCode, qt.Not(qt.Equals), 0, historyComment(got))
			c.Assert(got.Stderr, qt.Matches, refused)
			c.Assert(catalogReadBack(c, adminURL, []string{
				"SELECT name FROM system.tables WHERE database = '" + databaseNameOf(c, shadow) + "'",
			}), qt.DeepEquals, [][]string{{}})
		})
	}
}

// A column limit below the 5 columns of the guard's read of the session's
// settings fails that read with code 161, where the connection's first read
// passes, and the hint names the URL's limit, which the connector reads off the
// URL, or the settings profile. migrations validate reaches the guard's read
// before it reads the dev database, and its --dev-url takes the dev lock, which
// needs a loopback host. checkpoint cannot reach the same read: its clean check
// reads 5 columns and its cleanup listing 7 before the replay starts the
// guard, so every column limit that passes them passes the guard's read too,
// measured on 26.11 with max_columns_to_read from 4 to 8.
func TestMigrationsValidateNamesAColumnLimitAtTheGuardReadE2E(t *testing.T) {
	tests := []struct {
		name   string
		engine dbtarget.Engine
	}{
		{name: "26.11", engine: dbtarget.ClickHouse},
		{name: "24.10", engine: dbtarget.ClickHouse2410},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			shadow := createdDevDialectDatabase(c, dbtarget.URL(c, test.engine), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			dir := writeStepDirectory(c, [][]string{{"CREATE TABLE local_t (s String) ENGINE = MergeTree ORDER BY s"}})
			hashed := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()}, "migrations", "hash", "--migrations-dir", dir)
			c.Assert(hashed.ExitCode, qt.Equals, 0, historyComment(hashed))

			got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()},
				"migrations", "validate",
				"--migrations-dir", dir,
				"--dev-url", shadow+"?max_columns_to_read=1",
			)

			c.Assert(got.ExitCode, qt.Not(qt.Equals), 0, historyComment(got))
			c.Assert(got.Stderr, qt.Matches, `(?s).*read the settings the dev session changes: code: 161, .*; a limit in the `+
				`URL's settings max_columns_to_read, in the settings of the connection's user, its roles or its profile or in the server's default stopped the read\n.*`)
		})
	}
}

// Every read of the dev database names the limit of the URL that stops it,
// and so does a statement of the replay. Each row sets a value of a limit
// that passes the reads before the one it stops: the clean check reads 5
// columns and an IN set of 5 rows, and so does its read of which table holds
// each materialized view's rows, the cleanup listing 7 columns, and the read
// of the shadow database before the replay 11. That read comes before the
// read of the revision table, which reads 10, and reads the tables as the
// read after the replay does, so no column limit reaches either. On 24.10
// a memory limit of 1 byte passes every read and stops the INSERT of the first
// revision. readonly = 2 is refused before the replay
// (TestCheckpointShadowRefusesAFixedDropSizeE2E).
func TestCheckpointNamesTheLimitThatStopsADevReadE2E(t *testing.T) {
	const (
		cleanCheck = `check that the dev database is clean: clean check: `
		listing    = `empty the database before the replay: clickhouse: list objects to drop: `
		beforeRead = `read the shadow database before the replay: clickhouse: read tables: `
		revision   = `replay migrations: failed to record pending migration 1: clickhouse: SQL execution failed: `
		inURL      = `; a limit in the URL's settings `
		orProfile  = `, in the settings of the connection's user, its roles or its profile or in the server's default stopped `
	)
	tests := []struct {
		name       string
		engine     dbtarget.Engine
		connection string
		wantErr    string
	}{
		{
			name:       "26.11/a column limit at the clean check",
			engine:     dbtarget.ClickHouse,
			connection: "?max_columns_to_read=1",
			wantErr:    cleanCheck + `code: 161, .*` + inURL + `max_columns_to_read` + orProfile + `the read\n`,
		},
		{
			name:       "24.10/a column limit at the clean check",
			engine:     dbtarget.ClickHouse2410,
			connection: "?max_columns_to_read=1",
			wantErr:    cleanCheck + `code: 161, .*` + inURL + `max_columns_to_read` + orProfile + `the read\n`,
		},
		{
			name:       "26.11/a set limit at the clean check",
			engine:     dbtarget.ClickHouse,
			connection: "?max_rows_in_set=4",
			wantErr:    cleanCheck + `code: 191, .*` + inURL + `max_rows_in_set` + orProfile + `the read\n`,
		},
		{
			name:       "24.10/a set limit at the clean check",
			engine:     dbtarget.ClickHouse2410,
			connection: "?max_rows_in_set=4",
			wantErr:    cleanCheck + `code: 191, .*` + inURL + `max_rows_in_set` + orProfile + `the read\n`,
		},
		{
			name:       "26.11/a temporary column limit at the clean check",
			engine:     dbtarget.ClickHouse,
			connection: "?max_temporary_non_const_columns=1",
			wantErr:    cleanCheck + `code: 166, .*` + inURL + `max_temporary_non_const_columns` + orProfile + `the read\n`,
		},
		{
			name:       "26.11/a column limit at the cleanup listing",
			engine:     dbtarget.ClickHouse,
			connection: "?max_columns_to_read=5",
			wantErr:    listing + `code: 161, .*` + inURL + `max_columns_to_read` + orProfile + `the read\n`,
		},
		{
			name:       "24.10/a column limit at the cleanup listing",
			engine:     dbtarget.ClickHouse2410,
			connection: "?max_columns_to_read=5",
			wantErr:    listing + `code: 161, .*` + inURL + `max_columns_to_read` + orProfile + `the read\n`,
		},
		{
			name:       "26.11/a column limit at the read before the replay",
			engine:     dbtarget.ClickHouse,
			connection: "?max_columns_to_read=10",
			wantErr:    beforeRead + `code: 161, .*` + inURL + `max_columns_to_read` + orProfile + `the read\n`,
		},
		{
			name:       "24.10/a column limit at the read before the replay",
			engine:     dbtarget.ClickHouse2410,
			connection: "?max_columns_to_read=10",
			wantErr:    beforeRead + `code: 161, .*` + inURL + `max_columns_to_read` + orProfile + `the read\n`,
		},
		{
			name:       "24.10/a memory limit at the write of a revision",
			engine:     dbtarget.ClickHouse2410,
			connection: "?max_memory_usage=1",
			wantErr:    revision + `code: 241, .*` + inURL + `max_memory_usage` + orProfile + `the statement\nSQL: INSERT INTO `,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			shadow := createdDevDialectDatabase(c, dbtarget.URL(c, test.engine), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			dir := writeStepDirectory(c, [][]string{{"CREATE TABLE local_t (s String) ENGINE = MergeTree ORDER BY s"}})

			got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()},
				"migrations", "checkpoint",
				"--migrations-dir", dir,
				"--shadow-db", shadow+test.connection,
				"--dry-run",
			)

			c.Assert(got.ExitCode, qt.Not(qt.Equals), 0, historyComment(got))
			c.Assert(got.Stderr, qt.Matches, `(?s).*checkpoint generation failed: `+test.wantErr+`.*`)
		})
	}
}

// remoteSource is the first step of a history that reads its table s through
// another server: s holds 1000000 rows, and t takes what the read returns.
var remoteSource = []string{
	"CREATE TABLE s (x UInt64) ENGINE = MergeTree ORDER BY x",
	"INSERT INTO s SELECT number FROM numbers(1000000)",
	"CREATE TABLE t (x UInt64) ENGINE = MergeTree ORDER BY x",
}

// remoteDistinct and remoteIn read s of database {db} through remote, over a
// connection to the server's own address as user {user} with password
// {password}. prefer_localhost_replica = 0 makes the call connect: at its
// default of 1 the server runs a remote call to its own address locally, as
// the calling user, and ignores the user the call names.
const (
	remoteDistinct = "INSERT INTO t SELECT DISTINCT x FROM remote('127.0.0.1:9000', {db}.s, '{user}', '{password}') " +
		"SETTINGS prefer_localhost_replica = 0"
	remoteIn = "INSERT INTO t SELECT x FROM remote('127.0.0.1:9000', {db}.s, '{user}', '{password}') " +
		"WHERE x IN (SELECT number FROM numbers(1000)) SETTINGS prefer_localhost_replica = 0"
)

// remoteNames fills the placeholders of a remote read's step: {db} is the dev
// database, {user} and {password} the remote user's, and {other} another
// database.
func remoteNames(database, password, other string) *strings.Replacer {
	return strings.NewReplacer("{db}", database, "{user}", "ptah_"+database, "{password}", password, "{other}", other)
}

// A read through another server runs there as the user the call or the
// cluster names, under the dev session's limits and the overflow modes of that
// user's settings profile. Measured on both lines, as a user whose profile
// sets distinct_overflow_mode and set_overflow_mode to break, the DISTINCT
// below stores 524288 (26.11) or 458752 (24.10) of 1000000 rows under the dev
// URL's max_rows_in_distinct = 500000, through remote and through a
// Distributed table, and the IN stores none of 1000 under max_rows_in_set =
// 500, each with success. A Buffer table over a Distributed table of another
// database reads through it the same way (458752 rows on 24.10), and so does
// an Alias table of one on 26.11 (524288 rows; 24.10 has no Alias engine). So
// a run that trusts its SQL refuses a remote call and a Distributed table
// while the URL bounds a limit an overflow mode cuts, and refuses a read of an
// object outside the dev database, which can be a Distributed table the
// history does not create, directly or through a Buffer or Alias table. A
// Distributed table a user created in system is refused the same way however
// a statement names it: in a table position, through merge, loop or a Merge,
// Buffer or Alias table, each of which keeps part of the rows on both lines
// without the refusal. The server's own INFORMATION_SCHEMA.TABLES is refused
// with them, and the refusal says why: a user can create or replace a view
// there, and no column of system.tables tells it from the server's.
func TestCheckpointShadowRefusesARemoteReadUnderASessionLimitE2E(t *testing.T) {
	const (
		distinct      = "?max_rows_in_distinct=500000"
		set           = "?max_rows_in_set=500"
		remoteRefusal = `(?s).*rejects remote table function because the dev session bounds %s, and the read runs on ` +
			`another server under that bound.*`
		engineRefusal = `(?s).*rejects Distributed engine because the dev session bounds %s, and the read runs on ` +
			`another server under that bound.*`
		outsideRefusal = `(?s).*rejects {other}\.d outside the dev database because the dev session bounds %s, and an ` +
			`object outside the dev database can be a Distributed table.*`
		catalogWhy = ` since a user can create a table or a view in that database, or replace one of the ` +
			`server's, and no column of system\.tables tells the server's own from a user's, because the dev ` +
			`session bounds %s, and an object outside the dev database can be a Distributed table.*`
		catalogRefusal = `(?s).*rejects system\.{other}_d, a table of the server's catalog the guard cannot tell is ` +
			`local,` + catalogWhy
		catalogDatabaseRefusal = `(?s).*rejects database system, which holds a table of the server's catalog the ` +
			`guard cannot tell is local,` + catalogWhy
		serverViewRefusal = `(?s).*rejects INFORMATION_SCHEMA\.TABLES, a table of the server's catalog the guard ` +
			`cannot tell is local,` + catalogWhy
		buffer = "CREATE TABLE bf (x UInt64) ENGINE = Buffer('system', '{other}_d', 1, 10, 100, 10000, 1000000, " +
			"10000000, 100000000)"
	)
	tests := []struct {
		name       string
		engine     dbtarget.Engine
		connection string
		// step is the second step, filled by [remoteNames].
		step    []string
		wantErr string
	}{
		{
			name: "26.11/a DISTINCT through remote", engine: dbtarget.ClickHouse, connection: distinct,
			step:    []string{remoteDistinct},
			wantErr: fmt.Sprintf(remoteRefusal, "max_rows_in_distinct"),
		},
		{
			name: "24.10/a DISTINCT through remote", engine: dbtarget.ClickHouse2410, connection: distinct,
			step:    []string{remoteDistinct},
			wantErr: fmt.Sprintf(remoteRefusal, "max_rows_in_distinct"),
		},
		{
			name: "26.11/an IN through remote", engine: dbtarget.ClickHouse, connection: set,
			step:    []string{remoteIn},
			wantErr: fmt.Sprintf(remoteRefusal, "max_rows_in_set"),
		},
		{
			name: "24.10/an IN through remote", engine: dbtarget.ClickHouse2410, connection: set,
			step:    []string{remoteIn},
			wantErr: fmt.Sprintf(remoteRefusal, "max_rows_in_set"),
		},
		{
			name: "26.11/a DISTINCT through a Distributed table of the history", engine: dbtarget.ClickHouse, connection: distinct,
			step:    []string{"CREATE TABLE d (x UInt64) ENGINE = Distributed(default, {db}, s)", "INSERT INTO t SELECT DISTINCT x FROM d"},
			wantErr: fmt.Sprintf(engineRefusal, "max_rows_in_distinct"),
		},
		{
			name: "24.10/a DISTINCT through a Distributed table of the history", engine: dbtarget.ClickHouse2410, connection: distinct,
			step:    []string{"CREATE TABLE d (x UInt64) ENGINE = Distributed(default, {db}, s)", "INSERT INTO t SELECT DISTINCT x FROM d"},
			wantErr: fmt.Sprintf(engineRefusal, "max_rows_in_distinct"),
		},
		{
			name: "26.11/an IN through a Distributed table of the history", engine: dbtarget.ClickHouse, connection: set,
			step:    []string{"CREATE TABLE d (x UInt64) ENGINE = Distributed(default, {db}, s)", "INSERT INTO t SELECT x FROM d WHERE x IN (SELECT number FROM numbers(1000))"},
			wantErr: fmt.Sprintf(engineRefusal, "max_rows_in_set"),
		},
		{
			name: "24.10/an IN through a Distributed table of the history", engine: dbtarget.ClickHouse2410, connection: set,
			step:    []string{"CREATE TABLE d (x UInt64) ENGINE = Distributed(default, {db}, s)", "INSERT INTO t SELECT x FROM d WHERE x IN (SELECT number FROM numbers(1000))"},
			wantErr: fmt.Sprintf(engineRefusal, "max_rows_in_set"),
		},
		{
			name: "26.11/a DISTINCT through a Distributed table of another database", engine: dbtarget.ClickHouse, connection: distinct,
			step:    []string{"INSERT INTO t SELECT DISTINCT x FROM {other}.d"},
			wantErr: fmt.Sprintf(outsideRefusal, "max_rows_in_distinct"),
		},
		{
			name: "24.10/a DISTINCT through a Distributed table of another database", engine: dbtarget.ClickHouse2410, connection: distinct,
			step:    []string{"INSERT INTO t SELECT DISTINCT x FROM {other}.d"},
			wantErr: fmt.Sprintf(outsideRefusal, "max_rows_in_distinct"),
		},
		{
			name:   "24.10/a DISTINCT through a Buffer table over a Distributed table of another database",
			engine: dbtarget.ClickHouse2410, connection: distinct,
			step: []string{
				"CREATE TABLE bf (x UInt64) ENGINE = Buffer('{other}', 'd', 1, 10, 100, 10000, 1000000, 10000000, 100000000)",
				"INSERT INTO t SELECT DISTINCT x FROM bf",
			},
			wantErr: fmt.Sprintf(outsideRefusal, "max_rows_in_distinct"),
		},
		{
			name:   "26.11/a DISTINCT through an Alias table of a Distributed table of another database",
			engine: dbtarget.ClickHouse, connection: distinct,
			step:    []string{"CREATE TABLE al ENGINE = Alias('{other}', 'd')", "INSERT INTO t SELECT DISTINCT x FROM al"},
			wantErr: fmt.Sprintf(outsideRefusal, "max_rows_in_distinct"),
		},
		{
			name: "26.11/a DISTINCT through a Distributed table a user created in system", engine: dbtarget.ClickHouse,
			connection: distinct,
			step:       []string{"INSERT INTO t SELECT DISTINCT x FROM system.{other}_d"},
			wantErr:    fmt.Sprintf(catalogRefusal, "max_rows_in_distinct"),
		},
		{
			name: "24.10/a DISTINCT through a Distributed table a user created in system", engine: dbtarget.ClickHouse2410,
			connection: distinct,
			step:       []string{"INSERT INTO t SELECT DISTINCT x FROM system.{other}_d"},
			wantErr:    fmt.Sprintf(catalogRefusal, "max_rows_in_distinct"),
		},
		{
			name: "26.11/a DISTINCT through merge over system", engine: dbtarget.ClickHouse, connection: distinct,
			step:    []string{"INSERT INTO t SELECT DISTINCT x FROM merge('system', '^{other}_d$')"},
			wantErr: fmt.Sprintf(catalogDatabaseRefusal, "max_rows_in_distinct"),
		},
		{
			name: "24.10/a DISTINCT through merge over system", engine: dbtarget.ClickHouse2410, connection: distinct,
			step:    []string{"INSERT INTO t SELECT DISTINCT x FROM merge('system', '^{other}_d$')"},
			wantErr: fmt.Sprintf(catalogDatabaseRefusal, "max_rows_in_distinct"),
		},
		{
			name: "26.11/a DISTINCT through a Merge table over system", engine: dbtarget.ClickHouse, connection: distinct,
			step: []string{
				"CREATE TABLE m (x UInt64) ENGINE = Merge('system', '^{other}_d$')", "INSERT INTO t SELECT DISTINCT x FROM m",
			},
			wantErr: fmt.Sprintf(catalogDatabaseRefusal, "max_rows_in_distinct"),
		},
		{
			name: "24.10/a DISTINCT through a Merge table over system", engine: dbtarget.ClickHouse2410, connection: distinct,
			step: []string{
				"CREATE TABLE m (x UInt64) ENGINE = Merge('system', '^{other}_d$')", "INSERT INTO t SELECT DISTINCT x FROM m",
			},
			wantErr: fmt.Sprintf(catalogDatabaseRefusal, "max_rows_in_distinct"),
		},
		{
			name: "26.11/a DISTINCT through an Alias table of a Distributed table in system", engine: dbtarget.ClickHouse,
			connection: distinct,
			step:       []string{"CREATE TABLE al ENGINE = Alias('system', '{other}_d')", "INSERT INTO t SELECT DISTINCT x FROM al"},
			wantErr:    fmt.Sprintf(catalogRefusal, "max_rows_in_distinct"),
		},
		{
			name:   "26.11/a DISTINCT through an Alias table of a qualified Distributed table in system",
			engine: dbtarget.ClickHouse, connection: distinct,
			step:    []string{"CREATE TABLE al ENGINE = Alias(system.{other}_d)", "INSERT INTO t SELECT DISTINCT x FROM al"},
			wantErr: fmt.Sprintf(catalogRefusal, "max_rows_in_distinct"),
		},
		{
			name: "24.10/a DISTINCT through a Buffer table over a Distributed table in system", engine: dbtarget.ClickHouse2410,
			connection: distinct,
			step:       []string{buffer, "INSERT INTO t SELECT DISTINCT x FROM bf"},
			wantErr:    fmt.Sprintf(catalogRefusal, "max_rows_in_distinct"),
		},
		{
			name: "26.11/a DISTINCT through loop over a Distributed table in system", engine: dbtarget.ClickHouse,
			connection: distinct,
			step:       []string{"INSERT INTO t SELECT DISTINCT x FROM loop('system', '{other}_d')"},
			wantErr:    fmt.Sprintf(catalogRefusal, "max_rows_in_distinct"),
		},
		{
			name: "24.10/a DISTINCT through loop over a Distributed table in system", engine: dbtarget.ClickHouse2410,
			connection: distinct,
			step:       []string{"INSERT INTO t SELECT DISTINCT x FROM loop('system', '{other}_d')"},
			wantErr:    fmt.Sprintf(catalogRefusal, "max_rows_in_distinct"),
		},
		{
			name: "26.11/a DISTINCT over the server's own INFORMATION_SCHEMA.TABLES", engine: dbtarget.ClickHouse,
			connection: distinct,
			step:       []string{"INSERT INTO t SELECT DISTINCT length(table_name) FROM INFORMATION_SCHEMA.TABLES"},
			wantErr:    fmt.Sprintf(serverViewRefusal, "max_rows_in_distinct"),
		},
		{
			name: "24.10/a DISTINCT over the server's own INFORMATION_SCHEMA.TABLES", engine: dbtarget.ClickHouse2410,
			connection: distinct,
			step:       []string{"INSERT INTO t SELECT DISTINCT length(table_name) FROM INFORMATION_SCHEMA.TABLES"},
			wantErr:    fmt.Sprintf(serverViewRefusal, "max_rows_in_distinct"),
		},
		{
			name: "26.11/an IN through a Distributed table of another database", engine: dbtarget.ClickHouse, connection: set,
			step:    []string{"INSERT INTO t SELECT x FROM {other}.d WHERE x IN (SELECT number FROM numbers(1000))"},
			wantErr: fmt.Sprintf(outsideRefusal, "max_rows_in_set"),
		},
		{
			name: "24.10/an IN through a Distributed table of another database", engine: dbtarget.ClickHouse2410, connection: set,
			step:    []string{"INSERT INTO t SELECT x FROM {other}.d WHERE x IN (SELECT number FROM numbers(1000))"},
			wantErr: fmt.Sprintf(outsideRefusal, "max_rows_in_set"),
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			adminURL := dbtarget.URL(c, test.engine)
			shadow := createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			database := databaseNameOf(c, shadow)
			other := databaseNameOf(c, createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath))
			admin := connectDevDialect(c, adminURL)
			_, err := admin.ExecContext(c.Context(),
				fmt.Sprintf("CREATE TABLE %s.d (x UInt64) ENGINE = Distributed(default, %s, s)", other, database))
			c.Assert(err, qt.IsNil)
			_, err = admin.ExecContext(c.Context(),
				fmt.Sprintf("CREATE TABLE system.%s_d (x UInt64) ENGINE = Distributed(default, %s, s)", other, database))
			c.Assert(err, qt.IsNil)
			c.Cleanup(func() {
				_, dropErr := admin.ExecContext(context.WithoutCancel(c.Context()), "DROP TABLE IF EXISTS system."+other+"_d SYNC")
				c.Check(dropErr, qt.IsNil)
			})
			profileUser(c, adminURL, shadow, "distinct_overflow_mode = 'break', set_overflow_mode = 'break'")
			names := remoteNames(database, connectingRolePassword, other)
			step := make([]string, 0, len(test.step))
			for _, statement := range test.step {
				step = append(step, names.Replace(statement))
			}
			dir := writeStepDirectory(c, [][]string{remoteSource, step})

			got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir(), Env: append(os.Environ(), "PTAH_TRUST_REPLAY_SQL=1")},
				"migrations", "checkpoint",
				"--migrations-dir", dir,
				"--shadow-db", shadow+test.connection,
				"--dry-run",
			)

			c.Assert(got.ExitCode, qt.Not(qt.Equals), 0, historyComment(got))
			c.Assert(got.Stderr, qt.Matches, names.Replace(test.wantErr))
		})
	}
}

// A run that trusts its SQL replays, under a limit an overflow mode cuts, a
// read the guard can tell runs on the dev server: a parameterized view of the
// dev database, called with or without its database, which the server does
// not list as a table function, and a dictionary of another database, which
// loads every row of its source or fails.
func TestCheckpointShadowReplaysALocalReadUnderACutLimitE2E(t *testing.T) {
	const (
		view          = "INSERT INTO t SELECT DISTINCT x FROM pv(p = 1000)"
		qualifiedView = "INSERT INTO t SELECT DISTINCT x FROM {db}.pv(p = 1000)"
		dictionary    = "INSERT INTO t SELECT DISTINCT dictGet('{other}.dict', 'v', toUInt64(1)) FROM s"
	)
	tests := []struct {
		name   string
		engine dbtarget.Engine
		step   []string
	}{
		{name: "26.11/a parameterized view", engine: dbtarget.ClickHouse, step: []string{view}},
		{name: "24.10/a parameterized view", engine: dbtarget.ClickHouse2410, step: []string{view}},
		{name: "26.11/a parameterized view, qualified", engine: dbtarget.ClickHouse, step: []string{qualifiedView}},
		{name: "24.10/a parameterized view, qualified", engine: dbtarget.ClickHouse2410, step: []string{qualifiedView}},
		{name: "26.11/a dictionary of another database", engine: dbtarget.ClickHouse, step: []string{dictionary}},
		{name: "24.10/a dictionary of another database", engine: dbtarget.ClickHouse2410, step: []string{dictionary}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			adminURL := dbtarget.URL(c, test.engine)
			shadow := createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			database := databaseNameOf(c, shadow)
			other := databaseNameOf(c, createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath))
			admin := connectDevDialect(c, adminURL)
			parsed, err := url.Parse(adminURL)
			c.Assert(err, qt.IsNil)
			password, _ := parsed.User.Password()
			for _, statement := range []string{
				"CREATE TABLE " + other + ".src (id UInt64, v UInt64) ENGINE = MergeTree ORDER BY id",
				"INSERT INTO " + other + ".src VALUES (1, 7)",
				"CREATE DICTIONARY " + other + ".dict (id UInt64, v UInt64) PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 'src' DB '" +
					other + "' USER '" + parsed.User.Username() + "' PASSWORD '" + password + "')) LAYOUT(FLAT()) LIFETIME(0)",
			} {
				_, err := admin.ExecContext(c.Context(), statement)
				c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
			}
			names := remoteNames(database, connectingRolePassword, other)
			step := make([]string, 0, len(test.step))
			for _, statement := range test.step {
				step = append(step, names.Replace(statement))
			}
			dir := writeStepDirectory(c, [][]string{
				append(slices.Clone(remoteSource), "CREATE VIEW pv AS SELECT x FROM s WHERE x < {p:UInt64}"),
				step,
			})

			got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir(), Env: append(os.Environ(), "PTAH_TRUST_REPLAY_SQL=1")},
				"migrations", "checkpoint",
				"--migrations-dir", dir,
				"--shadow-db", shadow+"?max_rows_in_distinct=500000",
				"--dry-run",
			)

			c.Assert(got.ExitCode, qt.Equals, 0, historyComment(got))
		})
	}
}

// The remote read above connects as the user it names: with a wrong password
// the server refuses it with code 516 (AUTHENTICATION_FAILED), on a run that
// trusts its SQL and whose URL bounds no limit. At the default
// prefer_localhost_replica of 1 the same call returns every row.
func TestCheckpointShadowFailsARemoteReadWithAWrongPasswordE2E(t *testing.T) {
	tests := []struct {
		name   string
		engine dbtarget.Engine
	}{
		{name: "26.11", engine: dbtarget.ClickHouse},
		{name: "24.10", engine: dbtarget.ClickHouse2410},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			adminURL := dbtarget.URL(c, test.engine)
			shadow := createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			database := databaseNameOf(c, shadow)
			profileUser(c, adminURL, shadow, "distinct_overflow_mode = 'break'")
			dir := writeStepDirectory(c, [][]string{
				remoteSource,
				{remoteNames(database, "wrong", "").Replace(remoteDistinct)},
			})

			got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir(), Env: append(os.Environ(), "PTAH_TRUST_REPLAY_SQL=1")},
				"migrations", "checkpoint",
				"--migrations-dir", dir,
				"--shadow-db", shadow,
				"--dry-run",
			)

			c.Assert(got.ExitCode, qt.Not(qt.Equals), 0, historyComment(got))
			c.Assert(got.Stderr, qt.Matches, `(?s).*code: 516, .*`)
		})
	}
}

// A run that trusts its SQL replays a read through another server, and a read
// of another database, where the dev URL bounds no limit an overflow mode cuts:
// with no limit, and with a memory limit, which no mode cuts.
func TestCheckpointShadowReplaysARemoteReadWithoutACutLimitE2E(t *testing.T) {
	tests := []struct {
		name       string
		engine     dbtarget.Engine
		connection string
	}{
		{name: "26.11/no limit", engine: dbtarget.ClickHouse},
		{name: "24.10/no limit", engine: dbtarget.ClickHouse2410},
		{name: "26.11/a memory limit", engine: dbtarget.ClickHouse, connection: "?max_memory_usage=10000000000"},
		{name: "24.10/a memory limit", engine: dbtarget.ClickHouse2410, connection: "?max_memory_usage=10000000000"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			adminURL := dbtarget.URL(c, test.engine)
			shadow := createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			database := databaseNameOf(c, shadow)
			other := databaseNameOf(c, createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath))
			_, err := connectDevDialect(c, adminURL).ExecContext(c.Context(),
				fmt.Sprintf("CREATE TABLE %s.o (x UInt64) ENGINE = MergeTree ORDER BY x", other))
			c.Assert(err, qt.IsNil)
			profileUser(c, adminURL, shadow, "distinct_overflow_mode = 'break'")
			dir := writeStepDirectory(c, [][]string{
				remoteSource,
				{
					remoteNames(database, connectingRolePassword, other).Replace(remoteDistinct),
					fmt.Sprintf("INSERT INTO t SELECT x FROM %s.o", other),
				},
			})

			got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir(), Env: append(os.Environ(), "PTAH_TRUST_REPLAY_SQL=1")},
				"migrations", "checkpoint",
				"--migrations-dir", dir,
				"--shadow-db", shadow+test.connection,
				"--dry-run",
			)

			c.Assert(got.ExitCode, qt.Equals, 0, historyComment(got))
		})
	}
}

// cutByTime is an INSERT that runs for about 3 s and sets the overflow mode
// of max_execution_time to break. Measured on both lines, it stores none of
// its 3000 rows under max_execution_time = 1 and returns success, and every
// row without the limit.
const cutByTime = "INSERT INTO local_t SELECT toString(number) FROM numbers(3000) WHERE sleepEachRow(0.001) = 0 " +
	"SETTINGS timeout_overflow_mode = 'break', max_threads = 1, max_block_size = 100"

// A statement that sets the overflow mode of a limit the dev URL bounds to
// break stops at the URL's bound and returns success, keeping what it has, so
// the replay refuses it, on a run that trusts its SQL too.
func TestCheckpointShadowRefusesAStatementCutAtTheSessionLimitE2E(t *testing.T) {
	tests := []struct {
		name   string
		engine dbtarget.Engine
		env    []string
	}{
		{name: "26.11", engine: dbtarget.ClickHouse},
		{name: "24.10", engine: dbtarget.ClickHouse2410},
		{name: "26.11 trusted", engine: dbtarget.ClickHouse, env: []string{"PTAH_TRUST_REPLAY_SQL=1"}},
		{name: "24.10 trusted", engine: dbtarget.ClickHouse2410, env: []string{"PTAH_TRUST_REPLAY_SQL=1"}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			shadow := createdDevDialectDatabase(c, dbtarget.URL(c, test.engine), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			dir := writeStepDirectory(c, [][]string{
				{"CREATE TABLE local_t (s String) ENGINE = MergeTree ORDER BY s"},
				{cutByTime},
			})

			got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir(), Env: append(os.Environ(), test.env...)},
				"migrations", "checkpoint",
				"--migrations-dir", dir,
				"--shadow-db", shadow+"?max_execution_time=1",
				"--dry-run",
			)

			c.Assert(got.ExitCode, qt.Not(qt.Equals), 0, historyComment(got))
			c.Assert(got.Stderr, qt.Matches, `(?s).*rejects timeout_overflow_mode setting because the dev session bounds `+
				`max_execution_time, so the statement stops at that bound.*`)
		})
	}
}

// A switch to a settings profile that sets an overflow mode to break cuts the
// statements after it under the dev URL's limit as the mode itself does, so
// the replay refuses it where the URL bounds a limit a mode cuts, on a run that
// trusts its SQL, in a SET and in a statement's SETTINGS.
func TestCheckpointShadowRefusesAProfileSwitchUnderASessionLimitE2E(t *testing.T) {
	const (
		uncut = "INSERT INTO local_t SELECT toString(number) FROM numbers(3000) WHERE sleepEachRow(0.001) = 0 " +
			"SETTINGS max_threads = 1, max_block_size = 100"
		set      = "SET profile = '%[1]s';\n" + uncut
		settings = uncut + ", profile = '%[1]s'"
	)
	tests := []struct {
		name   string
		engine dbtarget.Engine
		step   string
	}{
		{name: "26.11/SET", engine: dbtarget.ClickHouse, step: set},
		{name: "24.10/SET", engine: dbtarget.ClickHouse2410, step: set},
		{name: "26.11/SETTINGS", engine: dbtarget.ClickHouse, step: settings},
		{name: "24.10/SETTINGS", engine: dbtarget.ClickHouse2410, step: settings},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			adminURL := dbtarget.URL(c, test.engine)
			shadow := createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			profile := cuttingProfile(c, adminURL, shadow)
			dir := writeStepDirectory(c, [][]string{
				{"CREATE TABLE local_t (s String) ENGINE = MergeTree ORDER BY s"},
				{fmt.Sprintf(test.step, profile)},
			})

			got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir(), Env: append(os.Environ(), "PTAH_TRUST_REPLAY_SQL=1")},
				"migrations", "checkpoint",
				"--migrations-dir", dir,
				"--shadow-db", shadow+"?max_execution_time=1",
				"--dry-run",
			)

			c.Assert(got.ExitCode, qt.Not(qt.Equals), 0, historyComment(got))
			c.Assert(got.Stderr, qt.Matches, `(?s).*rejects profile setting because the dev session bounds `+
				`max_execution_time, and a settings profile can set their overflow mode to break.*`)
		})
	}
}

// cuttingProfile creates a settings profile that sets timeout_overflow_mode to
// break, named for the database of shadow, and drops it when the test ends.
func cuttingProfile(c *qt.C, adminURL, shadow string) string {
	c.Helper()
	admin := connectDevDialect(c, adminURL)
	name := "ptah_cut_" + databaseNameOf(c, shadow)
	_, err := admin.ExecContext(c.Context(), "CREATE SETTINGS PROFILE "+name+" SETTINGS timeout_overflow_mode = 'break'")
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() {
		_, dropErr := admin.ExecContext(context.WithoutCancel(c.Context()), "DROP SETTINGS PROFILE IF EXISTS "+name)
		c.Check(dropErr, qt.IsNil)
	})
	return name
}

// A switch to a settings profile that sets an overflow mode to break replays
// on a run that trusts its SQL where the dev URL bounds no limit the mode
// cuts: with no limit, and under a limit no mode cuts, in a SET and in a
// statement's SETTINGS.
func TestCheckpointShadowReplaysAProfileSwitchWithoutACutLimitE2E(t *testing.T) {
	const (
		uncut = "INSERT INTO local_t SELECT toString(number) FROM numbers(3000) WHERE sleepEachRow(0.001) = 0 " +
			"SETTINGS max_threads = 1, max_block_size = 100"
		set      = "SET profile = '%[1]s';\n" + uncut
		settings = uncut + ", profile = '%[1]s'"
		uncutBy  = "?max_partitions_per_insert_block=50"
	)
	tests := []struct {
		name       string
		engine     dbtarget.Engine
		step       string
		connection string
	}{
		{name: "26.11/SET with no limit", engine: dbtarget.ClickHouse, step: set},
		{name: "24.10/SET with no limit", engine: dbtarget.ClickHouse2410, step: set},
		{name: "26.11/SETTINGS under a limit no mode cuts", engine: dbtarget.ClickHouse, step: settings, connection: uncutBy},
		{name: "24.10/SETTINGS under a limit no mode cuts", engine: dbtarget.ClickHouse2410, step: settings, connection: uncutBy},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			adminURL := dbtarget.URL(c, test.engine)
			shadow := createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			profile := cuttingProfile(c, adminURL, shadow)
			dir := writeStepDirectory(c, [][]string{
				{"CREATE TABLE local_t (s String) ENGINE = MergeTree ORDER BY s"},
				{fmt.Sprintf(test.step, profile)},
			})

			got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir(), Env: append(os.Environ(), "PTAH_TRUST_REPLAY_SQL=1")},
				"migrations", "checkpoint",
				"--migrations-dir", dir,
				"--shadow-db", shadow+test.connection,
				"--dry-run",
			)

			c.Assert(got.ExitCode, qt.Equals, 0, historyComment(got))
		})
	}
}

// impersonatedUser creates a user whose settings profile sets
// timeout_overflow_mode to break, and a user that may impersonate it, both with
// every privilege on the database shadow names. It drops both when the test
// ends, and returns the first user's name and shadow connected as the second.
func impersonatedUser(c *qt.C, adminURL, shadow string) (target, connection string) {
	c.Helper()
	admin := connectDevDialect(c, adminURL)
	database := databaseNameOf(c, shadow)
	profile := cuttingProfile(c, adminURL, shadow)
	target = "ptah_as_" + database
	impersonator := "ptah_by_" + database
	for _, statement := range append([]string{
		"CREATE USER " + target + " IDENTIFIED BY '" + connectingRolePassword + "' SETTINGS PROFILE '" + profile + "'",
		"CREATE USER " + impersonator + " IDENTIFIED BY '" + connectingRolePassword + "'",
		"GRANT ALL ON " + database + ".* TO " + target,
		"GRANT ALL ON " + database + ".* TO " + impersonator,
		"GRANT IMPERSONATE ON " + target + " TO " + impersonator,
	}, catalogGrants(impersonator)...) {
		_, err := admin.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
	}
	c.Cleanup(func() {
		_, err := admin.ExecContext(context.WithoutCancel(c.Context()), "DROP USER IF EXISTS "+target+", "+impersonator)
		c.Check(err, qt.IsNil)
	})
	return target, connectedAs(c, shadow, impersonator)
}

// EXECUTE AS runs what follows it as another user, under that user's settings
// profile, which the replay did not read when it checked the session, so the
// replay refuses it on every run, in both forms, under a limit the
// impersonated user's profile cuts. The INSERT sets nothing the replay
// refuses, so the refusal is the only one the step meets: without it the step
// replays on a run that trusts its SQL and on one that does not. 24.10 parses
// neither EXECUTE AS nor GRANT IMPERSONATE.
func TestCheckpointShadowRefusesExecuteAsE2E(t *testing.T) {
	const (
		insert  = "INSERT INTO local_t SELECT toString(number) FROM numbers(3000)"
		alone   = "EXECUTE AS %[1]s;\n" + insert
		holding = "EXECUTE AS %[1]s " + insert
	)
	tests := []struct {
		name string
		step string
		env  []string
	}{
		{name: "26.11/alone", step: alone},
		{name: "26.11/holding the statement", step: holding},
		{name: "26.11/alone, trusted", step: alone, env: []string{"PTAH_TRUST_REPLAY_SQL=1"}},
		{name: "26.11/holding the statement, trusted", step: holding, env: []string{"PTAH_TRUST_REPLAY_SQL=1"}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			adminURL := dbtarget.URL(c, dbtarget.ClickHouse)
			shadow := createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			target, connection := impersonatedUser(c, adminURL, shadow)
			dir := writeStepDirectory(c, [][]string{
				{"CREATE TABLE local_t (s String) ENGINE = MergeTree ORDER BY s"},
				{fmt.Sprintf(test.step, target)},
			})

			got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir(), Env: append(os.Environ(), test.env...)},
				"migrations", "checkpoint",
				"--migrations-dir", dir,
				"--shadow-db", connection+"?max_execution_time=1",
				"--dry-run",
			)

			c.Assert(got.ExitCode, qt.Not(qt.Equals), 0, historyComment(got))
			c.Assert(got.Stderr, qt.Matches, `(?s).*rejects EXECUTE AS because it runs the statements after it, or the `+
				`statement it holds, as another user under that user's settings profile.*`)
		})
	}
}

// The statement a session limit cuts replays on a run that trusts its SQL
// where the dev URL bounds no limit its overflow mode cuts, and where it
// bounds one of another mode.
func TestCheckpointShadowReplaysAStatementWithACutModeE2E(t *testing.T) {
	tests := []struct {
		name       string
		engine     dbtarget.Engine
		connection string
	}{
		{name: "26.11/no limit", engine: dbtarget.ClickHouse},
		{name: "24.10/no limit", engine: dbtarget.ClickHouse2410},
		{name: "26.11/a limit of another mode", engine: dbtarget.ClickHouse, connection: "?max_rows_to_read=1000000000"},
		{name: "24.10/a limit of another mode", engine: dbtarget.ClickHouse2410, connection: "?max_rows_to_read=1000000000"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			shadow := createdDevDialectDatabase(c, dbtarget.URL(c, test.engine), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			dir := writeStepDirectory(c, [][]string{
				{"CREATE TABLE local_t (s String) ENGINE = MergeTree ORDER BY s"},
				{cutByTime},
			})

			got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir(), Env: append(os.Environ(), "PTAH_TRUST_REPLAY_SQL=1")},
				"migrations", "checkpoint",
				"--migrations-dir", dir,
				"--shadow-db", shadow+test.connection,
				"--dry-run",
			)

			c.Assert(got.ExitCode, qt.Equals, 0, historyComment(got))
		})
	}
}

// The target of a DROP, TRUNCATE, REPLACE or RENAME can stand in places the
// guard once did not read: further down a DROP list, after IF EXISTS or IF
// EMPTY, after REPLACE TABLE, or behind a refresh dependency called to in a
// view's TO. Each history reaches the victim database's table that way. The
// replay refuses it before the shadow runs it, on either line, and the victim
// keeps its table and its rows.
func TestCheckpointShadowRefusesAWriteToAnotherDatabaseE2E(t *testing.T) {
	histories := []struct {
		name      string
		statement string
	}{
		{name: "a DROP list", statement: "DROP TABLE local_t, %s.prod"},
		{name: "DROP IF EMPTY", statement: "DROP TABLE IF EMPTY %s.prod"},
		{name: "TRUNCATE IF EXISTS", statement: "TRUNCATE TABLE IF EXISTS %s.prod"},
		{name: "TRUNCATE IF EXISTS without TABLE", statement: "TRUNCATE IF EXISTS %s.prod"},
		{name: "REPLACE TABLE", statement: "REPLACE TABLE %s.prod (x Int32) ENGINE = MergeTree ORDER BY x"},
		{name: "RENAME IF EXISTS into it", statement: "RENAME TABLE IF EXISTS local_t TO %s.moved"},
		{name: "RENAME IF EXISTS out of it", statement: "RENAME TABLE local_t TO local_u, IF EXISTS %s.prod TO moved"},
		{
			name: "a view behind a dependency called to",
			statement: "CREATE MATERIALIZED VIEW mv REFRESH EVERY 1 YEAR DEPENDS ON to APPEND TO %s.prod " +
				"AS SELECT toInt32(99) AS x",
		},
	}
	type row struct {
		name      string
		engine    dbtarget.Engine
		statement string
	}
	var tests []row
	for _, history := range histories {
		tests = append(tests,
			row{name: "26.12 " + history.name, engine: dbtarget.ClickHouse, statement: history.statement},
			row{name: "24.10 " + history.name, engine: dbtarget.ClickHouse2410, statement: history.statement},
		)
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			adminURL := dbtarget.URL(c, test.engine)
			victim := victimDatabase(c, adminURL)
			shadow := createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			dir := writeStepDirectory(c, [][]string{
				{"CREATE TABLE local_t (x Int32) ENGINE = MergeTree ORDER BY x"},
				{fmt.Sprintf(test.statement, databaseNameOf(c, victim))},
			})

			got := runPtahIn(c, "migrations", "checkpoint",
				"--migrations-dir", dir,
				"--shadow-db", shadow,
				"--dry-run",
			)

			c.Assert(got.ExitCode, qt.Not(qt.Equals), 0, historyComment(got))
			c.Assert(got.Stderr, qt.Matches,
				`(?s).*clickhouse migration replay rejects cross-database target "\S+\.(prod|moved)" because .*`)
			c.Assert(catalogReadBack(c, victim, []string{victimRows, heldTables}), qt.DeepEquals,
				[][]string{{"2"}, {"prod MergeTree"}})
			c.Assert(catalogReadBack(c, shadow, []string{heldTables}), qt.DeepEquals, [][]string{{}})
		})
	}
}

// The same statements on the shadow database's own tables, qualified with it
// or not, replay on either line.
func TestCheckpointShadowReplaysWritesToTheShadowDatabaseE2E(t *testing.T) {
	tests := []struct {
		name   string
		engine dbtarget.Engine
	}{
		{name: "26.12", engine: dbtarget.ClickHouse},
		{name: "24.10", engine: dbtarget.ClickHouse2410},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			adminURL := dbtarget.URL(c, test.engine)
			victim := victimDatabase(c, adminURL)
			shadow := createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			shadowName := databaseNameOf(c, shadow)
			dir := writeStepDirectory(c, [][]string{
				{
					"CREATE TABLE a (x Int32) ENGINE = MergeTree ORDER BY x",
					"CREATE TABLE b (x Int32) ENGINE = MergeTree ORDER BY x",
					"CREATE TABLE c (x Int32) ENGINE = MergeTree ORDER BY x",
					"CREATE TABLE d (x Int32) ENGINE = MergeTree ORDER BY x",
				},
				{
					fmt.Sprintf("DROP TABLE a, %s.b", shadowName),
					fmt.Sprintf("TRUNCATE TABLE IF EXISTS %s.c", shadowName),
					"TRUNCATE IF EXISTS d",
					fmt.Sprintf("REPLACE TABLE %s.c (x Int32) ENGINE = MergeTree ORDER BY x", shadowName),
					fmt.Sprintf("RENAME TABLE IF EXISTS c TO %s.e, IF EXISTS gone TO other", shadowName),
					"EXCHANGE TABLES d AND e",
					"DROP TABLE IF EMPTY d",
				},
			})

			got := runPtahIn(c, "migrations", "checkpoint",
				"--migrations-dir", dir,
				"--shadow-db", shadow,
				"--dry-run",
			)

			c.Assert(got.ExitCode, qt.Equals, 0, historyComment(got))
			c.Assert(got.Stdout, qt.Contains, "CREATE TABLE `e` (")
			c.Assert(catalogReadBack(c, victim, []string{victimRows}), qt.DeepEquals, [][]string{{"2"}})
			c.Assert(catalogReadBack(c, shadow, []string{heldTables}), qt.DeepEquals, [][]string{{}})
		})
	}
}

// A statement can reach past the shadow database through another server, the
// work of other sessions or another database in ways the guard once did not
// read: REPLACE DICTIONARY with a source, or a dictionary or a key column
// called source that hid it; KILL and MOVE; a CLONE AS or a UUID before AS
// that hid the source table; and CHECK of another database's table. The
// replay refuses each before the shadow runs it, on either line. KILL names a
// query that does not exist: the server is shared.
func TestCheckpointShadowRefusesAStatementThatReachesPastItE2E(t *testing.T) {
	const source = " SOURCE(HTTP(url 'http://127.0.0.1:9/x' format 'CSV')) LAYOUT(FLAT()) LIFETIME(0)"
	histories := []struct {
		name    string
		history func(victim string) []string
		wantErr string
	}{
		{
			name: "REPLACE DICTIONARY with a source",
			history: func(string) []string {
				return []string{
					"CREATE DICTIONARY d (id UInt64, v String) PRIMARY KEY id SOURCE(NULL()) LAYOUT(FLAT()) LIFETIME(0)",
					"REPLACE DICTIONARY d (id UInt64, v String) PRIMARY KEY id" + source,
					"INSERT INTO local_t SELECT dictGet('d', 'v', toUInt64(1))",
				}
			},
			wantErr: `(?s).*clickhouse migration replay rejects HTTP dictionary source because .*`,
		},
		{
			name: "a key column called source",
			history: func(string) []string {
				return []string{
					"CREATE DICTIONARY d (source UInt64, id UInt64, v String) PRIMARY KEY source, id" +
						" SOURCE(HTTP(url 'http://127.0.0.1:9/x' format 'CSV')) LAYOUT(COMPLEX_KEY_HASHED()) LIFETIME(0)",
				}
			},
			wantErr: `(?s).*clickhouse migration replay rejects HTTP dictionary source because .*`,
		},
		{
			name: "KILL",
			history: func(string) []string {
				return []string{"KILL QUERY WHERE query_id = 'ptah-no-such-query'"}
			},
			wantErr: `(?s).*clickhouse migration replay rejects KILL because .*`,
		},
		{
			name: "MOVE",
			history: func(string) []string {
				return []string{"MOVE USER ptah_no_such_user TO local_directory"}
			},
			wantErr: `(?s).*clickhouse migration replay rejects MOVE because .*`,
		},
		{
			name: "CLONE AS",
			history: func(victim string) []string {
				return []string{fmt.Sprintf("CREATE TABLE copied CLONE AS %s.prod ENGINE = MergeTree ORDER BY x", victim)}
			},
			wantErr: `(?s).*clickhouse migration replay rejects \S+\.prod outside the dev database because .*`,
		},
		{
			name: "a UUID before AS",
			history: func(victim string) []string {
				return []string{fmt.Sprintf("CREATE TABLE copied UUID '11111111-2222-3333-4444-555555555555' "+
					"AS %s.prod ENGINE = MergeTree ORDER BY x", victim)}
			},
			wantErr: `(?s).*clickhouse migration replay rejects \S+\.prod outside the dev database because .*`,
		},
		{
			name: "CHECK TABLE",
			history: func(victim string) []string {
				return []string{fmt.Sprintf("CHECK TABLE %s.prod", victim)}
			},
			wantErr: `(?s).*clickhouse migration replay rejects cross-database target "\S+\.prod" because .*`,
		},
		{
			name: "a statement the guard does not know",
			history: func(victim string) []string {
				return []string{fmt.Sprintf("COPY %s.prod TO STDOUT", victim)}
			},
			wantErr: `(?s).*clickhouse migration replay rejects COPY statement because .*`,
		},
	}
	type row struct {
		name    string
		engine  dbtarget.Engine
		history func(victim string) []string
		wantErr string
	}
	var tests []row
	for _, history := range histories {
		tests = append(tests,
			row{name: "26.12 " + history.name, engine: dbtarget.ClickHouse, history: history.history, wantErr: history.wantErr},
			row{name: "24.10 " + history.name, engine: dbtarget.ClickHouse2410, history: history.history, wantErr: history.wantErr},
		)
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			adminURL := dbtarget.URL(c, test.engine)
			victim := victimDatabase(c, adminURL)
			shadow := createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			dir := writeStepDirectory(c, [][]string{
				{"CREATE TABLE local_t (s String) ENGINE = MergeTree ORDER BY s"},
				test.history(databaseNameOf(c, victim)),
			})

			got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir(), Timeout: inlineDiskTimeout},
				"migrations", "checkpoint",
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

// The confined forms of the same statements replay on either line: a table
// cloned from one of the shadow database, a dictionary replaced with a NULL
// source, and CHECK TABLE of its own table.
func TestCheckpointShadowReplaysTheConfinedFormsE2E(t *testing.T) {
	const dictionary = " (id UInt64, v String) PRIMARY KEY id SOURCE(NULL()) LAYOUT(FLAT()) LIFETIME(0)"
	tests := []struct {
		name   string
		engine dbtarget.Engine
	}{
		{name: "26.12", engine: dbtarget.ClickHouse},
		{name: "24.10", engine: dbtarget.ClickHouse2410},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			adminURL := dbtarget.URL(c, test.engine)
			shadow := createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			dir := writeStepDirectory(c, [][]string{
				{"CREATE TABLE events (x Int32) ENGINE = MergeTree ORDER BY x", "INSERT INTO events VALUES (1)"},
				{
					fmt.Sprintf("CREATE TABLE cloned CLONE AS %s.events ENGINE = MergeTree ORDER BY x",
						databaseNameOf(c, shadow)),
					"CHECK TABLE cloned",
					"CREATE DICTIONARY d" + dictionary,
					"REPLACE DICTIONARY d" + dictionary,
					"DROP DICTIONARY d",
				},
			})

			got := runPtahIn(c, "migrations", "checkpoint",
				"--migrations-dir", dir,
				"--shadow-db", shadow,
				"--dry-run",
			)

			c.Assert(got.ExitCode, qt.Equals, 0, historyComment(got))
			c.Assert(got.Stdout, qt.Contains, "CREATE TABLE `cloned` (")
			c.Assert(catalogReadBack(c, shadow, []string{heldTables}), qt.DeepEquals, [][]string{{}})
		})
	}
}

// ONLY and CONCURRENTLY are names to ClickHouse. A replay that read them as
// modifiers took the word after one for the name, so it accepted a view called
// only that writes into another database and a table called concurrently that
// takes another database's columns. It refuses both, on either line, and the
// shadow and the victim are as they were.
func TestCheckpointShadowRefusesAReachFromAnObjectNamedLikeAModifierE2E(t *testing.T) {
	histories := []struct {
		name    string
		history []string
		wantErr string
	}{
		{
			name: "a view called only that writes into it",
			history: []string{
				"CREATE MATERIALIZED VIEW only TO VICTIM.prod AS SELECT x FROM local_t",
				"INSERT INTO local_t VALUES (99)",
			},
			wantErr: `(?s).*clickhouse migration replay rejects cross-database target "\S+\.prod" because .*`,
		},
		{
			name:    "a table called concurrently that takes its columns",
			history: []string{"CREATE TABLE concurrently AS VICTIM.prod ENGINE = Memory"},
			wantErr: `(?s).*clickhouse migration replay rejects \S+\.prod outside the dev database because .*`,
		},
	}
	type row struct {
		name    string
		engine  dbtarget.Engine
		history []string
		wantErr string
	}
	var tests []row
	for _, history := range histories {
		tests = append(tests,
			row{name: "26.12 " + history.name, engine: dbtarget.ClickHouse, history: history.history, wantErr: history.wantErr},
			row{name: "24.10 " + history.name, engine: dbtarget.ClickHouse2410, history: history.history, wantErr: history.wantErr},
		)
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			adminURL := dbtarget.URL(c, test.engine)
			victim := victimDatabase(c, adminURL)
			shadow := createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			dir := writeStepDirectory(c, [][]string{
				{"CREATE TABLE local_t (x Int32) ENGINE = MergeTree ORDER BY x"},
				replacedArgs(strings.NewReplacer("VICTIM", databaseNameOf(c, victim)), test.history),
			})

			got := runPtahIn(c, "migrations", "checkpoint",
				"--migrations-dir", dir,
				"--shadow-db", shadow,
				"--dry-run",
			)

			c.Assert(got.ExitCode, qt.Not(qt.Equals), 0, historyComment(got))
			c.Assert(got.Stderr, qt.Matches, test.wantErr)
			c.Assert(catalogReadBack(c, victim, []string{victimRows, heldTables}), qt.DeepEquals,
				[][]string{{"2"}, {"prod MergeTree"}})
			c.Assert(catalogReadBack(c, shadow, []string{heldTables}), qt.DeepEquals, [][]string{{}})
		})
	}
}

// Tables called only and concurrently replay on either line. The server prints
// an ALTER TABLE with its action in parentheses, so a guard that read the word
// after the name as the name refused the statement as read otherwise.
func TestCheckpointShadowReplaysTablesNamedLikeAModifierE2E(t *testing.T) {
	tests := []struct {
		name   string
		engine dbtarget.Engine
	}{
		{name: "26.12", engine: dbtarget.ClickHouse},
		{name: "24.10", engine: dbtarget.ClickHouse2410},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			adminURL := dbtarget.URL(c, test.engine)
			shadow := createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			dir := writeStepDirectory(c, [][]string{
				{
					"CREATE TABLE only (x Int32) ENGINE = MergeTree ORDER BY x",
					"CREATE TABLE concurrently (x Int32) ENGINE = MergeTree ORDER BY x",
				},
				{
					"ALTER TABLE only ADD COLUMN added_to_only Int32",
					"ALTER TABLE concurrently ADD COLUMN added_to_concurrently Int32",
					"CREATE MATERIALIZED VIEW copied TO only AS SELECT x FROM concurrently",
				},
			})

			got := runPtahIn(c, "migrations", "checkpoint",
				"--migrations-dir", dir,
				"--shadow-db", shadow,
				"--dry-run",
			)

			c.Assert(got.ExitCode, qt.Equals, 0, historyComment(got))
			c.Assert(got.Stdout, qt.Contains, "added_to_only")
			c.Assert(got.Stdout, qt.Contains, "added_to_concurrently")
			c.Assert(catalogReadBack(c, shadow, []string{heldTables}), qt.DeepEquals, [][]string{{}})
		})
	}
}
