//go:build integration

package integration_test

import (
	"fmt"
	"os"
	"strings"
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
