//go:build integration

package integration_test

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/dbtarget"
)

// storedSecurity reads what each view of the URL's database says between its
// name and its query about whose rights it runs with, empty for a view without
// the clause. 26.3 and later write a comment behind the clause. 24.10 writes it
// behind the query, and puts the query in parentheses then.
const storedSecurity = "SELECT name || ': ' || extract(create_table_query, " +
	"'((?:DEFINER = |SQL SECURITY )[^\\n]*?)(?: COMMENT [^\\n]*?)? AS [(]?SELECT') " +
	"FROM system.tables WHERE database = currentDatabase() AND engine LIKE '%View' ORDER BY name"

// viewDefiner creates an account on the server of adminURL that may run the
// views of database, and returns its name.
func viewDefiner(c *qt.C, adminURL, database string) string {
	c.Helper()
	admin := connectDevDialect(c, adminURL)
	name := "definer_" + database
	for _, statement := range []string{
		"CREATE USER " + name + " IDENTIFIED BY '" + connectingRolePassword + "'",
		"GRANT SELECT, INSERT, CREATE TABLE, DROP TABLE ON *.* TO " + name,
	} {
		_, err := admin.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
	}
	c.Cleanup(func() {
		// 26.12 keeps a user that a view still names, and the databases of the
		// test go after this account does.
		ctx := context.WithoutCancel(c.Context())
		dropRefreshingViews(ctx, c, admin, database)
		_, viewsErr := admin.ExecContext(ctx, "DROP DATABASE IF EXISTS "+database+" SYNC")
		_, userErr := admin.ExecContext(ctx, "DROP USER IF EXISTS "+name)
		c.Check(viewsErr, qt.IsNil)
		c.Check(userErr, qt.IsNil)
	})
	return name
}

// dropRefreshingViews drops the refreshable views of database. A refresh that
// still runs creates the table it fills, and 24.10 fails a DROP DATABASE that
// meets it with "New table appeared in database being dropped or detached".
// The DROP of the view ends its refresh first.
func dropRefreshingViews(ctx context.Context, c *qt.C, admin *dbschema.DatabaseConnection, database string) {
	c.Helper()
	var views []string
	err := admin.QueryRowContext(ctx, "SELECT groupArray(view) FROM system.view_refreshes WHERE database = ?", database).Scan(&views)
	c.Check(err, qt.IsNil)
	for _, view := range views {
		_, err := admin.ExecContext(ctx, "DROP TABLE IF EXISTS "+database+".`"+view+"` SYNC")
		c.Check(err, qt.IsNil, qt.Commentf("%s", view))
	}
}

// securedDatabase creates a database on engine that holds statements, with
// {bob} in them replaced by an account that may run its views. It returns the
// database URL and the account.
func securedDatabase(c *qt.C, engine dbtarget.Engine, statements ...string) (url, bob string) {
	c.Helper()
	adminURL := dbtarget.URL(c, engine)
	url = createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
	bob = viewDefiner(c, adminURL, databaseNameOf(c, url))
	conn := connectDevDialect(c, url)
	for _, statement := range statements {
		_, err := conn.ExecContext(c.Context(), strings.ReplaceAll(statement, "{bob}", bob))
		c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
	}
	return url, bob
}

func writtenSchema(c *qt.C, text string) string {
	c.Helper()
	file := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(file, []byte(text), 0o600), qt.IsNil)
	return file
}

const (
	securitySource = "CREATE TABLE src (id UInt64, definer UInt64) ENGINE = MergeTree ORDER BY id"
	securityTarget = "CREATE TABLE dst (id UInt64) ENGINE = MergeTree ORDER BY id"
	// leftoverProbe is the view an interrupted plan leaves behind.
	leftoverProbe = "CREATE VIEW _ptah_view_security_probe DEFINER = {bob} SQL SECURITY DEFINER AS SELECT 1 AS probe"
)

// An export states whose rights each view runs with, so a database made from it
// gives nobody other rights. Left out, a plain view reads its tables with the
// rights of the reader, and a materialized view refuses the insert of an account
// that may not read its source.
func TestClickHouseViewSecurityReadsBackE2E(t *testing.T) {
	statements := []string{
		securitySource, securityTarget,
		"CREATE VIEW v_bare AS SELECT id FROM src",
		"CREATE VIEW v_definer DEFINER = {bob} SQL SECURITY DEFINER AS SELECT id FROM src",
		"CREATE VIEW v_invoker SQL SECURITY INVOKER AS SELECT id FROM src",
		"CREATE VIEW v_none SQL SECURITY NONE AS SELECT id FROM src",
		"CREATE MATERIALIZED VIEW m_bare ENGINE = MergeTree ORDER BY id AS SELECT id FROM src",
		"CREATE MATERIALIZED VIEW m_key ENGINE = MergeTree ORDER BY definer DEFINER = {bob} SQL SECURITY DEFINER AS SELECT id, definer FROM src",
		"CREATE MATERIALIZED VIEW m_none (id UInt32) ENGINE = MergeTree ORDER BY id SQL SECURITY NONE AS SELECT id FROM src",
		"CREATE MATERIALIZED VIEW m_to TO dst DEFINER = {bob} SQL SECURITY DEFINER AS SELECT id FROM src",
	}
	for _, line := range storedViewLines {
		t.Run(line.name, func(t *testing.T) {
			c := qt.New(t)
			url, bob := securedDatabase(c, line.engine, statements...)
			copied := createdDevDialectDatabase(c, dbtarget.URL(c, line.engine), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			definer := "DEFINER = " + bob + " SQL SECURITY DEFINER"
			want := [][]string{{
				"m_bare: ", "m_key: " + definer, "m_none: SQL SECURITY NONE", "m_to: " + definer,
				"v_bare: ", "v_definer: " + definer, "v_invoker: SQL SECURITY INVOKER", "v_none: SQL SECURITY NONE",
			}}

			inspected := runPtahIn(c, "schema", "inspect", "--db-url", url, "--format", "sql")
			schema := writtenSchema(c, inspected.Stdout)
			drift := runPtahIn(c, "schema", "drift", "--db-url", url, "--schema-file", schema)
			applied := runPtahIn(c, "schema", "apply", "--db-url", copied, "--schema-file", schema, "--auto-approve")
			again := runPtahIn(c, "schema", "drift", "--db-url", copied, "--schema-file", schema)

			c.Assert(inspected.ExitCode, qt.Equals, 0, historyComment(inspected))
			c.Assert(inspected.Stdout, qt.Not(qt.Contains), "not captured")
			c.Assert(drift.Stdout, qt.Equals, "No schema drift detected.\n", historyComment(drift))
			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(again.Stdout, qt.Equals, "No schema drift detected.\n", historyComment(again))
			c.Assert(catalogReadBack(c, url, []string{storedSecurity}), qt.DeepEquals, want)
			c.Assert(catalogReadBack(c, copied, []string{storedSecurity}), qt.DeepEquals, want)
		})
	}
}

// A migration changes the clause of each view, and keeps the comment of a plain
// view and the rows a materialized one holds. Its rollback gives each view the
// clause it had. A plain view that had none runs as INVOKER. A materialized view
// that had none keeps the new one, which the down file says.
func TestClickHouseViewSecurityChangesAndRollsBackE2E(t *testing.T) {
	held := []string{
		securitySource,
		"CREATE VIEW v_bare AS SELECT id FROM src",
		"CREATE VIEW v_definer DEFINER = {bob} SQL SECURITY DEFINER AS SELECT id FROM src",
		"ALTER TABLE v_definer MODIFY COMMENT 'the open orders'",
		"CREATE MATERIALIZED VIEW m_bare ENGINE = MergeTree ORDER BY id AS SELECT id FROM src",
		"CREATE MATERIALIZED VIEW m_definer ENGINE = MergeTree ORDER BY id DEFINER = {bob} SQL SECURITY DEFINER AS SELECT id FROM src",
		"INSERT INTO src VALUES (7, 1)",
	}
	const declared = securitySource + `;
CREATE VIEW v_bare DEFINER = {bob} AS SELECT id FROM src;
CREATE VIEW v_definer SQL SECURITY INVOKER AS SELECT id FROM src;
CREATE MATERIALIZED VIEW m_bare ENGINE = MergeTree ORDER BY id SQL SECURITY NONE AS SELECT id FROM src;
CREATE MATERIALIZED VIEW m_definer ENGINE = MergeTree ORDER BY id SQL SECURITY NONE AS SELECT id FROM src;
`
	state := []string{
		storedSecurity, "SELECT toString(id) FROM m_bare", "SELECT toString(id) FROM m_definer",
		"SELECT comment FROM system.tables WHERE database = currentDatabase() AND name = 'v_definer'",
	}
	for _, line := range storedViewLines {
		t.Run(line.name, func(t *testing.T) {
			c := qt.New(t)
			url, bob := securedDatabase(c, line.engine, held...)
			definer := "DEFINER = " + bob + " SQL SECURITY DEFINER"
			schema := writtenSchema(c, strings.ReplaceAll(declared, "{bob}", bob))
			migrations := c.TempDir()

			generated := runPtahIn(c, "migrations", "generate", "--db-url", url, "--schema-file", schema, "--migrations-dir", migrations, "--name", "security")
			up := runPtahIn(c, "migrations", "up", "--db-url", url, "--migrations-dir", migrations)
			changed := catalogReadBack(c, url, state)
			drift := runPtahIn(c, "schema", "drift", "--db-url", url, "--schema-file", schema)
			down := runPtahIn(c, "migrations", "down", "--db-url", url, "--migrations-dir", migrations, "--target", "0", "--confirm")

			c.Assert(generated.ExitCode, qt.Equals, 0, historyComment(generated))
			c.Assert(up.ExitCode, qt.Equals, 0, historyComment(up))
			c.Assert(changed, qt.DeepEquals, [][]string{
				{"m_bare: SQL SECURITY NONE", "m_definer: SQL SECURITY NONE", "v_bare: " + definer, "v_definer: SQL SECURITY INVOKER"},
				{"7"}, {"7"}, {"the open orders"},
			})
			c.Assert(drift.Stdout, qt.Equals, "No schema drift detected.\n", historyComment(drift))
			c.Assert(down.ExitCode, qt.Equals, 0, historyComment(down))
			c.Assert(catalogReadBack(c, url, state), qt.DeepEquals, [][]string{
				{"m_bare: SQL SECURITY NONE", "m_definer: " + definer, "v_bare: SQL SECURITY INVOKER", "v_definer: " + definer},
				{"7"}, {"7"}, {"the open orders"},
			})
			files, err := filepath.Glob(filepath.Join(migrations, "*.down.sql"))
			c.Assert(err, qt.IsNil)
			c.Assert(files, qt.HasLen, 1)
			text, err := os.ReadFile(files[0])
			c.Assert(err, qt.IsNil)
			c.Assert(string(text), qt.Contains, "Materialized view m_bare had no SQL SECURITY clause, and ClickHouse has no statement that takes one away.")
		})
	}
}

// The rollback of a migration that removes a plain view creates it with the
// clause it had, beside a table the same migration removes. Without the clause
// the view reads its tables with the rights of its reader.
func TestClickHouseRemovedViewComesBackWithItsSecurityE2E(t *testing.T) {
	held := []string{
		securitySource, "CREATE TABLE gone (id UInt64) ENGINE = MergeTree ORDER BY id",
		"CREATE VIEW v DEFINER = {bob} SQL SECURITY DEFINER AS SELECT id FROM src",
	}
	for _, line := range storedViewLines {
		t.Run(line.name, func(t *testing.T) {
			c := qt.New(t)
			url, bob := securedDatabase(c, line.engine, held...)
			migrations := c.TempDir()

			generated := runPtahIn(c, "migrations", "generate", "--db-url", url, "--schema-file", writtenSchema(c, securitySource+";"),
				"--migrations-dir", migrations, "--name", "removal")
			up := runPtahIn(c, "migrations", "up", "--db-url", url, "--migrations-dir", migrations, "--allow-destructive")
			removed := catalogReadBack(c, url, []string{storedSecurity})
			down := runPtahIn(c, "migrations", "down", "--db-url", url, "--migrations-dir", migrations, "--target", "0", "--confirm")

			c.Assert(generated.ExitCode, qt.Equals, 0, historyComment(generated))
			c.Assert(up.ExitCode, qt.Equals, 0, historyComment(up))
			c.Assert(removed, qt.DeepEquals, [][]string{{}})
			c.Assert(down.ExitCode, qt.Equals, 0, historyComment(down))
			c.Assert(catalogReadBack(c, url, []string{storedSecurity}), qt.DeepEquals, [][]string{{"v: DEFINER = " + bob + " SQL SECURITY DEFINER"}})
		})
	}
}

// ClickHouse asks an account for SET DEFINER on the account a clause names. A
// plan that drops a view to create it again asks for every clause ahead of its
// first DROP. Without that, the refused statement comes after a DROP, and the
// database is left without a view and its rows.
func TestClickHouseRefusedDefinerKeepsEveryViewE2E(t *testing.T) {
	const heldTable = "CREATE TABLE t (id UInt64) ENGINE = MergeTree ORDER BY id"
	held := []string{
		securitySource,
		"CREATE MATERIALIZED VIEW a ENGINE = MergeTree ORDER BY tuple() AS SELECT id FROM src",
		"CREATE MATERIALIZED VIEW b ENGINE = MergeTree ORDER BY tuple() DEFINER = {bob} SQL SECURITY DEFINER AS SELECT id FROM src",
		"CREATE VIEW c AS SELECT id FROM src",
		heldTable,
		"INSERT INTO src VALUES (7, 1)",
		"INSERT INTO t VALUES (7)",
	}
	const (
		sameT    = heldTable + ";\n"
		sameA    = "CREATE MATERIALIZED VIEW a ENGINE = MergeTree ORDER BY tuple() AS SELECT id FROM src;\n"
		changedA = "CREATE MATERIALIZED VIEW a ENGINE = MergeTree ORDER BY tuple() AS SELECT id + 1 AS id FROM src;\n"
		sameB    = "CREATE MATERIALIZED VIEW b ENGINE = MergeTree ORDER BY tuple() AS SELECT id FROM src;\n"
		sameC    = "CREATE VIEW c AS SELECT id FROM src;\n"
	)
	files := []struct{ name, views string }{
		{"a replaced view", sameT + changedA + "CREATE MATERIALIZED VIEW b ENGINE = MergeTree ORDER BY tuple() AS SELECT id + 1 AS id FROM src;\n" + sameC},
		{"a view that becomes a plain one", sameT + changedA + "CREATE VIEW b AS SELECT id FROM src;\n" + sameC},
		{"a changed clause of a kept view", sameT + changedA + sameB + "CREATE VIEW c DEFINER = {bob} SQL SECURITY DEFINER AS SELECT id FROM src;\n"},
		{"a new view", sameT + changedA + sameB + sameC + "CREATE VIEW d DEFINER = {bob} SQL SECURITY DEFINER AS SELECT id FROM src;\n"},
		{"a view that takes the name of a table", sameA + sameB + sameC + "CREATE VIEW t DEFINER = {bob} SQL SECURITY DEFINER AS SELECT id FROM src;\n"},
	}
	state := []string{storedSecurity, "SELECT toString(id) FROM a", "SELECT toString(id) FROM b", "SELECT toString(id) FROM t"}
	for _, line := range storedViewLines {
		for _, file := range files {
			t.Run(line.name+"/"+file.name, func(t *testing.T) {
				c := qt.New(t)
				url, bob := securedDatabase(c, line.engine, held...)
				account := profileUser(c, dbtarget.URL(c, line.engine), url, "max_threads = 1")
				schema := writtenSchema(c, securitySource+";\n"+strings.ReplaceAll(file.views, "{bob}", bob))
				before := catalogReadBack(c, url, state)

				refused := runPtahIn(c, "schema", "apply", "--db-url", account, "--schema-file", schema, "--auto-approve")

				c.Assert(refused.ExitCode, qt.Not(qt.Equals), 0, historyComment(refused))
				c.Assert(refused.Stderr, qt.Contains, "SET DEFINER ON "+bob, historyComment(refused))
				c.Assert(before[1:], qt.DeepEquals, [][]string{{"7"}, {"7"}, {"7"}})
				c.Assert(catalogReadBack(c, url, state), qt.DeepEquals, before)
			})
		}
	}
}

// A refreshable view replaces its table on each refresh as its definer. 26.3 and
// later refuse to create one whose definer lacks the rights for that, and 24.10
// creates it. Where the server refuses, the plan stops ahead of the DROP.
func TestClickHouseReplacedRefreshableViewAsksForTheRightsOfItsDefinerE2E(t *testing.T) {
	held := []string{
		securitySource,
		"CREATE MATERIALIZED VIEW m REFRESH EVERY 1 YEAR ENGINE = MergeTree ORDER BY tuple() EMPTY " +
			"DEFINER = {bob} SQL SECURITY DEFINER AS SELECT id FROM src",
		"REVOKE DROP TABLE ON *.* FROM {bob}",
	}
	withProbe := append(slices.Clone(held), leftoverProbe)
	const declared = securitySource + ";\nCREATE MATERIALIZED VIEW m REFRESH EVERY 1 YEAR ENGINE = MergeTree ORDER BY tuple() AS SELECT id + 1 AS id FROM src;\n"
	const query = "SELECT as_select LIKE '%id + 1%' ? 'changed' : 'held' FROM system.tables WHERE database = currentDatabase() AND name = 'm'"
	tests := []struct {
		name     string
		engine   dbtarget.Engine
		held     []string
		exitCode int
		stderr   string
		query    string
	}{
		{name: "26.11", engine: dbtarget.ClickHouse, held: held, exitCode: 2, stderr: "DROP TABLE", query: "held"},
		{name: "26.11 with a leftover probe", engine: dbtarget.ClickHouse, held: withProbe, exitCode: 2, stderr: "DROP TABLE", query: "held"},
		{name: "24.10", engine: dbtarget.ClickHouse2410, held: held, query: "changed"},
		{name: "24.10 with a leftover probe", engine: dbtarget.ClickHouse2410, held: withProbe, query: "changed"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			url, bob := securedDatabase(c, test.engine, test.held...)

			applied := runPtahIn(c, "schema", "apply", "--db-url", url, "--schema-file", writtenSchema(c, declared), "--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, test.exitCode, historyComment(applied))
			c.Assert(applied.Stderr, qt.Contains, test.stderr)
			c.Assert(catalogReadBack(c, url, []string{storedSecurity, query}), qt.DeepEquals,
				[][]string{{"m: DEFINER = " + bob + " SQL SECURITY DEFINER"}, {test.query}})
		})
	}
}

// The account that applies the plan becomes the definer of a refreshable view
// that names none, so the server checks the rights of that account. The probe
// asks ahead of the DROP there too, with the clause and without one. 24.10
// checks no rights of a definer.
func TestClickHouseRefreshableViewAsksForTheRightsOfTheApplyingAccountE2E(t *testing.T) {
	held := []string{
		securitySource,
		"INSERT INTO src VALUES (7, 1)",
		"CREATE MATERIALIZED VIEW m REFRESH EVERY 1 YEAR ENGINE = MergeTree ORDER BY tuple() SQL SECURITY NONE AS SELECT id FROM src",
		"SYSTEM WAIT VIEW m",
		"CREATE VIEW v AS SELECT id FROM src",
	}
	const schedule = " REFRESH EVERY 1 YEAR ENGINE = MergeTree ORDER BY tuple() "
	files := []struct{ name, views string }{
		{
			"a clause that names no account",
			"CREATE MATERIALIZED VIEW m" + schedule + "SQL SECURITY DEFINER AS SELECT id + 1 AS id FROM src;\nCREATE VIEW v AS SELECT id FROM src;\n",
		},
		{
			"a plain view that begins to refresh",
			"CREATE MATERIALIZED VIEW m" + schedule + "AS SELECT id FROM src;\nCREATE MATERIALIZED VIEW v" + schedule + "AS SELECT id FROM src;\n",
		},
	}
	state := []string{storedSecurity, "SELECT toString(id) FROM m", "SELECT engine FROM system.tables WHERE database = currentDatabase() AND name = 'v'"}
	for _, file := range files {
		t.Run(file.name, func(t *testing.T) {
			c := qt.New(t)
			url, _ := securedDatabase(c, dbtarget.ClickHouse, held...)
			account := profileUser(c, dbtarget.URL(c, dbtarget.ClickHouse), url, "max_threads = 1")
			database := databaseNameOf(c, url)
			_, err := connectDevDialect(c, url).ExecContext(c.Context(), "REVOKE INSERT ON "+database+".* FROM ptah_"+database)
			c.Assert(err, qt.IsNil)

			refused := runPtahIn(c, "schema", "apply", "--db-url", account, "--schema-file", writtenSchema(c, securitySource+";\n"+file.views), "--auto-approve")

			c.Assert(refused.ExitCode, qt.Equals, 2, historyComment(refused))
			c.Assert(refused.Stderr, qt.Contains, "INSERT", historyComment(refused))
			c.Assert(catalogReadBack(c, url, state), qt.DeepEquals, [][]string{{"m: SQL SECURITY NONE", "v: "}, {"7"}, {"View"}})
		})
	}
}

// An interrupted plan leaves its probe behind. No read reports the view, and the
// next plan that asks the server drops it. Reported, it would get a second DROP
// at the end of that plan, and the server refuses to drop a view that is gone.
func TestClickHouseLeftoverProbeIsDroppedByTheNextPlanE2E(t *testing.T) {
	const declared = securitySource + ";\nCREATE MATERIALIZED VIEW m ENGINE = MergeTree ORDER BY tuple() AS SELECT id + 1 AS id FROM src;\n"
	probes := []struct{ name, statement string }{
		{"a view", leftoverProbe},
		{
			"a refreshable view",
			"CREATE MATERIALIZED VIEW _ptah_view_security_probe REFRESH EVERY 1 YEAR ENGINE = MergeTree ORDER BY tuple() EMPTY " +
				"DEFINER = {bob} SQL SECURITY DEFINER AS SELECT 1 AS probe",
		},
	}
	for _, line := range storedViewLines {
		for _, probe := range probes {
			t.Run(line.name+"/"+probe.name, func(t *testing.T) {
				c := qt.New(t)
				url, bob := securedDatabase(c, line.engine,
					securitySource,
					"CREATE MATERIALIZED VIEW m ENGINE = MergeTree ORDER BY tuple() DEFINER = {bob} SQL SECURITY DEFINER AS SELECT id FROM src",
					probe.statement,
				)
				schema := writtenSchema(c, declared)

				export := runPtahIn(c, "schema", "inspect", "--db-url", url, "--format", "sql")
				applied := runPtahIn(c, "schema", "apply", "--db-url", url, "--schema-file", schema, "--auto-approve")
				drift := runPtahIn(c, "schema", "drift", "--db-url", url, "--schema-file", schema)

				c.Assert(export.ExitCode, qt.Equals, 0, historyComment(export))
				c.Assert(export.Stdout+export.Stderr, qt.Not(qt.Contains), "_ptah_view_security_probe")
				c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
				c.Assert(drift.Stdout, qt.Equals, "No schema drift detected.\n", historyComment(drift))
				c.Assert(catalogReadBack(c, url, []string{storedSecurity}), qt.DeepEquals, [][]string{{"m: DEFINER = " + bob + " SQL SECURITY DEFINER"}})
			})
		}
	}
}

// A clause that names no account takes any definer, so a view that is written
// again keeps the one it has, also where a plain view becomes a materialized one
// or the reverse. Sent to the server without a name, the clause gives the view
// to the account that applies the plan.
func TestClickHouseUnnamedDefinerKeepsTheAccountE2E(t *testing.T) {
	held := []string{
		securitySource,
		"CREATE MATERIALIZED VIEW m ENGINE = MergeTree ORDER BY tuple() DEFINER = {bob} SQL SECURITY DEFINER AS SELECT id FROM src",
		"CREATE VIEW v DEFINER = {bob} SQL SECURITY DEFINER AS SELECT id FROM src",
		"CREATE VIEW stored DEFINER = {bob} SQL SECURITY DEFINER AS SELECT id FROM src",
		"CREATE MATERIALIZED VIEW plain ENGINE = MergeTree ORDER BY tuple() DEFINER = {bob} SQL SECURITY DEFINER AS SELECT id FROM src",
	}
	const declared = securitySource + `;
CREATE MATERIALIZED VIEW stored ENGINE = MergeTree ORDER BY tuple() SQL SECURITY DEFINER AS SELECT id FROM src;
CREATE VIEW plain SQL SECURITY DEFINER AS SELECT id FROM src;
CREATE MATERIALIZED VIEW m ENGINE = MergeTree ORDER BY tuple() SQL SECURITY DEFINER AS SELECT id + 1 AS id FROM src;
CREATE VIEW v SQL SECURITY DEFINER AS SELECT id + 1 AS id FROM src;
`
	for _, line := range storedViewLines {
		t.Run(line.name, func(t *testing.T) {
			c := qt.New(t)
			url, bob := securedDatabase(c, line.engine, held...)
			schema := writtenSchema(c, declared)

			applied := runPtahIn(c, "schema", "apply", "--db-url", url, "--schema-file", schema, "--auto-approve")
			drift := runPtahIn(c, "schema", "drift", "--db-url", url, "--schema-file", schema)

			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(drift.Stdout, qt.Equals, "No schema drift detected.\n", historyComment(drift))
			c.Assert(catalogReadBack(c, url, []string{storedSecurity}), qt.DeepEquals, [][]string{{
				"m: DEFINER = " + bob + " SQL SECURITY DEFINER", "plain: DEFINER = " + bob + " SQL SECURITY DEFINER",
				"stored: DEFINER = " + bob + " SQL SECURITY DEFINER", "v: DEFINER = " + bob + " SQL SECURITY DEFINER",
			}})
		})
	}
}

// The server writes the account that runs the statement into a clause that
// names none. A checkpoint is replayed under the shadow connection, whose
// account is no part of the history, so the file names no account there and
// keeps the one the history names.
func TestClickHouseCheckpointLeavesOutTheReplayAccountE2E(t *testing.T) {
	for _, line := range storedViewLines {
		t.Run(line.name, func(t *testing.T) {
			c := qt.New(t)
			shadow, bob := securedDatabase(c, line.engine)
			history := []string{
				securitySource,
				"CREATE VIEW v_bob DEFINER = " + bob + " SQL SECURITY DEFINER AS SELECT id FROM src",
				"CREATE VIEW v_own SQL SECURITY DEFINER AS SELECT id FROM src",
				"CREATE MATERIALIZED VIEW m_own ENGINE = MergeTree ORDER BY id DEFINER = CURRENT_USER SQL SECURITY DEFINER AS SELECT id FROM src",
			}

			got := runPtahIn(c, "migrations", "checkpoint", "--dry-run", "--trust-replay-sql", "--shadow-db", shadow,
				"--migrations-dir", writeStepDirectory(c, [][]string{history}))

			c.Assert(got.ExitCode, qt.Equals, 0, historyComment(got))
			c.Assert(got.Stdout, qt.Contains, "CREATE VIEW `v_bob` DEFINER = `"+bob+"` SQL SECURITY DEFINER AS\n")
			c.Assert(got.Stdout, qt.Contains, "CREATE VIEW `v_own` SQL SECURITY DEFINER AS\n")
			c.Assert(got.Stdout, qt.Contains, "CREATE MATERIALIZED VIEW `m_own` ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 8192 SQL SECURITY DEFINER AS\n")
		})
	}
}
