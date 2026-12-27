//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// viewCredentials are views whose query holds a credential in each form the
// server hides, and one that 24.10 prints: the login of an address. The server
// connects to nothing when it creates them.
const viewCredentials = "CREATE TABLE src (id UInt64, s String) ENGINE = MergeTree ORDER BY id;\n" +
	"CREATE VIEW by_key AS SELECT id FROM s3('http://localhost:9999/bucket/x.csv', 'AKIA', 'S3cretKey', 'CSV', 'id UInt64') WHERE id > 0;\n" +
	"CREATE VIEW by_login AS SELECT id FROM url('http://u:" + "S3cretKey@localhost:9999/x.csv', 'CSV', 'id UInt64');\n" +
	"CREATE VIEW by_header AS SELECT id FROM url('http://localhost:9999/x.csv', 'CSV', 'id UInt64', headers('Authorization'='Bearer S3cretKey')) WHERE id = 1 AND id > 0;\n" +
	"CREATE MATERIALIZED VIEW stored ENGINE = MergeTree ORDER BY id AS SELECT id, encrypt('aes-256-ofb', s, 'S3cretKeyS3cretKeyS3cretKeyS3cre') AS e FROM src;\n"

// ClickHouse returns the query of a view with [HIDDEN] in place of a credential.
// A view that did not change plans nothing, and a materialized view keeps its
// rows. Another change of the query is planned with the declared credential. What
// Ptah reads, logs and records never holds one.
func TestClickHouseViewWithACredentialE2E(t *testing.T) {
	for _, line := range storedViewLines {
		t.Run(line.name, func(t *testing.T) {
			c := qt.New(t)
			url := createdDevDialectDatabase(c, dbtarget.URL(c, line.engine), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			apply := func(schema string) (string, string) {
				result := runPtahIn(c, "schema", "apply", "--db-url", url, "--schema-file", writtenSchema(c, schema), "--auto-approve")
				c.Assert(result.ExitCode, qt.Equals, 0, historyComment(result))
				return result.Stdout, result.Stderr
			}
			apply(viewCredentials)
			_, err := connectDevDialect(c, url).ExecContext(c.Context(), "INSERT INTO src VALUES (1, 'x')")
			c.Assert(err, qt.IsNil)

			again, warned := apply(viewCredentials)
			inspected := runPtahIn(c, "schema", "inspect", "--db-url", url, "--format", "sql")
			changed, _ := apply(strings.ReplaceAll(viewCredentials, "WHERE id > 0", "WHERE id > 1"))
			settled, _ := apply(strings.ReplaceAll(viewCredentials, "WHERE id > 0", "WHERE id > 1"))

			c.Assert(again, qt.Equals, "Schema is synced, no changes to be made.\n")
			c.Assert(warned, qt.Contains, "[view by_header view by_key view by_login materialized view stored]")
			c.Assert(inspected.ExitCode, qt.Equals, 0, historyComment(inspected))
			c.Assert(strings.Count(inspected.Stdout, "[HIDDEN]"), qt.Equals, 4)
			c.Assert(warned+inspected.Stdout+inspected.Stderr, qt.Not(qt.Contains), "S3cret")
			c.Assert(strings.Count(changed, "VIEW"), qt.Equals, 1)
			c.Assert(changed, qt.Contains, "'S3cretKey'")
			c.Assert(settled, qt.Equals, "Schema is synced, no changes to be made.\n")
			c.Assert(catalogReadBack(c, url, []string{"SELECT toString(count()) FROM stored"}), qt.DeepEquals, [][]string{{"1"}})
		})
	}
}

// A statement the server refuses is quoted by the error, by the log of the run
// and by the rows Ptah records in the database, each time without its credential.
func TestClickHouseFailureHidesACredentialE2E(t *testing.T) {
	const view = "CREATE VIEW v AS SELECT nosuch FROM url('http://u:" + "S3cretKey@localhost:9999/x.csv', 'CSV', 'id UInt64');\n"
	for _, line := range storedViewLines {
		t.Run(line.name, func(t *testing.T) {
			c := qt.New(t)
			url := createdDevDialectDatabase(c, dbtarget.URL(c, line.engine), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			migrations := c.TempDir()
			c.Assert(os.WriteFile(filepath.Join(migrations, "0000000001_v.up.sql"), []byte(view), 0o600), qt.IsNil)
			c.Assert(os.WriteFile(filepath.Join(migrations, "0000000001_v.down.sql"), []byte("DROP VIEW v;\n"), 0o600), qt.IsNil)

			applied := runPtahIn(c, "schema", "apply", "--db-url", url, "--schema-file", writtenSchema(c, view), "--auto-approve")
			dryRun := runPtahIn(c, "migrations", "up", "--db-url", url, "--migrations-dir", migrations, "--dry-run", "--verbose")
			up := runPtahIn(c, "migrations", "up", "--db-url", url, "--migrations-dir", migrations, "--verbose")
			status := runPtahIn(c, "migrations", "status", "--db-url", url, "--migrations-dir", migrations)
			tables := catalogReadBack(c, url, []string{"SELECT name FROM system.tables WHERE database = currentDatabase()"})[0]
			var recorded strings.Builder
			for _, table := range tables {
				for _, row := range catalogReadBack(c, url, []string{"SELECT formatRow('JSONEachRow', *) FROM `" + table + "`"})[0] {
					recorded.WriteString(row)
				}
			}

			c.Assert(applied.ExitCode, qt.Equals, 2, historyComment(applied))
			c.Assert(applied.Stderr, qt.Contains, "nosuch")
			c.Assert(applied.Stderr, qt.Contains, "url('http://[HIDDEN]@localhost:9999/x.csv'")
			c.Assert(up.ExitCode, qt.Equals, 2, historyComment(up))
			c.Assert(up.Stderr, qt.Contains, "url('http://[HIDDEN]@localhost:9999/x.csv'")
			c.Assert(recorded.String(), qt.Contains, "[HIDDEN]@localhost:9999")
			for _, text := range []string{applied.Stderr, dryRun.Stdout, dryRun.Stderr, up.Stdout, up.Stderr, status.Stdout, status.Stderr, recorded.String()} {
				c.Assert(text, qt.Not(qt.Contains), "S3cret")
			}
		})
	}
}
