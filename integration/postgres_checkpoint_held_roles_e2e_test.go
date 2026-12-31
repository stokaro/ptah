//go:build integration

package integration_test

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// TestPostgresCheckpointOfOneHistoryTwiceWritesOneFileE2E checkpoints one
// history twice on one shadow database, with every role of the server read
// (PTAH_POSTGRES_INSPECT_ALL_ROLES), so the read before the replay finds the
// roles the server holds. The history creates a table and two roles, each in
// a DO block that tolerates a role the server already holds, grants SELECT on
// the table to the first and the second role to the first. A role and its
// memberships belong to the server, so the second run finds them before its
// replay. Both runs write the same file, with the grant and the membership:
// the read before the replay does not decide alone which roles the checkpoint
// keeps. A role the server held before the first run, which the history never
// names, is left out of both files and named in the note of each run. Without
// the rule that leaves held roles out, both files create that role.
func TestPostgresCheckpointOfOneHistoryTwiceWritesOneFileE2E(t *testing.T) {
	c := qt.New(t)
	adminURL := dbtarget.URL(c, dbtarget.PostgreSQL)
	shadow := newHistoryReplayDatabase(c, dbtarget.PostgreSQL, "held")
	suffix := time.Now().UnixNano() % 1_000_000_000
	other, granted, member := fmt.Sprintf("ptah_cko_%d", suffix), fmt.Sprintf("ptah_ckr_%d", suffix), fmt.Sprintf("ptah_ckm_%d", suffix)
	admin, err := sql.Open("pgx", postgresFamilyDriverURL(c, adminURL))
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() {
		for _, role := range []string{other, granted, member} {
			_, err := admin.ExecContext(context.Background(), "DROP ROLE IF EXISTS "+role)
			c.Check(err, qt.IsNil)
		}
		c.Check(admin.Close(), qt.IsNil)
	})
	_, err = admin.ExecContext(c.Context(), "CREATE ROLE "+other)
	c.Assert(err, qt.IsNil)
	createRole := "DO $$ BEGIN CREATE ROLE %s; EXCEPTION WHEN duplicate_object THEN NULL; END $$;\n"
	dir := c.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, "0000000001_base.up.sql"), []byte("CREATE TABLE t1 (id int PRIMARY KEY);\n"+
		fmt.Sprintf(createRole, granted)+"GRANT SELECT ON t1 TO "+granted+";\n"+
		fmt.Sprintf(createRole, member)+"GRANT "+member+" TO "+granted+";\n"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "0000000001_base.down.sql"), []byte("DROP TABLE t1;\n"), 0o600), qt.IsNil)
	options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute,
		Env: append(clirun.WithoutPtahVariables(os.Environ()), "PTAH_POSTGRES_INSPECT_ALL_ROLES=1")}
	arguments := []string{"migrations", "checkpoint", "--migrations-dir", dir, "--shadow-db", shadow, "--trust-replay-sql", "--dry-run"}

	first := clirun.Run(c, clirun.Ptah, options, arguments...)
	second := clirun.Run(c, clirun.Ptah, options, arguments...)

	c.Assert(first.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", first.Stdout, first.Stderr))
	c.Assert(second.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", second.Stdout, second.Stderr))
	c.Assert(generatedOn.ReplaceAllString(second.Stdout, ""), qt.Equals, generatedOn.ReplaceAllString(first.Stdout, ""))
	c.Assert(first.Stdout, qt.Contains, `CREATE ROLE "`+granted+`"`)
	c.Assert(first.Stdout, qt.Contains, `GRANT SELECT ON TABLE "t1" TO "`+granted+`";`)
	c.Assert(first.Stdout, qt.Contains, `GRANT "`+member+`" TO "`+granted+`";`)
	c.Assert(first.Stdout, qt.Not(qt.Contains), other)
	for _, run := range []clirun.Result{first, second} {
		c.Assert(run.Stderr, qt.Matches, `(?s).*note: the checkpoint leaves out \d+ objects? the server held before the replay: [^\n]*`+
			regexp.QuoteMeta("role "+other)+`.*`)
		c.Assert(run.Stderr, qt.Not(qt.Matches), `(?s).*note: the checkpoint leaves out[^\n]*(`+
			regexp.QuoteMeta(granted)+`|`+regexp.QuoteMeta(member)+`).*`)
	}
}
