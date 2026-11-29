package migratedown_test

import (
	"bytes"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/migrateup"
)

// quotedRepair matches the repair a hint quotes and captures its arguments.
var quotedRepair = regexp.MustCompile(`'ptah migrations repair ([^']*)'`)

// namedTableArgs is the connection to the database at dbPath and the
// directory dir, with the revision table kept in a table and a schema the
// command names, main being the schema SQLite accepts as a qualifier, and
// then extra.
func namedTableArgs(dir, dbPath string, extra ...string) []string {
	return slices.Concat([]string{
		"--db-url", "sqlite://" + dbPath, "--migrations-dir", dir,
		"--migrations-schema", "main", "--migrations-table", "revisions",
	}, extra)
}

// TestMigrateDownOverADirtyRevision_NamedTable rolls back again over the row
// a failed rollback left in a revision table the command names. The repair
// the refusal names carries the schema and the table: without them it reads
// schema_migrations, finds no row and refuses. Run as printed, it records the
// migration applied, and the rollback then runs.
func TestMigrateDownOverADirtyRevision_NamedTable(t *testing.T) {
	c := qt.New(t)
	dir := c.TempDir()
	for name, content := range onlyGears {
		c.Assert(os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600), qt.IsNil)
	}
	dbPath := filepath.Join(c.TempDir(), "dirty.db")
	up := migrateup.NewMigrateUpCommand()
	var upOut bytes.Buffer
	up.SetOut(&upOut)
	up.SetErr(&upOut)
	up.SetArgs(namedTableArgs(dir, dbPath))
	c.Assert(up.Execute(), qt.IsNil, qt.Commentf("%s", upOut.String()))
	_, err := runDown(namedTableArgs(dir, dbPath, "--target", "0", "--confirm")...)
	c.Assert(err, qt.ErrorMatches, `(?s).*no such table: gear_parts.*`)

	out, err := runDown(namedTableArgs(dir, dbPath, "--target", "0", "--confirm")...)

	c.Assert(err, qt.ErrorMatches, `(?s)error running down migrations: migration 1 is dirty: .*\n`+
		`No down statement of this rollback committed, so the migration is still applied\. `+
		`Run 'ptah migrations repair --version 1 --migrations-schema main --migrations-table revisions' `+
		`to record it applied, then roll it back again\.`, qt.Commentf("%s", out))
	match := quotedRepair.FindStringSubmatch(err.Error())
	c.Assert(match, qt.HasLen, 2)
	repairOut, err := runRepair(slices.Concat(
		[]string{"--db-url", "sqlite://" + dbPath, "--migrations-dir", dir}, strings.Fields(match[1]),
	)...)
	c.Assert(err, qt.IsNil, qt.Commentf("%s", repairOut))
	createTable(c, dbPath, "gear_parts")
	rolledBack, err := runDown(namedTableArgs(dir, dbPath, "--target", "0", "--confirm")...)
	c.Assert(err, qt.IsNil, qt.Commentf("%s", rolledBack))
	c.Assert(tableCensus(c, dbPath), qt.DeepEquals, []string{"revisions", "revisions_log"})
}
