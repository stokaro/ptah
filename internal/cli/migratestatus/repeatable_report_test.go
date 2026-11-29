package migratestatus_test

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/migrateup"
)

// writeRepeatableStatusDirectory writes one versioned migration and one
// repeatable migration whose body is body.
func writeRepeatableStatusDirectory(c *qt.C, body string) string {
	c.Helper()
	dir := c.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, "0000000001_init.up.sql"), []byte("CREATE TABLE widgets (id INTEGER PRIMARY KEY);\n"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "0000000001_init.down.sql"), []byte("DROP TABLE widgets;\n"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "R__widget_ids.sql"), []byte(body), 0o600), qt.IsNil)
	return dir
}

const statusRepeatableView = "DROP VIEW IF EXISTS widget_ids;\nCREATE VIEW widget_ids AS SELECT id FROM widgets;\n"

func TestMigrateStatusRepeatables_HappyPath(t *testing.T) {
	t.Run("an applied repeatable migration is up to date", func(t *testing.T) {
		c := qt.New(t)
		dir := writeRepeatableStatusDirectory(c, statusRepeatableView)
		dbPath := filepath.Join(c.TempDir(), "app.db")
		applyStatusMigrations(c, dir, dbPath)

		out, err := runStatus(c, "--db-url", "sqlite://"+dbPath, "--migrations-dir", dir, "--exit-code")
		c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
		c.Assert(out, qt.Contains, "Repeatable Migrations: 1\n  widget_ids applied h1:")
		c.Assert(out, qt.Contains, "Status: ✅ Database is up to date")
	})

	t.Run("the record of a deleted file is listed as orphaned and is not a pending change", func(t *testing.T) {
		c := qt.New(t)
		dir := writeRepeatableStatusDirectory(c, statusRepeatableView)
		dbPath := filepath.Join(c.TempDir(), "app.db")
		applyStatusMigrations(c, dir, dbPath)
		c.Assert(os.Remove(filepath.Join(dir, "R__widget_ids.sql")), qt.IsNil)

		out, err := runStatus(c, "--db-url", "sqlite://"+dbPath, "--migrations-dir", dir, "--exit-code")
		c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
		c.Assert(out, qt.Contains, "Repeatable migration records with no file in the directory: 1\n  widget_ids orphaned h1:")
		c.Assert(out, qt.Not(qt.Contains), "Repeatable Migrations:")
		c.Assert(out, qt.Contains, "Status: ✅ Database is up to date")
	})

	t.Run("the files and the records no file carries are counted apart", func(t *testing.T) {
		c := qt.New(t)
		dir := writeRepeatableStatusDirectory(c, statusRepeatableView)
		dbPath := filepath.Join(c.TempDir(), "app.db")
		applyStatusMigrations(c, dir, dbPath)
		c.Assert(os.Rename(filepath.Join(dir, "R__widget_ids.sql"), filepath.Join(dir, "R__widget_list.sql")), qt.IsNil)

		out, err := runStatus(c, "--db-url", "sqlite://"+dbPath, "--migrations-dir", dir)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
		c.Assert(out, qt.Contains, "Repeatable Migrations: 1\n  widget_list pending h1:")
		c.Assert(out, qt.Contains, "Repeatable migration records with no file in the directory: 1\n  widget_ids orphaned h1:")
	})
}

func TestMigrateStatusRepeatables_FailurePath(t *testing.T) {
	t.Run("a changed repeatable migration is a pending change", func(t *testing.T) {
		c := qt.New(t)
		dir := writeRepeatableStatusDirectory(c, statusRepeatableView)
		dbPath := filepath.Join(c.TempDir(), "app.db")
		applyStatusMigrations(c, dir, dbPath)
		c.Assert(os.WriteFile(filepath.Join(dir, "R__widget_ids.sql"), []byte(statusRepeatableView+"-- changed\n"), 0o600), qt.IsNil)

		out, err := runStatus(c, "--db-url", "sqlite://"+dbPath, "--migrations-dir", dir, "--exit-code")
		c.Assert(err, qt.ErrorMatches, "pending migrations available")
		c.Assert(out, qt.Contains, "  widget_ids changed h1:")
	})

	t.Run("a failed repeatable migration is reported with its error", func(t *testing.T) {
		c := qt.New(t)
		dir := writeRepeatableStatusDirectory(c, "THIS IS NOT SQL;\n")
		dbPath := filepath.Join(c.TempDir(), "app.db")
		cmd := migrateup.NewMigrateUpCommand()
		var applyOut bytes.Buffer
		cmd.SetOut(&applyOut)
		cmd.SetErr(&applyOut)
		cmd.SetArgs([]string{"--db-url", "sqlite://" + dbPath, "--migrations-dir", dir})
		c.Assert(cmd.Execute(), qt.ErrorMatches, `(?s)error running migrations: repeatable migration widget_ids failed and took no effect: .*`)

		out, err := runStatus(c, "--db-url", "sqlite://"+dbPath, "--migrations-dir", dir, "--exit-code")
		c.Assert(err, qt.ErrorMatches, "pending migrations available")
		c.Assert(out, qt.Contains, "Status: ❌ Repeatable migration did not finish")
		c.Assert(out, qt.Contains, "Dirty Repeatable: identity=widget_ids state=failed attempted=h1:")
		c.Assert(out, qt.Contains, " orphaned=false\n")
		c.Assert(out, qt.Contains, "Fix the cause, then run 'ptah migrations up --allow-dirty'")
		c.Assert(out, qt.Not(qt.Contains), "ptah migrations repair --repeatable")
	})

	t.Run("a failed repeatable migration whose file is gone points at repair, not a retry", func(t *testing.T) {
		c := qt.New(t)
		dir := writeRepeatableStatusDirectory(c, "THIS IS NOT SQL;\n")
		dbPath := filepath.Join(c.TempDir(), "app.db")
		cmd := migrateup.NewMigrateUpCommand()
		var applyOut bytes.Buffer
		cmd.SetOut(&applyOut)
		cmd.SetErr(&applyOut)
		cmd.SetArgs([]string{"--db-url", "sqlite://" + dbPath, "--migrations-dir", dir})
		c.Assert(cmd.Execute(), qt.IsNotNil)
		c.Assert(os.Remove(filepath.Join(dir, "R__widget_ids.sql")), qt.IsNil)

		out, err := runStatus(c, "--db-url", "sqlite://"+dbPath, "--migrations-dir", dir, "--exit-code")
		c.Assert(err, qt.ErrorMatches, "pending migrations available")
		c.Assert(out, qt.Contains, "Repeatable migration records with no file in the directory: 1\n  widget_ids failed\n")
		c.Assert(out, qt.Contains, "Dirty Repeatable: identity=widget_ids state=failed attempted=h1:")
		c.Assert(out, qt.Contains, " orphaned=true\n")
		c.Assert(out, qt.Contains, "An up run refuses while a repeatable migration's last attempt has no successful outcome. "+
			"A record whose file is no longer in the directory cannot run again")
		c.Assert(out, qt.Contains, "'ptah migrations repair --repeatable <identity>'")
		c.Assert(out, qt.Not(qt.Contains), "Fix the cause")
	})
}

// TestMigrateStatusRepeatables_AtlasRevisionTable reports a failed repeatable
// migration whose record sits beside the Atlas revision table. Each command
// the hint names carries --revision-format atlas: without it, the retry and
// the repair read the Ptah record, which holds no row for the identity.
func TestMigrateStatusRepeatables_AtlasRevisionTable(t *testing.T) {
	t.Run("the file is still there", func(t *testing.T) {
		c := qt.New(t)
		dir, dbPath := failRepeatableUnderTheAtlasTable(c)

		out, err := runStatus(c, "--db-url", "sqlite://"+dbPath, "--migrations-dir", dir, "--revision-format", "atlas")

		c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
		c.Assert(out, qt.Contains, "Fix the cause, then run 'ptah migrations up --allow-dirty --revision-format atlas', "+
			"which runs it again from its first statement.")
	})

	t.Run("the file is gone", func(t *testing.T) {
		c := qt.New(t)
		dir, dbPath := failRepeatableUnderTheAtlasTable(c)
		c.Assert(os.Remove(filepath.Join(dir, "R__widget_ids.sql")), qt.IsNil)

		out, err := runStatus(c, "--db-url", "sqlite://"+dbPath, "--migrations-dir", dir, "--revision-format", "atlas")

		c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
		c.Assert(out, qt.Contains, "check what it left behind, then remove its row with "+
			"'ptah migrations repair --repeatable <identity> --revision-format atlas'.")
	})
}

// TestMigrateStatusRepeatables_NamedTable reports a failed repeatable
// migration whose file is gone and whose record sits beside a revision table
// the command names. The repair the hint names carries the schema and the
// table, without which it reads the record beside schema_migrations and finds
// no row for the identity.
func TestMigrateStatusRepeatables_NamedTable(t *testing.T) {
	c := qt.New(t)
	named := []string{"--migrations-schema", "main", "--migrations-table", "revisions"}
	dir := writeRepeatableStatusDirectory(c, "THIS IS NOT SQL;\n")
	dbPath := filepath.Join(c.TempDir(), "app.db")
	cmd := migrateup.NewMigrateUpCommand()
	var applyOut bytes.Buffer
	cmd.SetOut(&applyOut)
	cmd.SetErr(&applyOut)
	cmd.SetArgs(append([]string{"--db-url", "sqlite://" + dbPath, "--migrations-dir", dir}, named...))
	c.Assert(cmd.Execute(), qt.ErrorMatches, `(?s)error running migrations: repeatable migration widget_ids failed .*`)
	c.Assert(os.Remove(filepath.Join(dir, "R__widget_ids.sql")), qt.IsNil)

	out, err := runStatus(c, append([]string{"--db-url", "sqlite://" + dbPath, "--migrations-dir", dir}, named...)...)

	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	c.Assert(out, qt.Contains, "check what it left behind, then remove its row with "+
		"'ptah migrations repair --repeatable <identity> --migrations-schema main --migrations-table revisions'.")
}

// failRepeatableUnderTheAtlasTable runs a directory whose repeatable migration
// fails, keeping the Atlas revision table. It returns the directory and the
// database.
func failRepeatableUnderTheAtlasTable(c *qt.C) (dir, dbPath string) {
	c.Helper()
	dir = writeRepeatableStatusDirectory(c, "THIS IS NOT SQL;\n")
	dbPath = filepath.Join(c.TempDir(), "app.db")
	cmd := migrateup.NewMigrateUpCommand()
	var applyOut bytes.Buffer
	cmd.SetOut(&applyOut)
	cmd.SetErr(&applyOut)
	cmd.SetArgs([]string{"--db-url", "sqlite://" + dbPath, "--migrations-dir", dir, "--revision-format", "atlas"})
	c.Assert(cmd.Execute(), qt.ErrorMatches, `(?s)error running migrations: repeatable migration widget_ids failed .*`)
	return dir, dbPath
}
