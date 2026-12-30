package migrate_test

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/atlasurl"
	"ptah.run/internal/cli/migrate"
	"ptah.run/internal/schemacompare"
)

// generateDialectDiff runs `migrations generate` for env "e" of an atlas.hcl
// holding diff, against a SQLite database holding t and old, with a desired
// schema of t alone. It returns the files it wrote.
func generateDialectDiff(c *qt.C, diff string) (stderr string, files []string, err error) {
	c.Helper()
	dir := c.TempDir()
	dbPath := filepath.Join(dir, "current.db")
	conn, connectErr := dbschema.ConnectToDatabase(context.Background(), atlasurl.SQLiteURLFromPath(dbPath))
	c.Assert(connectErr, qt.IsNil)
	for _, statement := range []string{"CREATE TABLE t (id INTEGER PRIMARY KEY)", "CREATE TABLE old (id INTEGER)"} {
		_, execErr := conn.ExecContext(context.Background(), statement)
		c.Assert(execErr, qt.IsNil)
	}
	dbschema.CloseAndWarn(conn)
	schemaFile := filepath.Join(dir, "schema.sql")
	migrations := filepath.Join(dir, "migrations")
	config := filepath.Join(dir, "atlas.hcl")
	c.Assert(os.WriteFile(schemaFile, []byte("CREATE TABLE t (id INTEGER PRIMARY KEY);\n"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(config, []byte("env \"e\" {\n"+diff+"}\n"), 0o600), qt.IsNil)

	var errOut bytes.Buffer
	cmd := migrate.NewMigrateGenerateCommand()
	cmd.SetOut(&bytes.Buffer{})
	cmd.SetErr(&errOut)
	cmd.SetArgs([]string{
		"--config", config, "--env", "e",
		"--db-url", atlasurl.SQLiteURLFromPath(dbPath),
		"--schema-file", schemaFile,
		"--migrations-dir", migrations,
	})
	err = cmd.Execute()
	files, globErr := filepath.Glob(filepath.Join(migrations, "*.sql"))
	c.Assert(globErr, qt.IsNil)
	return errOut.String(), files, err
}

// A labeled skip block for the database's dialect leaves the drop out, so there
// is nothing to write. Without the block, the control, a pair of files is
// written. A block for another dialect that changes nothing is reported.
func TestMigrateGenerateDialectDiffBlock_HappyPath(t *testing.T) {
	rows := []struct {
		name       string
		diff       string
		wantFiles  int
		wantStderr string
	}{
		{name: "no block", wantFiles: 2},
		{name: "the dialect's block", diff: "diff \"sqlite\" {\n  skip {\n    drop_table = true\n  }\n}\n"},
		{
			name:       "another dialect's block that decides nothing here",
			diff:       "diff \"postgres\" {\n  skip {\n    drop_column = true\n  }\n}\n",
			wantFiles:  2,
			wantStderr: `the diff "postgres" block of the project file is not applied`,
		},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			stderr, files, err := generateDialectDiff(c, row.diff)

			c.Assert(err, qt.IsNil, qt.Commentf("stderr:\n%s", stderr))
			c.Assert(files, qt.HasLen, row.wantFiles)
			c.Assert(stderr, qt.Contains, row.wantStderr)
		})
	}
}

func TestMigrateGenerateDialectDiffBlock_FailurePath(t *testing.T) {
	c := qt.New(t)

	_, files, err := generateDialectDiff(c, "diff \"postgres\" {\n  skip {\n    drop_table = true\n  }\n}\n")

	c.Assert(err, qt.ErrorIs, schemacompare.ErrDiffPolicyForAnotherDialect)
	c.Assert(files, qt.HasLen, 0)
}
