package migrate_test

import (
	"bytes"
	"database/sql"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
	_ "modernc.org/sqlite" // registers the SQLite driver

	"ptah.run/internal/atlasurl"
	"ptah.run/internal/cli/root"
)

func historyCommand(dir, verb string, args ...string) (string, error) {
	return historyRoot(append([]string{"migrations", verb, "--migrations-dir", dir}, args...)...)
}

func historyRoot(args ...string) (string, error) {
	var out bytes.Buffer
	cmd := root.NewRootCommand()
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs(args)
	err := cmd.Execute()
	return out.String(), err
}

func historyFiles(c *qt.C, files map[string]string) string {
	dir := c.TempDir()
	for name, body := range files {
		c.Assert(os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600), qt.IsNil)
	}
	return dir
}

func historyContents(c *qt.C, dir, name string) string {
	body, err := os.ReadFile(filepath.Join(dir, name))
	c.Assert(err, qt.IsNil)
	return string(body)
}

func TestAtlasMaintenanceUsesExactSpelling(t *testing.T) {
	c := qt.New(t)
	dir := historyFiles(c, map[string]string{"1_a.sql": "SELECT 1;", "01_b.sql": "SELECT 2;", "v1_c.sql": "SELECT 3;"})
	out, err := historyCommand(dir, "show", "--dir-format", "atlas", "--version", "01", "--version", "1", "--version", "v1")
	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	c.Assert(out, qt.Contains, "SELECT 2;\nSELECT 1;\nSELECT 3;")
	replacement := filepath.Join(dir, "v1_c.sql")
	_, err = historyCommand(dir, "edit", "--dir-format", "atlas", "--version", "01", "--up-file", replacement)
	c.Assert(err, qt.IsNil)
	c.Assert(historyContents(c, dir, "1_a.sql"), qt.Equals, "SELECT 1;")
	c.Assert(historyContents(c, dir, "01_b.sql"), qt.Equals, "SELECT 3;")
	for _, version := range []string{"01", "v1"} {
		_, err = historyCommand(dir, "rm", "--dir-format", "atlas", "--version", version)
		c.Assert(err, qt.IsNil)
	}
	c.Assert(historyContents(c, dir, "1_a.sql"), qt.Equals, "SELECT 1;")
	files, err := os.ReadDir(dir)
	c.Assert(err, qt.IsNil)
	c.Assert(files, qt.HasLen, 2) // the remaining migration and atlas.sum
}

func TestAtlasMaintenanceRefusesAmbiguousFallback(t *testing.T) {
	for _, verb := range []string{"rm", "edit", "show", "rebase"} {
		t.Run(verb, func(t *testing.T) {
			c := qt.New(t)
			dir := historyFiles(c, map[string]string{"1_a.sql": "SELECT 1;", "01_b.sql": "SELECT 2;"})
			t.Setenv("EDITOR", "ptah-editor-must-not-start")
			_, err := historyCommand(dir, verb, "--dir-format", "atlas", "--version", "001")
			c.Assert(err, qt.ErrorMatches, ".*ambiguous.*")
			c.Assert(historyContents(c, dir, "1_a.sql"), qt.Equals, "SELECT 1;")
			c.Assert(historyContents(c, dir, "01_b.sql"), qt.Equals, "SELECT 2;")
		})
	}
}

func TestMaintenanceKeepsFailedRevisionRepairable(t *testing.T) {
	c := qt.New(t)
	const first = "0000000001_a.up.sql"
	const body = "CREATE TABLE a (id int);\nCREATE TABLE a (id int);\n"
	dir := historyFiles(c, map[string]string{first: body, "0000000001_a.down.sql": "DROP TABLE a;", "0000000002_b.up.sql": "CREATE TABLE b (id int);", "0000000002_b.down.sql": "DROP TABLE b;"})
	dbURL := atlasurl.SQLiteURLFromPath(filepath.Join(t.TempDir(), "target.db"))
	out, err := historyCommand(dir, "up", "--db-url", dbURL, "--tx-mode", "none")
	c.Assert(err, qt.ErrorMatches, "(?s).*already exists.*", qt.Commentf("%s", out))
	for _, verb := range []string{"rm", "rebase"} {
		_, err = historyCommand(dir, verb, "--db-url", dbURL, "--version", "1")
		c.Assert(err, qt.ErrorMatches, "(?s).*dirty.*applied=1/2.*ptah migrations repair --version 1.*", qt.Commentf("%s", verb))
		c.Assert(historyContents(c, dir, first), qt.Equals, body)
	}
	_, err = historyCommand(dir, "edit", "--db-url", dbURL, "--version", "1", "--up-file", filepath.Join(dir, "0000000002_b.up.sql"))
	c.Assert(err, qt.IsNil)
	c.Assert(historyContents(c, dir, first), qt.Equals, "CREATE TABLE b (id int);")
}

func TestRebasePreservesCheckpointCoverage(t *testing.T) {
	for _, test := range []struct {
		format string
		files  map[string]string
	}{
		{"ptah", map[string]string{"0000000001_base.checkpoint.up.sql": "CREATE TABLE base (id int);", "0000000001_base.checkpoint.down.sql": "DROP TABLE base;", "0000000002_later.up.sql": "CREATE TABLE later (id int);", "0000000002_later.down.sql": "DROP TABLE later;"}},
		{"atlas", map[string]string{"1_base.sql": "-- atlas:checkpoint base\n\nCREATE TABLE base (id int);", "2_later.sql": "CREATE TABLE later (id int);"}},
	} {
		t.Run(test.format, func(t *testing.T) {
			c := qt.New(t)
			dir := historyFiles(c, test.files)
			out, err := historyCommand(dir, "rebase", "--dir-format", test.format, "--version", "1")
			c.Assert(err, qt.ErrorMatches, ".*checkpoint.*remove.*create.*", qt.Commentf("%s", out))
			path := filepath.Join(t.TempDir(), "fresh.db")
			out, err = historyCommand(dir, "up", "--dir-format", test.format, "--db-url", atlasurl.SQLiteURLFromPath(path))
			c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
			db, err := sql.Open("sqlite", path)
			c.Assert(err, qt.IsNil)
			c.Cleanup(func() { c.Check(db.Close(), qt.IsNil) })
			var tables int
			c.Assert(db.QueryRow("SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name IN ('base','later')").Scan(&tables), qt.IsNil)
			c.Assert(tables, qt.Equals, 2)
		})
	}
}

func TestRebaseOrdersAfterLastAtlasName(t *testing.T) {
	c := qt.New(t)
	dir := historyFiles(c, map[string]string{"1_a.sql": "SELECT 1;", "01_b.sql": "SELECT 2;", "3_c.sql": "SELECT 3;"})
	out, err := historyCommand(dir, "rebase", "--dir-format", "atlas", "--version", "01")
	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	c.Assert(historyContents(c, dir, "1_a.sql"), qt.Equals, "SELECT 1;")
	files, err := os.ReadDir(dir)
	c.Assert(err, qt.IsNil)
	c.Assert(files, qt.HasLen, 4)
	c.Assert(files[1].Name(), qt.Equals, "3_c.sql")
	c.Assert(files[2].Name(), qt.Matches, "[0-9]+_b.sql")
}

func TestRebaseUsesNameOrderForAlreadyLast(t *testing.T) {
	c := qt.New(t)
	dir := historyFiles(c, map[string]string{"10_a.sql": "SELECT 1;", "9_b.sql": "SELECT 2;"})
	_, err := historyCommand(dir, "rebase", "--dir-format", "atlas", "--version", "9")
	c.Assert(err, qt.ErrorMatches, ".*already last.*")
	_, err = historyCommand(dir, "rebase", "--dir-format", "atlas", "--version", "10")
	c.Assert(err, qt.ErrorMatches, ".*9_b.sql.*")
	c.Assert(historyContents(c, dir, "10_a.sql"), qt.Equals, "SELECT 1;")
}

func TestRebaseWarnsWhenCrossingCheckpoint(t *testing.T) {
	c := qt.New(t)
	dir := historyFiles(c, map[string]string{"1_a.sql": "CREATE TABLE a(id int);", "2_snap.sql": "-- atlas:checkpoint\n\nCREATE TABLE b(id int);"})
	out, err := historyCommand(dir, "rebase", "--dir-format", "atlas", "--version", "1")
	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	c.Assert(out, qt.Contains, "moved past checkpoint 2_snap.sql")
}

func TestHistoryTablesStayOutOfSchemaComparison(t *testing.T) {
	for _, test := range []struct {
		name, config, history string
		flags                 []string
	}{
		{"custom", "revisions_table: custom_revs", "custom_revs", []string{"--migrations-table", "custom_revs"}},
		{"atlas", "revision_format: atlas", "atlas_schema_revisions", []string{"--revision-format", "atlas"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dbPath := filepath.Join(t.TempDir(), "target.db")
			dbURL := atlasurl.SQLiteURLFromPath(dbPath)
			project := filepath.Join(t.TempDir(), "ptah.yaml")
			c.Assert(os.WriteFile(project, []byte("url: "+dbURL+"\nmigration:\n  "+test.config+"\n"), 0o600), qt.IsNil)
			entities := historyFiles(c, map[string]string{"users.go": `package entities

//ptah:schema:table name="users"
type User struct {
 //ptah:schema:field name="id" type="INTEGER" primary="true"
 ID int
}
`})
			dir := historyFiles(c, map[string]string{"0000000001_users.up.sql": "CREATE TABLE users (id INTEGER PRIMARY KEY);", "0000000001_users.down.sql": "DROP TABLE users;"})
			opts := append([]string{"--db-url", dbURL}, test.flags...)
			out, err := historyCommand(dir, "up", opts...)
			c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
			for _, verb := range []string{"drift", "compare"} {
				out, err = historyRoot("schema", verb, "--config", project, "--root-dir", entities)
				c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
				c.Assert(out, qt.Not(qt.Contains), test.history)
				c.Assert(out, qt.Not(qt.Contains), "tables_removed")
			}
			out, err = historyCommand(dir, "set", append(opts, "--version", "0")...)
			c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
			out, err = historyCommand(dir, "baseline", append(opts, "--root-dir", entities)...)
			c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
			db, err := sql.Open("sqlite", dbPath)
			c.Assert(err, qt.IsNil)
			c.Cleanup(func() { c.Check(db.Close(), qt.IsNil) })
			_, err = db.Exec("CREATE TABLE unrelated_history(id int primary key)")
			c.Assert(err, qt.IsNil)
			out, err = historyRoot("schema", "compare", "--config", project, "--root-dir", entities)
			c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
			c.Assert(out, qt.Contains, "unrelated_history")
			c.Assert(out, qt.Not(qt.Contains), test.history)
		})
	}
}
