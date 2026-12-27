//go:build integration

package integration_test

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

const splitRollbackBase = "CREATE TABLE items (id integer PRIMARY KEY, label text, code text);\n"
const splitRollbackIndex = "CREATE INDEX items_label_idx ON items (label);\n"

func writeSplitRollbackDiffs(c *qt.C, layout, desired string) (string, *sql.DB) {
	c.Helper()
	ctx := c.Context()
	dbURL := dbtarget.URL(c.TB, dbtarget.PostgreSQL)
	admin, err := sql.Open("pgx", dbURL)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(admin.Close(), qt.IsNil) })
	name := fmt.Sprintf("ptah_split_rollback_%s_%d", layout, time.Now().UnixNano())
	name = strings.ReplaceAll(name, "-", "_")
	createE2EDatabase(c, ctx, admin, name)
	c.Cleanup(func() { dropE2EDatabase(c, context.Background(), admin, name) })
	target := replaceDatabaseName(c, dbURL, name)
	db, err := sql.Open("pgx", target)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(db.Close(), qt.IsNil) })

	dir := c.TempDir()
	project := filepath.Join(dir, "atlas.hcl")
	config := fmt.Sprintf("env \"test\" {\n dev = %q\n diff {\n  concurrent_index {\n   create = true\n  }\n }\n}\n", target)
	c.Assert(os.WriteFile(project, []byte(config), 0o600), qt.IsNil)
	migrations := filepath.Join(dir, "migrations")
	dirURL := "file://" + filepath.ToSlash(migrations) + "?format=" + layout
	for _, step := range []struct{ name, schema string }{
		{"base", splitRollbackBase},
		{"change", desired},
	} {
		schema := filepath.Join(dir, step.name+".sql")
		c.Assert(os.WriteFile(schema, []byte(step.schema), 0o600), qt.IsNil)
		result := clirun.Run(c, clirun.Compat, clirun.Options{Dir: dir},
			"migrate", "diff", step.name, "--env", "test", "--dir", dirURL, "--to", "file://"+filepath.ToSlash(schema))
		c.Assert(result.ExitCode, qt.Equals, 0, qt.Commentf("%s\n%s", result.Stdout, result.Stderr))
	}
	return migrations, db
}

func TestCompatMigrateDiffSplitGooseRollbackE2E(t *testing.T) {
	c := qt.New(t)
	dir, db := writeSplitRollbackDiffs(c, "goose", splitRollbackBase+splitRollbackIndex+
		"CREATE TABLE notes (id integer PRIMARY KEY, memo text);\n")
	getDirections := func(contents string) (up, down string) {
		c.Helper()
		up, down, ok := strings.Cut(contents, "-- +goose Down")
		c.Assert(ok, qt.IsTrue)
		return up, down
	}
	base, _ := getDirections(readFirstMatchingFile(c, dir, "*_base.sql"))
	txnUp, txnDown := getDirections(readFirstMatchingFile(c, dir, "*_change_transactional.sql"))
	indexUp, indexDown := getDirections(readFirstMatchingFile(c, dir, "*_change_concurrent_indexes.sql"))
	c.Assert(txnDown, qt.Contains, "DROP TABLE")
	c.Assert(indexDown, qt.Contains, "DROP INDEX CONCURRENTLY")
	c.Assert(indexDown, qt.Not(qt.Contains), "DROP TABLE")

	for _, statement := range []string{
		base, txnUp, indexUp, "INSERT INTO notes VALUES (1, 'kept')", indexDown,
	} {
		_, err := db.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
	}
	var memo string
	c.Assert(db.QueryRowContext(c.Context(), "SELECT memo FROM notes WHERE id = 1").Scan(&memo), qt.IsNil)
	c.Assert(memo, qt.Equals, "kept")
	var indexes int
	c.Assert(db.QueryRowContext(c.Context(), "SELECT COUNT(*) FROM pg_indexes WHERE indexname = 'items_label_idx'").Scan(&indexes), qt.IsNil)
	c.Assert(indexes, qt.Equals, 0)
}

func TestCompatMigrateDiffSplitsGolangMigrateIndexRollbacksE2E(t *testing.T) {
	c := qt.New(t)
	dir, _ := writeSplitRollbackDiffs(c, "golang-migrate", splitRollbackBase+splitRollbackIndex+
		"CREATE INDEX items_code_idx ON items (code);\n")
	for _, suffix := range []string{"1", "2"} {
		up := readFirstMatchingFile(c, dir, "*_change_"+suffix+".up.sql")
		down := readFirstMatchingFile(c, dir, "*_change_"+suffix+".down.sql")
		c.Assert(up, qt.Contains, "CREATE INDEX CONCURRENTLY")
		c.Assert(down, qt.Contains, "DROP INDEX CONCURRENTLY")
		_, after, found := strings.Cut(up, `CREATE INDEX CONCURRENTLY "`)
		c.Assert(found, qt.IsTrue)
		index, _, found := strings.Cut(after, `"`)
		c.Assert(found, qt.IsTrue)
		c.Assert(down, qt.Contains, `"`+index+`"`)
		c.Assert(strings.Count(down, "DROP INDEX CONCURRENTLY"), qt.Equals, 1)
	}
}
