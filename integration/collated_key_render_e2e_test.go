//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// collatedKeyRenderTable is the table every collatedKeyRenders document
// indexes.
const collatedKeyRenderTable = "CREATE TABLE t (id INT PRIMARY KEY, code VARCHAR(20));\n"

// collatedKeyRenders are documents whose index keys put a column under a
// COLLATE in the spellings a reviewer measured, each with the statements
// `schema render` writes for them. Only SQLite respells such a key. MySQL
// reads `"code"` as a string unless ANSI_QUOTES is set, so on MySQL and
// ClickHouse the key is written as the document wrote it. SQL Server takes no
// such key at all, see
// TestSchemaRenderRefusesACollatedKeyOnSQLServer_FailurePathE2E.
var collatedKeyRenders = []struct {
	name     string
	dialect  string
	document string
	want     []string
}{
	{
		name:    "mysql",
		dialect: "mysql",
		document: collatedKeyRenderTable + "CREATE INDEX i1 ON t (\"code\" COLLATE NOCASE DESC);\n" +
			"CREATE INDEX i2 ON t (code COLLATE NOCASE ASC);\nCREATE INDEX i3 ON t (`code` COLLATE /*x*/ NOCASE);\n" +
			"CREATE INDEX i4 ON t (code(5) DESC, id COLLATE NOCASE);\n",
		want: []string{
			"CREATE INDEX `i1` ON `t` ((\"code\" COLLATE NOCASE DESC));",
			"CREATE INDEX `i2` ON `t` ((code COLLATE NOCASE ASC));",
			"CREATE INDEX `i3` ON `t` ((`code` COLLATE /*x*/ NOCASE));",
			"CREATE INDEX `i4` ON `t` (`code` (5) DESC, (id COLLATE NOCASE));",
		},
	},
	{
		name:     "clickhouse",
		dialect:  "clickhouse",
		document: collatedKeyRenderTable + "CREATE INDEX i1 ON t (\"code\" COLLATE NOCASE DESC);\nCREATE INDEX i2 ON t (code COLLATE NOCASE ASC);\n",
		want: []string{
			"ALTER TABLE `t` ADD INDEX `i1` \"code\" COLLATE NOCASE DESC TYPE minmax GRANULARITY 1;",
			"ALTER TABLE `t` ADD INDEX `i2` code COLLATE NOCASE ASC TYPE minmax GRANULARITY 1;",
		},
	},
	{
		name:    "sqlite respells the key",
		dialect: "sqlite",
		document: collatedKeyRenderTable + "CREATE INDEX i1 ON t (\"code\" COLLATE NOCASE DESC);\n" +
			"CREATE INDEX i2 ON t (code COLLATE \"NOCASE\" ASC);\nCREATE INDEX i3 ON t ([code] COLLATE /*x*/ NOCASE);\n",
		want: []string{
			`CREATE INDEX IF NOT EXISTS "i1" ON "t" (code COLLATE NOCASE DESC);`,
			`CREATE INDEX IF NOT EXISTS "i2" ON "t" (code COLLATE NOCASE);`,
			`CREATE INDEX IF NOT EXISTS "i3" ON "t" (code COLLATE NOCASE);`,
		},
	},
}

// TestSchemaRenderSpellsACollatedKeyAsItsDialectReadsIt_HappyPathE2E renders
// each of collatedKeyRenders and finds every statement it lists, with nothing
// reported as skipped.
func TestSchemaRenderSpellsACollatedKeyAsItsDialectReadsIt_HappyPathE2E(t *testing.T) {
	for _, test := range collatedKeyRenders {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			root := c.TempDir()
			c.Assert(os.WriteFile(filepath.Join(root, "schema.sql"), []byte(test.document), 0o600), qt.IsNil)

			result := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: root, Env: clirun.WithoutPtahVariables(os.Environ())},
				"schema", "render", "--dialect", test.dialect, "--schema-file", "schema.sql")

			c.Assert(result.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s", result.Stderr))
			for _, statement := range test.want {
				c.Assert(result.Stdout, qt.Contains, "\n"+statement+"\n")
			}
			c.Assert(result.Stdout+result.Stderr, qt.Not(qt.Contains), "skipped")
		})
	}
}

// TestSchemaRenderRefusesACollatedKeyOnSQLServer_FailurePathE2E renders a key
// under a COLLATE for SQL Server, whose CREATE INDEX takes names of columns
// alone.
func TestSchemaRenderRefusesACollatedKeyOnSQLServer_FailurePathE2E(t *testing.T) {
	for _, key := range []string{`"code" COLLATE NOCASE DESC`, "code COLLATE NOCASE ASC", "[code] COLLATE /*x*/ NOCASE"} {
		t.Run(key, func(t *testing.T) {
			c := qt.New(t)
			root := c.TempDir()
			document := collatedKeyRenderTable + "CREATE INDEX i1 ON t (" + key + ");\n"
			c.Assert(os.WriteFile(filepath.Join(root, "schema.sql"), []byte(document), 0o600), qt.IsNil)

			result := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: root, Env: clirun.WithoutPtahVariables(os.Environ())},
				"schema", "render", "--dialect", "sqlserver", "--schema-file", "schema.sql")

			c.Assert(result.ExitCode, qt.Not(qt.Equals), 0)
			c.Assert(result.Stderr, qt.Contains, `index "i1" has the key `+key+`, and SQL Server indexes columns alone`)
			c.Assert(result.Stdout, qt.Not(qt.Contains), "CREATE INDEX")
		})
	}
}
