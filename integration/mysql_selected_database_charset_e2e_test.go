//go:build integration

package integration_test

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// selectedDatabaseCharsetHCL declares the database %[1]s with the character
// set latin1 and the table t it already holds, with no character set of its
// own.
const selectedDatabaseCharsetHCL = `schema "%[1]s" {
  charset = "latin1"
  collate = "latin1_swedish_ci"
}
table "t" {
  schema = schema.%[1]s
  column "id" {
    type = int
  }
  primary_key {
    columns = [column.id]
  }
}
`

// databaseDefaults reads back the default character set and collation of
// database, and the collation of its table t.
func (s mysqlScratch) databaseDefaults(c *qt.C, database string) (defaults, table string) {
	c.Helper()
	c.Assert(s.admin.QueryRowContext(c.Context(),
		"SELECT CONCAT(DEFAULT_CHARACTER_SET_NAME, ' ', DEFAULT_COLLATION_NAME) FROM information_schema.SCHEMATA WHERE SCHEMA_NAME = ?",
		database,
	).Scan(&defaults), qt.IsNil)
	c.Assert(s.admin.QueryRowContext(c.Context(),
		"SELECT TABLE_COLLATION FROM information_schema.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_NAME = 't'", database,
	).Scan(&table), qt.IsNil)
	return defaults, table
}

// TestSchemaApplyChangesTheSelectedDatabaseCharsetE2E applies a declaration
// whose only change is the character set and collation of the database the
// URL names, then plans it again. The apply changes the database's defaults,
// the table keeps its own, and the second plan is empty. Without the
// comparison the first plan already read as synced and the database kept
// utf8mb4.
//
// With a --dev-url the rehearsal leaves the ALTER DATABASE out, so the plan
// applies as it does without one, and the dev server holds no database
// afterwards. Rehearsed, the statement is refused by the replay guard and
// the apply fails before it changes the target.
func TestSchemaApplyChangesTheSelectedDatabaseCharsetE2E(t *testing.T) {
	tests := []struct {
		name   string
		target clirun.Target
		apply  []string
		plan   []string
		synced string
	}{
		{
			name:   "ptah",
			target: clirun.Ptah,
			apply:  []string{"schema", "apply", "--db-url", "{url}", "--schema-file", "{file}", "--auto-approve"},
			plan:   []string{"schema", "apply", "--db-url", "{url}", "--schema-file", "{file}", "--dry-run"},
			synced: "Schema is synced, no changes to be made.",
		},
		{
			name:   "ptah-compat",
			target: clirun.Compat,
			apply:  []string{"schema", "apply", "-u", "{url}", "--to", "file://{file}", "--auto-approve"},
			plan:   []string{"schema", "apply", "-u", "{url}", "--to", "file://{file}", "--dry-run"},
			synced: "Schema is synced, no changes to be made",
		},
		{
			name:   "ptah with a dev URL",
			target: clirun.Ptah,
			apply:  []string{"schema", "apply", "--db-url", "{url}", "--schema-file", "{file}", "--dev-url", "{dev}", "--auto-approve"},
			plan:   []string{"schema", "apply", "--db-url", "{url}", "--schema-file", "{file}", "--dev-url", "{dev}", "--dry-run"},
			synced: "Schema is synced, no changes to be made.",
		},
		{
			name:   "ptah-compat with a dev URL",
			target: clirun.Compat,
			apply:  []string{"schema", "apply", "-u", "{url}", "--to", "file://{file}", "--dev-url", "{dev}", "--auto-approve"},
			plan:   []string{"schema", "apply", "-u", "{url}", "--to", "file://{file}", "--dev-url", "{dev}", "--dry-run"},
			synced: "Schema is synced, no changes to be made",
		},
	}
	for _, engine := range mysqlDevServerEngines {
		for _, test := range tests {
			t.Run(engine.name+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				scratch := newMySQLFamilyScratch(c, engine.admin)
				name, database := scratch.builtAs(c, "charset", "CREATE TABLE t (id int PRIMARY KEY);")
				_, tableBefore := scratch.databaseDefaults(c, name)
				file := filepath.Join(c.TempDir(), "schema.hcl")
				c.Assert(os.WriteFile(file, fmt.Appendf(nil, selectedDatabaseCharsetHCL, name), 0o600), qt.IsNil)
				places := strings.NewReplacer("{url}", database, "{file}", filepath.ToSlash(file), "{dev}", dbtarget.URL(c, engine.dev))
				run := func(args []string) clirun.Result {
					replaced := make([]string, 0, len(args))
					for _, arg := range args {
						replaced = append(replaced, places.Replace(arg))
					}
					return clirun.Run(c, test.target, clirun.Options{Dir: c.TempDir()}, replaced...)
				}

				applied := run(test.apply)
				planned := run(test.plan)

				c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
				c.Assert(applied.Stdout, qt.Contains, "ALTER DATABASE `"+name+"` CHARACTER SET latin1 COLLATE latin1_swedish_ci", historyComment(applied))
				c.Assert(planned.ExitCode, qt.Equals, 0, historyComment(planned))
				c.Assert(planned.Stdout, qt.Contains, test.synced, historyComment(planned))
				defaults, tableAfter := scratch.databaseDefaults(c, name)
				c.Assert(defaults, qt.Equals, "latin1 latin1_swedish_ci")
				c.Assert(tableAfter, qt.Equals, tableBefore)
				c.Assert(databasesOn(c, engine.dev, name), qt.Equals, 0)
			})
		}
	}
}

// selectedDatabaseAliasHCL declares the database %[1]s with the character
// set and collation spelled with the alias utf8, and the table t it holds.
const selectedDatabaseAliasHCL = `schema "%[1]s" {
  charset = "utf8"
  collate = "utf8_general_ci"
}
table "t" {
  schema = schema.%[1]s
  column "id" {
    type = int
  }
  primary_key {
    columns = [column.id]
  }
}
`

// TestSchemaApplyReadsTheSelectedDatabaseCharsetAliasE2E plans a declaration
// that spells the database's character set and collation with the alias
// utf8 against a database of utf8mb3, which is what utf8 names on MySQL and
// on a MariaDB whose old_mode holds UTF8_IS_UTF8MB3, its default. The plan is
// empty and the database keeps its defaults. Read as written, every apply
// plans ALTER DATABASE ... CHARACTER SET utf8.
func TestSchemaApplyReadsTheSelectedDatabaseCharsetAliasE2E(t *testing.T) {
	tests := []struct {
		name   string
		target clirun.Target
		plan   []string
		synced string
	}{
		{
			name:   "ptah",
			target: clirun.Ptah,
			plan:   []string{"schema", "apply", "--db-url", "{url}", "--schema-file", "{file}", "--dry-run"},
			synced: "Schema is synced, no changes to be made.",
		},
		{
			name:   "ptah-compat",
			target: clirun.Compat,
			plan:   []string{"schema", "apply", "-u", "{url}", "--to", "file://{file}", "--dry-run"},
			synced: "Schema is synced, no changes to be made",
		},
	}
	for _, engine := range mysqlServerEngines {
		for _, test := range tests {
			t.Run(engine.name+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				scratch := newMySQLFamilyScratch(c, engine.admin)
				name, database := scratch.builtAs(c, "charset_alias",
					"ALTER DATABASE CHARACTER SET utf8mb3 COLLATE utf8mb3_general_ci; CREATE TABLE t (id int PRIMARY KEY);")
				file := filepath.Join(c.TempDir(), "schema.hcl")
				c.Assert(os.WriteFile(file, fmt.Appendf(nil, selectedDatabaseAliasHCL, name), 0o600), qt.IsNil)
				places := strings.NewReplacer("{url}", database, "{file}", filepath.ToSlash(file))
				args := make([]string, 0, len(test.plan))
				for _, arg := range test.plan {
					args = append(args, places.Replace(arg))
				}

				planned := clirun.Run(c, test.target, clirun.Options{Dir: c.TempDir()}, args...)

				c.Assert(planned.ExitCode, qt.Equals, 0, historyComment(planned))
				c.Assert(planned.Stdout, qt.Contains, test.synced, historyComment(planned))
				c.Assert(planned.Stdout, qt.Not(qt.Contains), "ALTER DATABASE", historyComment(planned))
				defaults, _ := scratch.databaseDefaults(c, name)
				c.Assert(defaults, qt.Equals, "utf8mb3 utf8mb3_general_ci")
			})
		}
	}
}

// TestSchemaApplyReadsTheSelectedDatabaseCharsetAliasUnderAScopeE2E plans the
// same declaration on a MariaDB session whose old_mode leaves out
// UTF8_IS_UTF8MB3, where utf8 names utf8mb4. The database holds utf8mb3, so
// the plan alters it, with and without --exclude; the whole database also
// drops x, which the declaration leaves out. A scoped read that loses
// what the server says utf8 names reads the alias as utf8mb3 and reports the
// schema synced.
func TestSchemaApplyReadsTheSelectedDatabaseCharsetAliasUnderAScopeE2E(t *testing.T) {
	tests := []struct {
		name  string
		scope []string
	}{
		{name: "the whole database"},
		{name: "an exclusion", scope: []string{"--exclude", "x"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, dbtarget.MariaDBAdmin)
			name, database := scratch.builtAs(c, "charset_alias_scope", "ALTER DATABASE CHARACTER SET utf8mb3 COLLATE utf8mb3_general_ci; "+
				"CREATE TABLE t (id int PRIMARY KEY); CREATE TABLE x (id int PRIMARY KEY);")
			// The scratch URL carries no query, and the driver sets each
			// parameter it does not know as a session variable.
			session := database + "?old_mode=%27NO_PROGRESS_INFO%27"
			file := filepath.Join(c.TempDir(), "schema.hcl")
			c.Assert(os.WriteFile(file, fmt.Appendf(nil, selectedDatabaseAliasHCL, name), 0o600), qt.IsNil)
			args := append([]string{"schema", "apply", "-u", session, "--to", "file://" + filepath.ToSlash(file), "--dry-run"}, test.scope...)

			planned := clirun.Run(c, clirun.Compat, clirun.Options{Dir: c.TempDir()}, args...)

			c.Assert(planned.ExitCode, qt.Equals, 0, historyComment(planned))
			c.Assert(planned.Stdout, qt.Contains, "ALTER DATABASE", historyComment(planned))
			defaults, _ := scratch.databaseDefaults(c, name)
			c.Assert(defaults, qt.Equals, "utf8mb3 utf8mb3_general_ci")
		})
	}
}
