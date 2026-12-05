//go:build integration

package integration_test

import (
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// listedTypesHCL declares, in the database {database}, the table c with an
// ENUM and a SET column spelled as an Atlas HCL schema writes them.
const listedTypesHCL = `schema "{database}" {}
table "c" {
  schema = schema.{database}
  column "id" {
    type = int
  }
  column "b" {
    type = enum("ok","x")
    null = true
  }
  column "d" {
    type = set("a", "b")
    null = true
  }
  primary_key {
    columns = [column.id]
  }
}
`

// listedTypesYAML declares the table c with an ENUM column whose type names a
// character set after its list and a SET column whose type names a collation
// there, as a YAML schema writes them.
const listedTypesYAML = `tables:
  c:
    columns:
      id:
        type: INTEGER
        primary: true
        not_null: true
      b:
        type: "ENUM('ok', 'x') CHARACTER SET latin1"
      d:
        type: "SET('a', 'b') COLLATE utf8mb4_bin"
`

// listedColumns reads back the type, the character set and the collation of
// the columns b and d of the table c in database.
func (s mysqlScratch) listedColumns(c *qt.C, database string) string {
	c.Helper()
	var columns string
	c.Assert(s.admin.QueryRowContext(c.Context(),
		"SELECT GROUP_CONCAT(CONCAT_WS(' ', COLUMN_NAME, COLUMN_TYPE, CHARACTER_SET_NAME, COLLATION_NAME) ORDER BY COLUMN_NAME SEPARATOR '; ') "+
			"FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = 'c' AND COLUMN_NAME IN ('b', 'd')",
		database,
	).Scan(&columns), qt.IsNil)
	return columns
}

// TestSchemaApplyConvergesOnAListedTypeE2E applies a declaration whose ENUM
// and SET columns are spelled otherwise than the catalog spells them, then
// plans it again. The apply adds the columns, and the second plan is empty:
// the catalog's enum('ok','x') is the type enum("ok","x") declares, and the
// character set or collation a type names after its list is read back as the
// column's own. Compared as text, each apply planned a MODIFY COLUMN for both
// columns again.
func TestSchemaApplyConvergesOnAListedTypeE2E(t *testing.T) {
	tests := []struct {
		name   string
		target clirun.Target
		file   string
		body   string
		apply  []string
		plan   []string
		synced string
		want   map[string]string
	}{
		{
			name:   "ptah HCL",
			target: clirun.Ptah,
			file:   "schema.hcl",
			body:   listedTypesHCL,
			apply:  []string{"schema", "apply", "--db-url", "{url}", "--schema-file", "{file}", "--auto-approve"},
			plan:   []string{"schema", "apply", "--db-url", "{url}", "--schema-file", "{file}", "--dry-run"},
			synced: "Schema is synced, no changes to be made.",
			want: map[string]string{
				"MySQL":   "b enum('ok','x') utf8mb4 utf8mb4_0900_ai_ci; d set('a','b') utf8mb4 utf8mb4_0900_ai_ci",
				"MariaDB": "b enum('ok','x') utf8mb4 utf8mb4_uca1400_ai_ci; d set('a','b') utf8mb4 utf8mb4_uca1400_ai_ci",
			},
		},
		{
			name:   "ptah-compat HCL",
			target: clirun.Compat,
			file:   "schema.hcl",
			body:   listedTypesHCL,
			apply:  []string{"schema", "apply", "-u", "{url}", "--to", "file://{file}", "--auto-approve"},
			plan:   []string{"schema", "apply", "-u", "{url}", "--to", "file://{file}", "--dry-run"},
			synced: "Schema is synced, no changes to be made",
			want: map[string]string{
				"MySQL":   "b enum('ok','x') utf8mb4 utf8mb4_0900_ai_ci; d set('a','b') utf8mb4 utf8mb4_0900_ai_ci",
				"MariaDB": "b enum('ok','x') utf8mb4 utf8mb4_uca1400_ai_ci; d set('a','b') utf8mb4 utf8mb4_uca1400_ai_ci",
			},
		},
		{
			name:   "ptah YAML with a character set after the list",
			target: clirun.Ptah,
			file:   "schema.yaml",
			body:   listedTypesYAML,
			apply:  []string{"schema", "apply", "--db-url", "{url}", "--schema-file", "{file}", "--auto-approve"},
			plan:   []string{"schema", "apply", "--db-url", "{url}", "--schema-file", "{file}", "--dry-run"},
			synced: "Schema is synced, no changes to be made.",
			want: map[string]string{
				"MySQL":   "b enum('ok','x') latin1 latin1_swedish_ci; d set('a','b') utf8mb4 utf8mb4_bin",
				"MariaDB": "b enum('ok','x') latin1 latin1_swedish_ci; d set('a','b') utf8mb4 utf8mb4_bin",
			},
		},
	}
	for _, engine := range mysqlServerEngines {
		for _, test := range tests {
			t.Run(engine.name+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				scratch := newMySQLFamilyScratch(c, engine.admin)
				name, database := scratch.builtAs(c, "listed", "CREATE TABLE c (id int PRIMARY KEY) DEFAULT CHARSET=utf8mb4;")
				file := writeDeclaredSchemaFile(c, test.file, strings.ReplaceAll(test.body, "{database}", name))
				places := strings.NewReplacer("{url}", database, "{file}", filepath.ToSlash(file))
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
				c.Assert(applied.Stdout, qt.Contains, "ADD COLUMN", historyComment(applied))
				c.Assert(planned.ExitCode, qt.Equals, 0, historyComment(planned))
				c.Assert(planned.Stdout, qt.Contains, test.synced, historyComment(planned))
				c.Assert(scratch.listedColumns(c, name), qt.Equals, test.want[engine.name])
			})
		}
	}
}
