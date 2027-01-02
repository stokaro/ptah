//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/dbtarget"
)

// statedKeyParts reads the columns of the primary key of t in key order, each with
// its direction and, on the MySQL family, the length of its prefix.
const (
	sqlServerKeyParts = `SELECT CONCAT(c.name, ' ', CASE ic.is_descending_key WHEN 1 THEN 'DESC' ELSE 'ASC' END)
FROM sys.indexes i JOIN sys.index_columns ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id
JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
WHERE i.object_id = OBJECT_ID(N'dbo.t') AND i.is_primary_key = 1 ORDER BY ic.key_ordinal`
	mysqlFamilyKeyParts = `SELECT CONCAT(COLUMN_NAME, ' ', IF(COLLATION = 'D', 'DESC', 'ASC'), IFNULL(CONCAT(' ', SUB_PART), ''))
FROM information_schema.STATISTICS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 't' AND INDEX_NAME = 'PRIMARY' ORDER BY SEQ_IN_INDEX`
)

// keyInYAMLAndGo writes the table t with the key (id, s) and the added column z as a
// YAML file and as a Go package. Neither has a word for a direction or a prefix.
func keyInYAMLAndGo(c *qt.C) (yamlFile, goRoot string) {
	c.Helper()
	yamlFile = writeDeclaredSchemaFile(c, "schema.yaml", `tables:
  T:
    name: t
    primary_key: [id, s]
    columns:
      id:
        type: INT
        nullable: false
      s:
        type: VARCHAR(50)
        nullable: false
      z:
        type: INT
`)
	goRoot = c.TempDir()
	c.Assert(os.WriteFile(filepath.Join(goRoot, "t.go"), []byte(`package models

//ptah:schema:table name="t" primary_key="id,s"
type T struct {
	//ptah:schema:field name="id" type="INT" not_null="true"
	ID int
	//ptah:schema:field name="s" type="VARCHAR(50)" not_null="true"
	S string
	//ptah:schema:field name="z" type="INT"
	Z *int
}
`), 0o600), qt.IsNil)
	return yamlFile, goRoot
}

// A key that descends, or that stands on a prefix, in a database described by a YAML
// file or by Go annotations is kept as it is, and a warning names it. The rest of
// the schema is compared and migrated both ways.
func TestKeyPartsTheSchemaCannotStateAreKeptE2E(t *testing.T) {
	tests := []struct {
		name    string
		engine  dbtarget.Engine
		held    string
		read    string
		parts   []string
		warning string
	}{
		{
			name: "SQL Server", engine: dbtarget.SQLServer,
			held: "CREATE TABLE t (id INT NOT NULL, s VARCHAR(50) NOT NULL, CONSTRAINT t_key PRIMARY KEY (id DESC, s))",
			read: sqlServerKeyParts, parts: []string{"id DESC", "s ASC"}, warning: "the database holds PRIMARY KEY (id DESC, s)",
		},
		{
			name: "MySQL", engine: dbtarget.MySQL,
			held: "CREATE TABLE t (id INT NOT NULL, s VARCHAR(50) NOT NULL, PRIMARY KEY (id DESC, s(10)))",
			read: mysqlFamilyKeyParts, parts: []string{"id DESC", "s ASC 10"}, warning: "the database holds PRIMARY KEY (id DESC, s(10))",
		},
		{
			name: "MariaDB", engine: dbtarget.MariaDB,
			held: "CREATE TABLE t (id INT NOT NULL, s VARCHAR(50) NOT NULL, PRIMARY KEY (id DESC, s(10)))",
			read: mysqlFamilyKeyParts, parts: []string{"id DESC", "s ASC 10"}, warning: "the database holds PRIMARY KEY (id DESC, s(10))",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			yamlFile, goRoot := keyInYAMLAndGo(c)
			for _, source := range [][]string{{"--schema-file", yamlFile}, {"--root-dir", goRoot}} {
				dbURL := dbtarget.Scratch(c, test.engine)
				conn, err := dbschema.ConnectToDatabase(c.Context(), dbURL)
				c.Assert(err, qt.IsNil)
				c.Cleanup(func() { dbschema.CloseAndWarn(conn) })
				_, err = conn.ExecContext(c.Context(), test.held)
				c.Assert(err, qt.IsNil)
				migrations := c.TempDir()
				run := func(args ...string) string {
					result := runPtahIn(c, args...)
					c.Assert(result.ExitCode, qt.Equals, 0, historyComment(result))
					return result.Stdout + result.Stderr
				}
				described := func(args ...string) []string { return append(append(args, "--db-url", dbURL), source...) }

				generated := run(described("migrations", "generate", "--migrations-dir", migrations, "--name", "column")...)
				c.Assert(generated, qt.Contains, test.warning)
				run("migrations", "up", "--db-url", dbURL, "--migrations-dir", migrations)
				c.Assert(run(described("schema", "apply", "--dry-run")...), qt.Contains, "Schema is synced")
				c.Assert(accountNames(c, c.Context(), conn, test.read), qt.DeepEquals, test.parts)
				run("migrations", "down", "--db-url", dbURL, "--migrations-dir", migrations, "--target", "0", "--confirm")
				c.Assert(accountNames(c, c.Context(), conn, test.read), qt.DeepEquals, test.parts)
				c.Assert(run(described("schema", "apply", "--auto-approve")...), qt.Contains, test.warning)
				c.Assert(accountNames(c, c.Context(), conn, test.read), qt.DeepEquals, test.parts)
			}
		})
	}
}
