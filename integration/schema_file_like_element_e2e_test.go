//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
)

// TestSchemaApplyRefusesALikeElementE2E applies a schema file that copies a
// table's columns with LIKE to the database that file builds. The file is
// refused, and the table keeps its columns and its row. Read as a column called
// like, the plan drops both columns the table has (stokaro/ptah#7650).
func TestSchemaApplyRefusesALikeElementE2E(t *testing.T) {
	c := qt.New(t)
	target, _ := scratchReplayDatabase(c)
	conn := connectDevDialect(c, target)
	for _, statement := range []string{
		"CREATE TABLE b (id int, n text)",
		"CREATE TABLE a (LIKE b)",
		"INSERT INTO a VALUES (1, 'kept')",
	} {
		_, err := conn.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil)
	}
	schema := writeDeclaredSchemaFile(c, "schema.sql", "CREATE TABLE b (id int, n text);\nCREATE TABLE a (LIKE b);\n")

	applied := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", schema, "--auto-approve")

	c.Assert(applied.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s", applied.Stdout))
	c.Assert(applied.Stderr, qt.Contains, "schema.sql:2:17: unsupported feature: LIKE, which copies the columns of another table")
	c.Assert(heldColumns(c, target, "SELECT string_agg(column_name, ',' ORDER BY ordinal_position) "+
		"FROM information_schema.columns WHERE table_schema = 'public' AND table_name = 'a'"), qt.Equals, "id,n")
	c.Assert(heldColumns(c, target, "SELECT n FROM a"), qt.Equals, "kept")
}
