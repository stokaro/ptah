package schema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
)

func TestNativeDeclaredData(t *testing.T) {
	c := qt.New(t)
	t.Chdir(t.TempDir())
	const ddl = "CREATE TABLE countries(id INTEGER PRIMARY KEY, code text);"
	seedSQLite(c, "target.db", ddl+" INSERT INTO countries VALUES(1,'CA'),(3,'DE');")
	path := writeSchemaSQLFile(c, ".", "schema.sql", ddl+" INSERT INTO countries VALUES(1,'US'),(2,'IL');")
	out, err := runSchema("", "apply", "--schema-file", path, "--db-url", "sqlite://target.db", "--auto-approve")
	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	conn, err := dbschema.ConnectToDatabase(t.Context(), "sqlite://target.db")
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)
	var got string
	c.Assert(conn.QueryRowContext(t.Context(), "SELECT group_concat(code, '|') FROM (SELECT * FROM countries ORDER BY id)").Scan(&got), qt.IsNil)
	c.Assert(got, qt.Equals, "CA|IL|DE")
}
