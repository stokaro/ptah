package dbschema_test

import (
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
)

// A libsql+file URL names a local file, so a connection opens that file with
// SQLite's own driver and reaches no server.
func TestConnectToDatabase_LibSQLFileURLOpensTheLocalFile(t *testing.T) {
	c := qt.New(t)
	path := filepath.ToSlash(filepath.Join(c.TempDir(), "app.db"))
	writer, err := dbschema.ConnectToDatabase(c.Context(), "sqlite://"+path)
	c.Assert(err, qt.IsNil)
	_, err = writer.ExecContext(c.Context(), "CREATE TABLE users (id INTEGER PRIMARY KEY)")
	c.Assert(err, qt.IsNil)
	c.Assert(writer.Close(), qt.IsNil)

	conn, err := dbschema.ConnectToDatabase(c.Context(), "libsql+file://"+path)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(conn.Close(), qt.IsNil) })
	live, err := dbschema.ReadSchemaWithSchemasContext(c.Context(), conn, nil)

	c.Assert(err, qt.IsNil)
	c.Assert(conn.Info().Dialect, qt.Equals, "sqlite")
	c.Assert(live.Tables, qt.HasLen, 1)
	c.Assert(live.Tables[0].Name, qt.Equals, "users")
}
