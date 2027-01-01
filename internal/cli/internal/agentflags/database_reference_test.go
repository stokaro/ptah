package agentflags_test

import (
	"io"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/spf13/cobra"

	"ptah.run/dbschema"
	"ptah.run/internal/agentapi"
	"ptah.run/internal/agentaudit"
	"ptah.run/internal/atlasurl"
	"ptah.run/internal/cli/internal/agentflags"
)

// buildSession builds the session a command line configures.
func buildSession(c *qt.C, args ...string) (*agentapi.Session, error) {
	c.Helper()
	cmd := &cobra.Command{}
	cmd.SetErr(io.Discard)
	opts := agentflags.Register(cmd)
	c.Assert(cmd.ParseFlags(args), qt.IsNil)
	session, closeSession, err := agentflags.Build(cmd, opts, agentaudit.SurfaceMCP)
	c.Cleanup(closeSession)
	return session, err
}

// sqliteWithTable creates a database with one table and returns its URL.
func sqliteWithTable(c *qt.C, table string) string {
	c.Helper()
	address := atlasurl.SQLiteURLFromPath(filepath.Join(c.TempDir(), "target.db"))
	conn, err := dbschema.ConnectToDatabase(c.Context(), address)
	c.Assert(err, qt.IsNil)
	_, err = conn.ExecContext(c.Context(), "CREATE TABLE "+table+" (id INTEGER)")
	c.Assert(err, qt.IsNil)
	c.Assert(conn.Close(), qt.IsNil)
	return address
}

func TestDatabaseURL_ReadsAReference(t *testing.T) {
	t.Run("a file", func(t *testing.T) {
		c := qt.New(t)
		path := filepath.Join(c.TempDir(), "url")
		c.Assert(os.WriteFile(path, []byte(sqliteWithTable(c, "users")+"\n"), 0o600), qt.IsNil)

		session, err := buildSession(c, "--database-url", "file:"+path, "--database-name", "app",
			"--database-class", "dev", "--allow-database-inspect", "allow")
		c.Assert(err, qt.IsNil)
		read, err := session.ReadDatabase(c.Context(), agentapi.ReadDatabaseRequest{})

		c.Assert(err, qt.IsNil)
		c.Assert(read.Objects, qt.HasLen, 1)
		c.Assert(read.Objects[0].Name, qt.Equals, "users")
	})

	t.Run("a variable", func(t *testing.T) {
		c := qt.New(t)
		c.Setenv("APP_DATABASE", sqliteWithTable(c, "orders"))

		session, err := buildSession(c, "--database-url", "env:APP_DATABASE",
			"--database-class", "dev", "--allow-database-inspect", "allow")
		c.Assert(err, qt.IsNil)
		read, err := session.ReadDatabase(c.Context(), agentapi.ReadDatabaseRequest{})

		c.Assert(err, qt.IsNil)
		c.Assert(read.Objects, qt.HasLen, 1)
		c.Assert(read.Objects[0].Name, qt.Equals, "orders")
	})
}

// The file is read again for each connection, and the class the operator gave
// belongs to the database it named at startup.
func TestDatabaseURL_ReferenceThatMovesIsRefused(t *testing.T) {
	c := qt.New(t)
	path := filepath.Join(c.TempDir(), "url")
	c.Assert(os.WriteFile(path, []byte(sqliteWithTable(c, "users")), 0o600), qt.IsNil)
	session, err := buildSession(c, "--database-url", "file:"+path, "--database-class", "dev", "--allow-database-inspect", "allow")
	c.Assert(err, qt.IsNil)
	_, err = session.ReadDatabase(c.Context(), agentapi.ReadDatabaseRequest{})
	c.Assert(err, qt.IsNil)

	c.Assert(os.WriteFile(path, []byte(sqliteWithTable(c, "secrets")), 0o600), qt.IsNil)
	_, err = session.ReadDatabase(c.Context(), agentapi.ReadDatabaseRequest{})

	c.Assert(err, qt.ErrorMatches, `.*the address no longer names the database this process was started with; restart it to use another one`)
}

func TestDatabaseURL_ReferenceFailurePath(t *testing.T) {
	for _, test := range []struct {
		name  string
		value string
		want  string
	}{
		{name: "a variable that is not set", value: "env:PTAH_TEST_NO_SUCH_VARIABLE", want: `--database-url: .*PTAH_TEST_NO_SUCH_VARIABLE is unset or empty`},
		{name: "a file that is not there", value: "file:no-such-file", want: `--database-url: read credential file no-such-file: .*`},
		{name: "nothing named", value: "env:", want: `--database-url: .*env: names nothing; write env:NAME or file:/path`},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			_, err := buildSession(c, "--database-url", test.value, "--database-class", "dev")

			c.Assert(err, qt.ErrorMatches, test.want)
		})
	}
}

// A reference to a bare password is refused before a client connects, and the
// refusal repeats no part of it.
func TestDatabaseURL_ReferenceToNoDatabase_FailurePath(t *testing.T) {
	for _, test := range []struct {
		name  string
		value string
	}{
		{name: "one word", value: "hunter2"},
		{name: "two words", value: "hunter2:sesame"},
		{name: "a scheme no engine has", value: "hunter2://sesame"},
		{name: "a user and a password", value: "postgres:sesame"},
		{name: "a login without a scheme", value: "hunter2:sesame@db.internal/shop"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Setenv("APP_DATABASE", test.value)

			_, err := buildSession(c, "--database-url", "env:APP_DATABASE", "--database-class", "dev")

			c.Assert(err, qt.ErrorMatches, `--database-url: the value env:APP_DATABASE names does not start with the scheme of an engine .*`)
			c.Assert(err.Error(), qt.Not(qt.Matches), `.*(hunter2|sesame).*`)
		})
	}
}
