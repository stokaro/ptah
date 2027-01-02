package schema_test

import (
	"bytes"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/cli/root"
)

// runLineageSplit runs the verb through the shipped command tree and keeps the
// streams apart: the events are for a catalog, and what they leave out is for a
// person.
func runLineageSplit(c *qt.C, args ...string) (stdout, stderr string, code int) {
	c.Helper()
	cmd := root.NewRootCommand()
	var out, errOut bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&errOut)
	code = root.RunContext(c.Context(), cmd, append([]string{"schema", "lineage"}, args...)...)
	return out.String(), errOut.String(), code
}

func TestSchemaLineageOpenLineage_SchemaFile_HappyPath(t *testing.T) {
	c := qt.New(t)
	path := writeSchemaSQLFile(c, c.TempDir(), "schema.sql", lineageSchemaSQL)
	args := []string{"--schema-file", path, "--dialect", "postgres", "--format", "openlineage", "--namespace", "postgres://db.example:5432"}

	stdout, stderr, code := runLineageSplit(c, args...)
	again, _, _ := runLineageSplit(c, args...)

	c.Assert(code, qt.Equals, 0, qt.Commentf("%s", stderr))
	c.Assert(strings.Count(stdout, "\n"), qt.Equals, 1)
	c.Assert(stdout, qt.Contains, `"job":{"namespace":"postgres://db.example:5432","name":"active_users"}`)
	c.Assert(stdout, qt.Contains, `"contact":{"inputFields":[{"namespace":"postgres://db.example:5432","name":"users","field":"email"}]}`)
	c.Assert(again, qt.Equals, stdout)
	// The join was not resolved, and neither routine is a dataset.
	c.Assert(stderr, qt.Contains, "warning: view joined has no event, because its columns were not resolved: ")
	c.Assert(stderr, qt.Contains, "warning: routine all_emails is left out, because an OpenLineage event describes datasets\n")
	c.Assert(stderr, qt.Contains, "warning: routine order_count is left out, because an OpenLineage event describes datasets; it was not fully resolved either: ")
}

func TestSchemaLineageOpenLineage_EventTime_HappyPath(t *testing.T) {
	c := qt.New(t)
	path := writeSchemaSQLFile(c, c.TempDir(), "schema.sql", lineageSchemaSQL)

	stdout, stderr, code := runLineageSplit(c, "--schema-file", path, "--format", "openlineage", "--namespace", "n", "--event-time", "2026-01-02T16:04:05+01:00")

	c.Assert(code, qt.Equals, 0, qt.Commentf("%s", stderr))
	var event struct{ EventTime string }
	c.Assert(json.Unmarshal([]byte(stdout), &event), qt.IsNil)
	c.Assert(event.EventTime, qt.Equals, "2026-01-02T15:04:05Z")
}

// The inputs are the relations a view selects from, also where no column of
// them feeds it. What is no relation is no input, and a warning names it.
func TestSchemaLineageOpenLineage_InputsOfAView(t *testing.T) {
	tests := []struct {
		name, body string
		inputs     []string
		stderr     string
	}{
		{name: "a count", body: "SELECT count(*) AS c FROM users", inputs: []string{"users"}},
		{name: "a constant", body: "SELECT 1 AS one FROM sales.orders", inputs: []string{"sales.orders"}},
		{name: "another view", body: "SELECT count(*) AS c FROM active", inputs: []string{"active"}},
		{name: "only the parent table", body: "SELECT id FROM ONLY users", inputs: []string{"users"}},
		{
			name: "a function", body: "SELECT g AS n FROM generate_series(1, 3) g",
			stderr: "warning: the event of view v has no input for generate_series, because a function is no dataset\n",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			path := writeSchemaSQLFile(c, c.TempDir(), "schema.sql",
				"CREATE TABLE users (id INTEGER PRIMARY KEY);\nCREATE VIEW v AS "+test.body+";\n")

			stdout, stderr, code := runLineageSplit(c, "--schema-file", path, "--format", "openlineage", "--namespace", "n")

			c.Assert(code, qt.Equals, 0, qt.Commentf("%s", stderr))
			c.Assert(stderr, qt.Equals, test.stderr)
			var event struct{ Inputs []struct{ Name string } }
			c.Assert(json.Unmarshal([]byte(stdout), &event), qt.IsNil)
			var inputs []string
			for _, input := range event.Inputs {
				inputs = append(inputs, input.Name)
			}
			c.Assert(inputs, qt.DeepEquals, test.inputs)
		})
	}
}

func TestSchemaLineageOpenLineage_LiveDatabase_HappyPath(t *testing.T) {
	c := qt.New(t)
	database := "sqlite://" + filepath.ToSlash(filepath.Join(c.TempDir(), "app.db"))
	conn, err := dbschema.ConnectToDatabase(c.Context(), database)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)
	for _, statement := range []string{"CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT)", "CREATE VIEW v AS SELECT id, email AS mail FROM users"} {
		_, err := conn.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil)
	}

	stdout, stderr, code := runLineageSplit(c, "--db-url", database, "--format", "openlineage", "--namespace", "app-file")

	c.Assert(code, qt.Equals, 0, qt.Commentf("%s", stderr))
	c.Assert(stdout, qt.Contains, `"inputs":[{"namespace":"app-file","name":"main.users"}]`)
	c.Assert(stdout, qt.Not(qt.Contains), c.TempDir())
}

func TestSchemaLineageOpenLineage_FailurePath(t *testing.T) {
	tests := []struct {
		name string
		args []string
		want string
	}{
		{
			name: "a schema file without a namespace", args: []string{"--schema-file", "s.sql", "--format", "openlineage"},
			want: "--format openlineage requires --namespace: a schema source does not say which server its tables are on",
		},
		{
			name: "a database that is a file", args: []string{"--db-url", "sqlite://app.db", "--format", "openlineage"},
			want: "--db-url does not name a server by host and port; pass --namespace",
		},
		{
			name: "a namespace with credentials", args: []string{"--schema-file", "s.sql", "--format", "openlineage", "--namespace", "postgres://app:hunter2@db/app"},
			want: "--namespace takes the name of a server, such as postgres://db.example:5432, with no user name, password, query or fragment",
		},
		{
			name: "a namespace with a query", args: []string{"--schema-file", "s.sql", "--format", "openlineage", "--namespace", "postgres://db?password=hunter2"},
			want: "--namespace takes the name of a server",
		},
		{
			name: "a namespace with the settings of SQL Server", args: []string{"--schema-file", "s.sql", "--format", "openlineage", "--namespace", "sqlserver://h:1433;user id=sa;password=hunter2"},
			want: "--namespace takes the name of a server",
		},
		{
			name: "a namespace with other settings", args: []string{"--schema-file", "s.sql", "--format", "openlineage", "--namespace", "sqlserver://h:1433;database=app"},
			want: "--namespace takes the name of a server",
		},
		{
			name: "a namespace that is a connection string", args: []string{"--schema-file", "s.sql", "--format", "openlineage", "--namespace", "host=db password=hunter2"},
			want: "--namespace takes the name of a server",
		},
		{
			name: "a time that is none", args: []string{"--schema-file", "s.sql", "--format", "openlineage", "--namespace", "n", "--event-time", "yesterday"},
			want: `invalid --event-time "yesterday": expected a time such as 2026-01-02T15:04:05Z`,
		},
		{name: "the namespace beside another format", args: []string{"--schema-file", "s.sql", "--namespace", "n"}, want: "--namespace requires --format openlineage"},
		{
			name: "the time beside another format", args: []string{"--schema-file", "s.sql", "--format", "dot", "--event-time", "2026-01-02T15:04:05Z"},
			want: "--event-time requires --format openlineage",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			stdout, stderr, code := runLineageSplit(c, test.args...)
			c.Assert(code, qt.Equals, 2)
			c.Assert(stdout, qt.Equals, "")
			c.Assert(stderr, qt.Contains, test.want)
			c.Assert(stderr, qt.Not(qt.Contains), "hunter2")
		})
	}
}
