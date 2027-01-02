package generate_test

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform/capability"
	"ptah.run/core/sqlutil"
	"ptah.run/internal/cli/generate"
	"ptah.run/internal/cli/internal/exitcode"
	"ptah.run/internal/cli/root"
)

func runGenerateHelperProcess() {
	if os.Getenv("GO_WANT_GENERATE_HELPER_PROCESS") != "1" {
		return
	}
	fmt.Fprint(os.Stdout, "tables:\n  configured_widgets:\n    columns:\n      id: {type: INTEGER, primary: true}\n")
	os.Exit(0)
}

// TestGenerateHelperProcess is not a real test; the config integration test
// re-executes this binary as an external schema loader.
func TestGenerateHelperProcess(t *testing.T) {
	runGenerateHelperProcess()
}

func executeGenerate(c *qt.C, cmd interface {
	SetOut(io.Writer)
	SetErr(io.Writer)
	Execute() error
}) (stdoutText, stderrText string, executeErr error) {
	c.Helper()
	var stdout bytes.Buffer
	var stderr bytes.Buffer
	cmd.SetOut(&stdout)
	cmd.SetErr(&stderr)
	err := cmd.Execute()
	return stdout.String(), stderr.String(), err
}

func outputStatementContaining(output, marker string) string {
	for statement := range strings.SplitSeq(output, "-- Statement ") {
		if strings.Contains(statement, marker) {
			return statement
		}
	}
	return ""
}

func TestGenerateCommand_UsesExternalSchemaFromPtahConfigEnv(t *testing.T) {
	c := qt.New(t)

	configPath := filepath.Join(t.TempDir(), "ptah.yaml")
	config := fmt.Sprintf(`env:
  verified:
    external_schema:
      program: [%s, "-test.run=TestGenerateHelperProcess"]
      format: yaml
      env: ["GO_WANT_GENERATE_HELPER_PROCESS=1"]
`, strconv.Quote(os.Args[0]))
	// configPath is rooted in t.TempDir and is not influenced by production input.
	c.Assert(os.WriteFile(configPath, []byte(config), 0o600), qt.IsNil) // #nosec G703 -- controlled test-only path

	// --allow-external-schema is the older spelling of --allow-config-exec;
	// both give the program policy the native root attaches.
	for _, optIn := range []string{"--allow-config-exec", "--allow-external-schema"} {
		t.Run(optIn, func(t *testing.T) {
			c := qt.New(t)
			cmd := root.NewRootCommand()
			cmd.SetArgs([]string{
				"schema", "render",
				"--config", configPath,
				"--env", "verified",
				optIn,
				"--dialect", "postgres",
			})

			stdout, stderr, err := executeGenerate(c, cmd)

			c.Assert(err, qt.IsNil)
			c.Assert(stdout, qt.Contains, `CREATE TABLE "configured_widgets"`)
			c.Assert(stdout, qt.Not(qt.Contains), "Found 1 tables")
			c.Assert(stderr, qt.Contains, "Found 1 tables")
		})
	}
}

func TestGenerateCommand_RejectsImplicitExternalSchemaFromConfig(t *testing.T) {
	c := qt.New(t)

	configPath := filepath.Join(t.TempDir(), "ptah.yaml")
	config := fmt.Sprintf(`external_schema:
  program: [%s, "-test.run=TestGenerateHelperProcess"]
  format: yaml
  env: ["GO_WANT_GENERATE_HELPER_PROCESS=1"]
`, strconv.Quote(os.Args[0]))
	c.Assert(
		os.WriteFile(configPath, []byte(config), 0o600), // #nosec G703 -- controlled test-only path
		qt.IsNil,
	)

	cmd := root.NewRootCommand()
	cmd.SetArgs([]string{"schema", "render", "--config", configPath, "--dialect", "postgres"})

	_, _, err := executeGenerate(c, cmd)

	c.Assert(err, qt.ErrorMatches, "ptah.yaml external_schema runs .*: a program named in a project file does not run without permission; pass --allow-config-exec to run it")
}

func TestGenerateCommandUnsupportedDialectExits2WithoutPanicTrace(t *testing.T) {
	c := qt.New(t)

	cmd := generate.NewGenerateCommand()
	var out bytes.Buffer
	var errOut bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&errOut)
	cmd.SetArgs([]string{"--root-dir", filepath.Join("..", "..", "..", "internal", "stubs"), "--dialect", "db2"})

	err := cmd.Execute()

	c.Assert(err, qt.IsNotNil)
	c.Assert(exitcode.Code(err, 0), qt.Equals, 2)
	c.Assert(errOut.String(), qt.Contains, "error: error rendering db2 schema: unsupported database dialect: db2")
	c.Assert(errOut.String(), qt.Not(qt.Contains), "panic:")
	c.Assert(errOut.String(), qt.Not(qt.Contains), "goroutine")
	c.Assert(errOut.String(), qt.Not(qt.Contains), "Usage:")
}

func TestGenerateCommand_MutualForeignKeysAreTwoPhase(t *testing.T) {
	c := qt.New(t)

	fixtureDir := filepath.Join("..", "..", "..", "integration", "internal", "fixtures", "entities", "029-roundtrip-mutual-cycle")
	cmd := generate.NewGenerateCommand()
	cmd.SetArgs([]string{"--root-dir", fixtureDir, "--dialect", "postgres"})
	stdout, stderr, err := executeGenerate(c, cmd)
	c.Assert(err, qt.IsNil, qt.Commentf("generate stderr:\n%s", stderr))

	sql := stdout
	leftCreate := outputStatementContaining(sql, `CREATE TABLE "left_nodes"`)
	rightCreate := outputStatementContaining(sql, `CREATE TABLE "right_nodes"`)
	c.Assert(leftCreate, qt.Not(qt.Equals), "")
	c.Assert(rightCreate, qt.Not(qt.Equals), "")
	c.Assert(leftCreate, qt.Not(qt.Contains), "FOREIGN KEY")
	c.Assert(rightCreate, qt.Not(qt.Contains), "FOREIGN KEY")
	c.Assert(sql, qt.Contains, `ALTER TABLE "left_nodes" ADD CONSTRAINT "fk_left_nodes_right_id" FOREIGN KEY ("right_id") REFERENCES "right_nodes"("id")`)
	c.Assert(sql, qt.Contains, `ALTER TABLE "right_nodes" ADD CONSTRAINT "fk_right_nodes_left_id" FOREIGN KEY ("left_id") REFERENCES "left_nodes"("id")`)
}

func TestGenerateCommand_JsonEmbeddedFieldRendersOnce(t *testing.T) {
	c := qt.New(t)

	fixtureDir := filepath.Join("..", "..", "..", "integration", "internal", "fixtures", "entities", "023-go-annotations-objects")
	cmd := generate.NewGenerateCommand()
	cmd.SetArgs([]string{"--root-dir", fixtureDir, "--dialect", "postgres"})
	stdout, stderr, err := executeGenerate(c, cmd)
	c.Assert(err, qt.IsNil, qt.Commentf("generate stderr:\n%s", stderr))

	usersCreate := outputStatementContaining(stdout, `CREATE TABLE "users"`)
	c.Assert(usersCreate, qt.Not(qt.Equals), "")
	c.Assert(strings.Count(usersCreate, `"metadata" JSONB NOT NULL`), qt.Equals, 1)
	outStr := strings.ReplaceAll(stdout, "\"", "")
	c.Assert(outStr, qt.Contains, "CREATE VIEW active_users")
	c.Assert(outStr, qt.Contains, "CREATE MATERIALIZED VIEW user_stats")
	c.Assert(outStr, qt.Contains, "CREATE TRIGGER")
	c.Assert(outStr, qt.Contains, "CREATE SEQUENCE fixture_order_seq")
	c.Assert(outStr, qt.Contains, "ON SEQUENCE")
	c.Assert(outStr, qt.Contains, "GRANT ")
	c.Assert(outStr, qt.Contains, "WITH GRANT OPTION")
	c.Assert(outStr, qt.Contains, "CREATE ROLE fixture_app_user")
	c.Assert(outStr, qt.Contains, "CONSTRAINT users_email_check")
}

func TestGenerateCommand_StdoutIsExecutableSQL(t *testing.T) {
	c := qt.New(t)

	schemaPath := filepath.Join(t.TempDir(), "schema.yaml")
	c.Assert(os.WriteFile(schemaPath, []byte(`enums:
  account_status: [active, suspended]
tables:
  accounts:
    columns:
      id: {type: INTEGER, primary: true}
      status: {type: account_status, not_null: true}
`), 0o600), qt.IsNil)

	cmd := generate.NewGenerateCommand()
	cmd.SetArgs([]string{"--schema-file", schemaPath, "--dialect", "postgres"})
	stdout, stderr, err := executeGenerate(c, cmd)

	c.Assert(err, qt.IsNil)
	c.Assert(strings.Count(stdout, `CREATE TYPE "account_status"`), qt.Equals, 1)
	c.Assert(stdout, qt.Contains, `CREATE TABLE "accounts"`)
	c.Assert(stdout, qt.Not(qt.Contains), "Found 1 tables")
	c.Assert(stdout, qt.Not(qt.Contains), "Table Dependencies:")
	c.Assert(stdout, qt.Not(qt.Contains), "=== POSTGRES SCHEMA ===")
	c.Assert(stderr, qt.Contains, "Found 1 tables")
	c.Assert(stderr, qt.Contains, "Table Dependencies:")
}

func TestGenerateCommand_OmittedDialectForeignKeyFailureKeepsStdoutEmpty(t *testing.T) {
	c := qt.New(t)

	fixtureDir := filepath.Join("..", "..", "..", "integration", "internal", "fixtures", "entities", "029-roundtrip-mutual-cycle")
	cmd := generate.NewGenerateCommand()
	cmd.SetArgs([]string{"--root-dir", fixtureDir})
	stdout, stderr, err := executeGenerate(c, cmd)

	c.Assert(err, qt.ErrorMatches, "error rendering clickhouse schema: clickhouse does not support foreign keys")
	c.Assert(stdout, qt.Equals, "")
	c.Assert(stderr, qt.Contains, "Found 2 tables")
}

func TestGenerateCommand_OmittedDialectCoversEveryBuiltIn(t *testing.T) {
	c := qt.New(t)

	schemaPath := filepath.Join(t.TempDir(), "schema.yaml")
	c.Assert(os.WriteFile(schemaPath, []byte(`tables:
  accounts:
    columns:
      id: {type: INTEGER, primary: true}
`), 0o600), qt.IsNil)

	cmd := generate.NewGenerateCommand()
	cmd.SetArgs([]string{"--schema-file", schemaPath})
	stdout, stderr, err := executeGenerate(c, cmd)

	c.Assert(err, qt.IsNil, qt.Commentf("generate stderr:\n%s", stderr))
	c.Assert(renderedDialects(stdout), qt.DeepEquals, capability.DefaultDialects())
}

func renderedDialects(stdout string) []string {
	var sections []string
	for line := range strings.SplitSeq(stdout, "\n") {
		if name, ok := strings.CutPrefix(line, "-- "); ok && strings.HasSuffix(name, " schema") {
			sections = append(sections, strings.TrimSuffix(name, " schema"))
		}
	}
	return sections
}

// A SQL Server trigger's body runs to the end of its batch, so rendered with
// nothing between them, a statement-bodied trigger took the table after it
// into its body. Every SQL Server statement now ends its batch with GO, and
// the output splits back into its statements.
func TestGenerateCommand_EndsEverySQLServerBatch(t *testing.T) {
	c := qt.New(t)
	schemaPath := filepath.Join(t.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(schemaPath, []byte("CREATE TABLE t (id int PRIMARY KEY);\nGO\n"+
		"CREATE TRIGGER trg ON t AFTER INSERT AS SET NOCOUNT ON;\nGO\n"+
		"CREATE TABLE u (id int PRIMARY KEY);\nGO\n"), 0o600), qt.IsNil)
	cmd := generate.NewGenerateCommand()
	cmd.SetArgs([]string{"--schema-file", schemaPath, "--dialect", "sqlserver"})

	stdout, stderr, err := executeGenerate(c, cmd)

	c.Assert(err, qt.IsNil, qt.Commentf("generate stderr:\n%s", stderr))
	c.Assert(outputStatementContaining(stdout, "CREATE TRIGGER"), qt.Contains, "AS SET NOCOUNT ON;\nGO\n")
	c.Assert(sqlutil.SplitStatementsWithCommentsForDialect(stdout, "sqlserver"), qt.HasLen, 3)
}

// TestGenerateCommand_NumbersASQLServerColumnCheckPastTheSchema renders a
// CHECK nobody named, on a column or on the table, under
// `<table>_<column>_check`, numbered past every constraint name of the
// schema, compared without case: a CHECK, a primary key, a unique constraint,
// a default or a foreign key, and past the name of every table, view,
// sequence, routine and trigger, declared before the CHECK or after it. SQL
// Server keeps them all per schema: measured on SQL Server 2025, a CHECK on t
// under a name u holds fails the second CREATE TABLE with error 2714, and so
// does t_n_check beside T_N_CHECK under the default collation.
func TestGenerateCommand_NumbersASQLServerColumnCheckPastTheSchema(t *testing.T) {
	tests := []struct {
		name   string
		schema string
		want   string
	}{
		{
			name: "a name another table holds",
			schema: "CREATE TABLE u (id int PRIMARY KEY, m int, CONSTRAINT t_n_check CHECK (m > 0));\n" +
				"CREATE TABLE t (id int PRIMARY KEY, n bigint CHECK (n > 0));\n",
			want: "[n] bigint CONSTRAINT [t_n_check1] CHECK (n > 0)",
		},
		{
			name: "a name another table holds in another case",
			schema: "CREATE TABLE u (id int PRIMARY KEY, m int, CONSTRAINT T_N_CHECK CHECK (m > 0));\n" +
				"CREATE TABLE t (id int PRIMARY KEY, n int CHECK (n > 0));\n",
			want: "[n] int CONSTRAINT [t_n_check1] CHECK (n > 0)",
		},
		{
			name: "a CHECK of the table beside a name another table holds in another case",
			schema: "CREATE TABLE u (id int PRIMARY KEY, m int, CONSTRAINT T_N_CHECK CHECK (m > 0));\n" +
				"CREATE TABLE t (id int PRIMARY KEY, n int, CHECK (n > 0));\n",
			want: "CONSTRAINT [t_n_check1] CHECK (n > 0)",
		},
		{
			// The column's CHECK takes its name ahead of the CHECK of the
			// table on the same column, as both readers name them.
			name: "a column CHECK beside a name its own table holds in another case",
			schema: "CREATE TABLE t (id int PRIMARY KEY, n int CHECK (n > 0), m int, " +
				"CONSTRAINT T_N_CHECK CHECK (m > 0), CHECK (n < 9));\n",
			want: "[n] int CONSTRAINT [t_n_check1] CHECK (n > 0)",
		},
		{
			name: "names the table and another table hold",
			schema: "CREATE TABLE u (id int PRIMARY KEY, m int, CONSTRAINT t_n_check1 CHECK (m > 0));\n" +
				"CREATE TABLE t (id int PRIMARY KEY, m int, n int CHECK (n > 0), CONSTRAINT t_n_check CHECK (m > 0));\n",
			want: "[n] int CONSTRAINT [t_n_check2] CHECK (n > 0)",
		},
		{
			name: "a name the primary key of another table holds",
			schema: "CREATE TABLE u (id int CONSTRAINT t_n_check PRIMARY KEY);\n" +
				"CREATE TABLE t (id int PRIMARY KEY, n int CHECK (n > 0));\n",
			want: "[n] int CONSTRAINT [t_n_check1] CHECK (n > 0)",
		},
		{
			name: "a name a table primary key of another table holds in another case",
			schema: "CREATE TABLE u (id int NOT NULL, CONSTRAINT T_N_CHECK PRIMARY KEY (id));\n" +
				"CREATE TABLE t (id int PRIMARY KEY, n int CHECK (n > 0));\n",
			want: "[n] int CONSTRAINT [t_n_check1] CHECK (n > 0)",
		},
		{
			name: "a name a unique constraint of another table holds",
			schema: "CREATE TABLE u (id int PRIMARY KEY, m int CONSTRAINT t_n_check UNIQUE);\n" +
				"CREATE TABLE t (id int PRIMARY KEY, n int CHECK (n > 0));\n",
			want: "[n] int CONSTRAINT [t_n_check1] CHECK (n > 0)",
		},
		{
			name: "a name a default of another table holds",
			schema: "CREATE TABLE u (id int PRIMARY KEY, m int CONSTRAINT t_n_check DEFAULT 0);\n" +
				"CREATE TABLE t (id int PRIMARY KEY, n int CHECK (n > 0));\n",
			want: "[n] int CONSTRAINT [t_n_check1] CHECK (n > 0)",
		},
		{
			name: "the name of a table",
			schema: "CREATE TABLE t_n_check (id int PRIMARY KEY);\n" +
				"CREATE TABLE t (id int PRIMARY KEY, n int CHECK (n > 0));\n",
			want: "[n] int CONSTRAINT [t_n_check1] CHECK (n > 0)",
		},
		{
			name: "a name a foreign key of another table holds",
			schema: "CREATE TABLE p (id int PRIMARY KEY);\n" +
				"CREATE TABLE u (id int PRIMARY KEY, m int CONSTRAINT t_n_check REFERENCES p (id));\n" +
				"CREATE TABLE t (id int PRIMARY KEY, n int CHECK (n > 0));\n",
			want: "[n] int CONSTRAINT [t_n_check1] CHECK (n > 0)",
		},
		{
			name: "tc1: a CHECK of the table beside a name a default of another table holds",
			schema: "CREATE TABLE u (id int PRIMARY KEY, m int CONSTRAINT t_n_check DEFAULT 0);\n" +
				"CREATE TABLE t (id int PRIMARY KEY, n int, CHECK (n > 0));\n",
			want: "CONSTRAINT [t_n_check1] CHECK (n > 0)",
		},
		{
			name: "a CHECK of the table beside the number a default holds",
			schema: "CREATE TABLE u (id int PRIMARY KEY, m int CONSTRAINT t_n_check1 DEFAULT 0);\n" +
				"CREATE TABLE t (id int PRIMARY KEY, n int CHECK (n > 0), CHECK (n < 100));\n",
			want: "CONSTRAINT [t_n_check2] CHECK (n < 100)",
		},
		{
			name: "tc3: a CHECK of the table beside the name of a table",
			schema: "CREATE TABLE t_n_check (id int PRIMARY KEY);\n" +
				"CREATE TABLE t (id int PRIMARY KEY, n int, CHECK (n > 0));\n",
			want: "CONSTRAINT [t_n_check1] CHECK (n > 0)",
		},
		{
			name: "a CHECK of the table beside a table a later statement declares",
			schema: "CREATE TABLE t (id int PRIMARY KEY, n int, CHECK (n > 0));\n" +
				"CREATE TABLE T_N_CHECK (id int PRIMARY KEY);\n",
			want: "CONSTRAINT [t_n_check1] CHECK (n > 0)",
		},
		{
			name: "v2: a view of the name",
			schema: "CREATE TABLE t (id int PRIMARY KEY, n int CHECK (n > 0));\n" +
				"CREATE VIEW t_n_check AS SELECT id FROM t;\n",
			want: "[n] int CONSTRAINT [t_n_check1] CHECK (n > 0)",
		},
		{
			name: "v3: a sequence of the name",
			schema: "CREATE TABLE t (id int PRIMARY KEY, n int CHECK (n > 0));\n" +
				"CREATE SEQUENCE t_n_check START WITH 1;\n",
			want: "[n] int CONSTRAINT [t_n_check1] CHECK (n > 0)",
		},
		{
			name: "a procedure of the name",
			schema: "CREATE TABLE t (id int PRIMARY KEY, n int CHECK (n > 0));\n" +
				"CREATE PROCEDURE t_n_check AS SELECT 1;\n",
			want: "[n] int CONSTRAINT [t_n_check1] CHECK (n > 0)",
		},
		{
			name: "a trigger of the name",
			schema: "CREATE TABLE t (id int PRIMARY KEY, n int CHECK (n > 0));\n" +
				"CREATE TRIGGER t_n_check ON t AFTER INSERT AS SET NOCOUNT ON;\n",
			want: "[n] int CONSTRAINT [t_n_check1] CHECK (n > 0)",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			schemaPath := filepath.Join(t.TempDir(), "schema.sql")
			c.Assert(os.WriteFile(schemaPath, []byte(test.schema), 0o600), qt.IsNil)
			cmd := generate.NewGenerateCommand()
			cmd.SetArgs([]string{"--schema-file", schemaPath, "--dialect", "sqlserver"})

			stdout, stderr, err := executeGenerate(c, cmd)

			c.Assert(err, qt.IsNil, qt.Commentf("generate stderr:\n%s", stderr))
			c.Assert(stdout, qt.Contains, test.want)
		})
	}
}

func TestRenderIndexAnnotations(t *testing.T) {
	for _, tc := range []struct{ dialect, keys, expect string }{
		{"postgres", "lower(email),email DESC", "lower(email)"},
		{"sqlite", "coalesce(email, 'x,y') DESC", "coalesce(email, 'x,y')"},
		{"mysql", "email(10) DESC", "`email` (10) DESC"},
	} {
		t.Run(tc.dialect, func(t *testing.T) {
			c := qt.New(t)
			cmd := generate.NewGenerateCommand()
			cmd.SetArgs([]string{"--root-dir", annotationIndexDir(c, t.TempDir(), tc.keys), "--dialect", tc.dialect})
			stdout, _, err := executeGenerate(c, cmd)
			c.Assert(err, qt.IsNil)
			c.Assert(stdout, qt.Contains, tc.expect)
		})
	}
}
func TestRenderRejectsUndeclaredIndexColumn(t *testing.T) {
	c := qt.New(t)
	cmd := generate.NewGenerateCommand()
	cmd.SetArgs([]string{"--root-dir", annotationIndexDir(c, t.TempDir(), "missing"), "--dialect", "postgres"})
	stdout, _, err := executeGenerate(c, cmd)
	c.Assert(err, qt.ErrorMatches, "(?s).*missing.*does not declare.*")
	c.Assert(stdout, qt.Equals, "")
}
func annotationIndexDir(c *qt.C, dir, keys string) string {
	src := `package models
//ptah:schema:table name="users"
type User struct {
 //ptah:schema:field name="id" type="INTEGER" primary
 ID int
 //ptah:schema:field name="email" type="TEXT"
 Email string
 //ptah:schema:index name="by_email" fields="` + keys + `"
 _ int
}
`
	c.Assert(os.WriteFile(filepath.Join(dir, "models.go"), []byte(src), 0o600), qt.IsNil)
	return dir
}
