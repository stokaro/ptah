package sql_test

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/internal/exitcode"
	"ptah.run/internal/cli/sql"
	"ptah.run/internal/sqllint"
)

func execute(args ...string) (stdout, stderr string, err error) {
	cmd := sql.NewSQLCommand()
	var out, errOut bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&errOut)
	cmd.SetArgs(args)
	err = cmd.Execute()
	return out.String(), errOut.String(), err
}

func executeWithStdin(stdin string, args ...string) (stdout, stderr string, err error) {
	cmd := sql.NewSQLCommand()
	var out, errOut bytes.Buffer
	cmd.SetIn(bytes.NewBufferString(stdin))
	cmd.SetOut(&out)
	cmd.SetErr(&errOut)
	cmd.SetArgs(args)
	err = cmd.Execute()
	return out.String(), errOut.String(), err
}

func TestNewSQLCommand_Creation(t *testing.T) {
	c := qt.New(t)

	cmd := sql.NewSQLCommand()

	c.Assert(cmd, qt.IsNotNil)
	c.Assert(cmd.Use, qt.Equals, "sql")
	c.Assert(cmd.Short, qt.Contains, "SQL")
}

func TestSQLLint_FileTextOutput(t *testing.T) {
	c := qt.New(t)
	path := writeSQLFile(c, t.TempDir(), "schema.sql", "CREATE TABLE users (email TEXT NOT NULL);")

	stdout, stderr, err := execute("lint", "--dialect", "postgres", path)

	c.Assert(err, qt.IsNil)
	c.Assert(stderr, qt.Equals, "")
	c.Assert(stdout, qt.Contains, "warning design/no-primary-key")
	c.Assert(stdout, qt.Contains, "table \"users\" has no primary key")
}

func TestSQLLint_MultipleFiles(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	first := writeSQLFile(c, dir, "users.sql", "CREATE TABLE users (email TEXT NOT NULL);")
	second := writeSQLFile(c, dir, "accounts.sql", "CREATE TABLE accounts (name TEXT NOT NULL);")

	stdout, stderr, err := execute("lint", "--dialect", "postgres", first, second)

	c.Assert(err, qt.IsNil)
	c.Assert(stderr, qt.Equals, "")
	c.Assert(stdout, qt.Contains, "users.sql")
	c.Assert(stdout, qt.Contains, "accounts.sql")
	c.Assert(stdout, qt.Contains, "2 finding(s).")
}

func TestSQLLint_DisableRule(t *testing.T) {
	c := qt.New(t)
	path := writeSQLFile(c, t.TempDir(), "schema.sql", "CREATE TABLE users (email TEXT NOT NULL);")

	stdout, stderr, err := execute("lint", "--dialect", "postgres", "--disable", sqllint.RuleTableWithoutPrimaryKey, path)

	c.Assert(err, qt.IsNil)
	c.Assert(stderr, qt.Equals, "")
	c.Assert(stdout, qt.Contains, "No SQL lint findings.")
}

func TestSQLLint_JSONOutputForUnsupportedSQLExitsOne(t *testing.T) {
	c := qt.New(t)
	path := writeSQLFile(c, t.TempDir(), "query.sql", "SELECT 1;")

	stdout, stderr, err := execute("lint", "--dialect", "postgres", "--format", "json", path)

	c.Assert(err, qt.IsNotNil)
	c.Assert(exitcode.Code(err, 0), qt.Equals, 1)
	c.Assert(stderr, qt.Equals, "")
	var report struct {
		Failed   bool              `json:"failed"`
		Findings []sqllint.Finding `json:"findings"`
	}
	c.Assert(json.Unmarshal([]byte(stdout), &report), qt.IsNil)
	c.Assert(report.Failed, qt.IsTrue)
	c.Assert(report.Findings, qt.HasLen, 1)
	c.Assert(report.Findings[0].Rule, qt.Equals, sqllint.RuleUnsupportedStatement)
}

func TestSQLLint_StdinCleanSQL(t *testing.T) {
	c := qt.New(t)

	stdout, stderr, err := executeWithStdin(
		"CREATE TABLE users (id BIGINT PRIMARY KEY, email TEXT NOT NULL);",
		"lint",
		"--dialect",
		"postgres",
		"--stdin",
	)

	c.Assert(err, qt.IsNil)
	c.Assert(stderr, qt.Equals, "")
	c.Assert(stdout, qt.Contains, "No SQL lint findings.")
}

func TestSQLLint_CapabilityAwareRuleUsesVersion(t *testing.T) {
	c := qt.New(t)
	path := writeSQLFile(c, t.TempDir(), "index.sql", "CREATE INDEX CONCURRENTLY idx_users_email ON users (email);")

	stdout, _, err := execute("lint", "--dialect", "cockroachdb", "--server-version", "CockroachDB CCL v23.1.0", path)

	c.Assert(err, qt.IsNotNil)
	c.Assert(exitcode.Code(err, 0), qt.Equals, 1)
	c.Assert(stdout, qt.Contains, "error capability/missing")
	c.Assert(stdout, qt.Contains, "create_index_concurrently")
}

func TestSQLLint_UsageErrorsExitTwo(t *testing.T) {
	tests := []struct {
		name string
		args []string
	}{
		{name: "missing input", args: []string{"lint"}},
		{name: "stdin with file", args: []string{"lint", "--stdin", "schema.sql"}},
		{name: "version without dialect", args: []string{"lint", "--server-version", "16", "--stdin"}},
		{name: "bad format", args: []string{"lint", "--format", "sarif", "--stdin"}},
		{name: "bad dialect", args: []string{"lint", "--dialect", "db2", "--stdin"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			_, stderr, err := execute(tt.args...)

			c.Assert(err, qt.IsNotNil)
			c.Assert(exitcode.Code(err, 0), qt.Equals, 2)
			c.Assert(stderr, qt.Contains, "error:")
		})
	}
}

// TestSQLLint_VersionThatNamesNoServerExitsTwo is the defect of issue #916
// this command owned: `--version not-a-version` exited 0, linted against the
// dialect default, and printed that string back as the version it had used.
// docs/exit_codes.md reserves 2 for invalid input, and a version string that
// resolves to nothing is invalid input.
func TestSQLLint_VersionThatNamesNoServerExitsTwo(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		version string
	}{
		{name: "postgres word", dialect: "postgres", version: "not-a-version"},
		{name: "postgres sentence", dialect: "postgres", version: "definitely-not-a-version"},
		{name: "mysql word", dialect: "mysql", version: "latest"},
		{name: "mariadb banner without a version", dialect: "mariadb", version: "MariaDB something"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			path := writeSQLFile(c, t.TempDir(), "index.sql", concurrentIndexSQL)

			stdout, stderr, err := execute("lint", "--dialect", tt.dialect, "--server-version", tt.version, path)

			c.Assert(exitcode.Code(err, 0), qt.Equals, 2)
			c.Assert(stdout, qt.Equals, "")
			c.Assert(stderr, qt.Contains, "--server-version")
			c.Assert(stderr, qt.Contains, tt.version)
			c.Assert(stderr, qt.Contains, "10.11.6-MariaDB")
		})
	}
}

// TestSQLLint_JSONNeverReportsAVersionThatDidNotResolve is the machine-facing
// half. A report carrying "version": "definitely-not-a-version" beside an
// empty findings list is a record of a lint run against a version that never
// existed, and a consumer has no way to tell it from a real one.
func TestSQLLint_JSONNeverReportsAVersionThatDidNotResolve(t *testing.T) {
	c := qt.New(t)
	path := writeSQLFile(c, t.TempDir(), "index.sql", concurrentIndexSQL)

	stdout, stderr, err := execute(
		"lint", "--dialect", "postgres", "--server-version", "definitely-not-a-version", "--format", "json", path)

	c.Assert(exitcode.Code(err, 0), qt.Equals, 2)
	c.Assert(stderr, qt.Contains, "error: ")
	var report struct {
		Command string `json:"command"`
		Version string `json:"version"`
		Error   struct {
			Message string `json:"message"`
		} `json:"error"`
	}
	c.Assert(json.Unmarshal([]byte(stdout), &report), qt.IsNil)
	c.Assert(report.Command, qt.Equals, "sql lint")
	c.Assert(report.Version, qt.Equals, "")
	c.Assert(report.Error.Message, qt.Contains, "definitely-not-a-version")
}

// TestSQLLint_RecognizedVersionLintsCleanly pins what a resolved version says
// when the lint itself finds nothing. Silence belongs to the exact measured
// line alone: every other resolution planned with a preset the operator did not
// name, and a run that says nothing there reads as a run against the server
// they asked for.
//
// wantStderr is the WHOLE stream, so the silent row and the warning row are the
// same measurement read at two values: a warning that grew a second line, or
// one that stopped being printed, moves the row it belongs to.
func TestSQLLint_RecognizedVersionLintsCleanly(t *testing.T) {
	tests := []struct {
		name       string
		dialect    string
		version    string
		wantStderr string
	}{
		{
			name:       "exact measured line stays silent",
			dialect:    "postgres",
			version:    "17",
			wantStderr: "",
		},
		{
			name:    "a server newer than the ladder names the line it planned as",
			dialect: "postgres",
			version: "99.0",
			wantStderr: "warning: postgres 99.0 is newer than the newest measured release line 19.x;" +
				" capabilities were planned as 19.x\n",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			path := writeSQLFile(c, t.TempDir(), "index.sql", concurrentIndexSQL)

			stdout, stderr, err := execute("lint", "--dialect", tt.dialect, "--server-version", tt.version, path)

			c.Assert(err, qt.IsNil)
			c.Assert(stderr, qt.Equals, tt.wantStderr)
			c.Assert(stdout, qt.Contains, "No SQL lint findings.")
		})
	}
}

// TestSQLLint_JSONCarriesTheVersionNote gives the machine the same fact the
// stderr warning gives a person, rather than leaving JSON consumers with a
// version field they cannot qualify.
func TestSQLLint_JSONCarriesTheVersionNote(t *testing.T) {
	c := qt.New(t)
	path := writeSQLFile(c, t.TempDir(), "index.sql", concurrentIndexSQL)

	stdout, _, err := execute(
		"lint", "--dialect", "postgres", "--server-version", "99.0", "--format", "json", path)

	c.Assert(err, qt.IsNil)
	var report struct {
		Version     string `json:"version"`
		VersionNote string `json:"version_note"`
	}
	c.Assert(json.Unmarshal([]byte(stdout), &report), qt.IsNil)
	c.Assert(report.Version, qt.Equals, "99.0")
	c.Assert(report.VersionNote, qt.Contains, "planned as 19.x")
}

// TestSQLLint_VersionWithoutDialectStillReportsTheOlderError guards the
// pre-existing rule at the seam the new refusal was added to. Resolving the
// version before that rule ran would answer "invalid --server-version value" to
// someone whose actual mistake was omitting --dialect.
func TestSQLLint_VersionWithoutDialectStillReportsTheOlderError(t *testing.T) {
	c := qt.New(t)

	_, stderr, err := execute("lint", "--server-version", "not-a-version", "--stdin")

	c.Assert(exitcode.Code(err, 0), qt.Equals, 2)
	c.Assert(stderr, qt.Contains, "--server-version requires --dialect")
	c.Assert(stderr, qt.Not(qt.Contains), "invalid --server-version value")
}

// TestSQLLint_RefusesABannerFromAnotherServer is the sibling of the same
// refusal on `ptah schema render`.
//
// The defect is one contract with two spellings, so it is closed in
// internal/servertarget rather than at either command: a version naming a
// different product than --dialect resolved silently and the report attributed
// the findings to the dialect the operator asked for. Measured before the
// refusal existed, `--dialect mysql --version 10.11.6-MariaDB` linted against
// MariaDB capabilities at exit 1 and said nothing about it.
func TestSQLLint_RefusesABannerFromAnotherServer(t *testing.T) {
	c := qt.New(t)

	_, stderr, err := executeWithStdin(concurrentIndexSQL,
		"lint", "--dialect", "mysql", "--server-version", "10.11.6-MariaDB", "--stdin")

	c.Assert(exitcode.Code(err, 0), qt.Equals, 2)
	c.Assert(stderr, qt.Contains, "invalid --server-version: ")
	c.Assert(stderr, qt.Contains, `"10.11.6-MariaDB" names a mariadb server, but the target dialect is mysql`)
}

// TestSQLLint_AcceptsAMatchingBanner is the control for the test above: the
// same banner on the dialect it names still lints.
func TestSQLLint_AcceptsAMatchingBanner(t *testing.T) {
	c := qt.New(t)

	stdout, stderr, err := executeWithStdin(concurrentIndexSQL,
		"lint", "--dialect", "mariadb", "--server-version", "10.11.6-MariaDB", "--stdin")

	c.Assert(exitcode.Code(err, 0), qt.Equals, 1)
	c.Assert(stderr, qt.Not(qt.Contains), "invalid --version")
	c.Assert(stdout, qt.Contains, "capability/missing")
}

const concurrentIndexSQL = "CREATE INDEX CONCURRENTLY idx_users_email ON users (email);"

func writeSQLFile(c *qt.C, dir, name, statement string) string {
	path := filepath.Join(dir, name)
	c.Assert(os.WriteFile(path, []byte(statement), 0o600), qt.IsNil)
	return path
}

// A PostgreSQL routine that composes SQL at run time is reported where it does,
// which takes the command handing the linter the runtime that reads the body.
func TestSQLLint_ReadsAPostgreSQLRoutineBody(t *testing.T) {
	c := qt.New(t)

	stdout, _, err := executeWithStdin(
		"CREATE PROCEDURE p() AS $$\nBEGIN\n  EXECUTE 'TRUNCATE t';\nEND;\n$$ LANGUAGE plpgsql;",
		"lint", "--dialect", "postgres", "--stdin", "--format", "json",
	)

	c.Assert(exitcode.Code(err, 0), qt.Equals, 1)
	var report struct {
		Findings []sqllint.Finding `json:"findings"`
	}
	c.Assert(json.Unmarshal([]byte(stdout), &report), qt.IsNil)
	rules := make([]string, 0, len(report.Findings))
	for _, finding := range report.Findings {
		rules = append(rules, finding.Rule+":"+finding.Message)
	}
	c.Assert(rules, qt.DeepEquals, []string{
		"coverage/unsupported-statement:ptah sql lint does not model CREATE PROCEDURE statements yet",
		"coverage/dynamic-sql:procedure p builds SQL at run time with EXECUTE",
	})
}

// A byte order mark at the start of a file or of stdin is the encoding, as it
// is to the migrator, which removes it and runs the SQL after it. Without
// the removal the lexer reads the mark as an operator and reports correctness/syntax-error.
func TestSQLLint_ByteOrderMarkIsNotSQL(t *testing.T) {
	const body = "\xEF\xBB\xBFCREATE TABLE users (id BIGINT PRIMARY KEY, email TEXT NOT NULL);"
	t.Run("file", func(t *testing.T) {
		c := qt.New(t)
		path := writeSQLFile(c, t.TempDir(), "schema.sql", body)

		stdout, stderr, err := execute("lint", "--dialect", "postgres", path)

		c.Assert(err, qt.IsNil)
		c.Assert(stderr, qt.Equals, "")
		c.Assert(stdout, qt.Contains, "No SQL lint findings.")
	})
	t.Run("stdin", func(t *testing.T) {
		c := qt.New(t)

		stdout, stderr, err := executeWithStdin(body, "lint", "--dialect", "postgres", "--stdin")

		c.Assert(err, qt.IsNil)
		c.Assert(stderr, qt.Equals, "")
		c.Assert(stdout, qt.Contains, "No SQL lint findings.")
	})
}

// TestSQLLint_PolicySetsSeverityByName reads `.ptah-lint.yaml` from the
// working directory: a `rules:` key may be the rule's code, its Ptah name or
// its category, and a key naming the one rule beats a category.
func TestSQLLint_PolicySetsSeverityByName(t *testing.T) {
	rows := []struct {
		name   string
		policy string
		want   string
	}{
		{name: "the rule's name", policy: "rules:\n  design/no-primary-key:\n    severity: error\n", want: "error design/no-primary-key: "},
		{name: "the rule's category", policy: "rules:\n  design:\n    severity: error\n", want: "error design/no-primary-key: "},
		{name: "the category with a slash", policy: "rules:\n  design/:\n    severity: error\n", want: "error design/no-primary-key: "},
		{
			name:   "a code beats the category",
			policy: "rules:\n  design:\n    severity: error\n  design/no-primary-key:\n    severity: info\n",
			want:   "info design/no-primary-key: ",
		},
		{
			name:   "a name beats the category",
			policy: "rules:\n  design:\n    severity: info\n  design/no-primary-key:\n    severity: error\n",
			want:   "error design/no-primary-key: ",
		},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			dir := t.TempDir()
			t.Chdir(dir)
			c := qt.New(t)
			c.Assert(os.WriteFile(filepath.Join(dir, ".ptah-lint.yaml"), []byte(row.policy), 0o600), qt.IsNil)
			path := writeSQLFile(c, dir, "schema.sql", "CREATE TABLE users (email TEXT NOT NULL);")

			stdout, _, _ := execute("lint", "--dialect", "postgres", path)

			c.Assert(stdout, qt.Contains, row.want)
		})
	}
}

// TestSQLLint_DisableByName silences a rule by its Ptah name, and refuses a
// name the linter does not have with exit code 2.
// The schema declares the table a file with only the index names, from a file,
// from Go entities, or from a schema file with a variable.
func TestSQLLint_ReadsTheSuppliedSchema(t *testing.T) {
	tests := []struct {
		name       string
		sql        string
		args       []string
		wantStatus int
		wantOut    string
	}{
		{
			name: "a column the schema file does not declare", sql: "CREATE INDEX i ON users (emial);",
			args: []string{"--schema-file", "schema.sql"}, wantStatus: 1,
			wantOut: `(?s)<stdin>:1:1: error correctness/index-on-undeclared-column: i indexes emial on users.*`,
		},
		{
			name: "a column the schema file declares", sql: "CREATE INDEX i ON users (email);",
			args: []string{"--schema-file", "schema.sql"}, wantOut: "No SQL lint findings.\n",
		},
		{
			name: "a partition, whose columns its parent declares", sql: "CREATE INDEX i ON events_1 (at);",
			args: []string{"--schema-file", "schema.sql"}, wantOut: "No SQL lint findings.\n",
		},
		{
			name: "a column the entities do not declare", sql: "CREATE INDEX i ON posts (title);",
			args: []string{"--root-dir", "models"}, wantStatus: 1,
			wantOut: `(?s).*i indexes title on posts.*`,
		},
		{
			name: "a column an embedded struct declares", sql: "CREATE INDEX i ON posts (created_at);",
			args: []string{"--root-dir", "models"}, wantOut: "No SQL lint findings.\n",
		},
		{
			name: "a schema file with a variable", sql: "CREATE INDEX i ON notes (text);",
			args:       []string{"--schema-file", "schema.hcl", "--var", "column=body"},
			wantStatus: 1, wantOut: `(?s).*i indexes text on notes.*`,
		},
		{name: "no schema", sql: "CREATE INDEX i ON users (emial);", wantOut: "No SQL lint findings.\n"},
	}
	dir := t.TempDir()
	t.Chdir(dir)
	setup := qt.New(t)
	writeSQLFile(setup, dir, "schema.sql", `CREATE TABLE users (id int PRIMARY KEY, email text);
CREATE TABLE events (id int, at date) PARTITION BY RANGE (at);
CREATE TABLE events_1 PARTITION OF events FOR VALUES FROM ('2026-01-01') TO ('2027-01-01');`)
	writeSQLFile(setup, dir, "schema.hcl", `variable "column" {
  type = string
}
schema "public" {
}
table "notes" {
  schema = schema.public
  column "id" {
    type = int
  }
  column "body" {
    type    = text
    comment = var.column
  }
}`)
	setup.Assert(os.Mkdir("models", 0o755), qt.IsNil)
	writeSQLFile(setup, filepath.Join(dir, "models"), "models.go", `package models

type Times struct {
	//ptah:schema:field name="created_at" type="TIMESTAMP"
	CreatedAt string
}

//ptah:schema:table name="posts"
type Post struct {
	//ptah:schema:field name="id" type="INTEGER" primary="true"
	ID int
	//ptah:embedded mode="inline"
	Times
}`)
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			stdout, stderr, err := executeWithStdin(test.sql, append([]string{"lint", "--dialect", "postgres", "--stdin"}, test.args...)...)

			c.Assert(exitcode.Code(err, 0), qt.Equals, test.wantStatus, qt.Commentf("stdout=%s stderr=%s", stdout, stderr))
			c.Assert(stdout, qt.Matches, test.wantOut)
		})
	}
}

func TestSQLLint_ReadsTheSuppliedSchema_FailurePath(t *testing.T) {
	c := qt.New(t)
	t.Chdir(t.TempDir())

	stdout, stderr, err := executeWithStdin("SELECT 1;", "lint", "--dialect", "postgres", "--stdin", "--schema-file", "missing.sql")

	c.Assert(exitcode.Code(err, 1), qt.Equals, 2)
	c.Assert(stdout, qt.Equals, "")
	c.Assert(stderr, qt.Matches, `(?s)error: .*missing\.sql.*`)
}

func TestSQLLint_DisableByName(t *testing.T) {
	c := qt.New(t)
	path := writeSQLFile(c, t.TempDir(), "schema.sql", "CREATE TABLE users (email TEXT NOT NULL);")

	stdout, stderr, err := execute("lint", "--dialect", "postgres", "--disable", "design/no-primary-key", path)

	c.Assert(err, qt.IsNil)
	c.Assert(stderr, qt.Equals, "")
	c.Assert(stdout, qt.Contains, "No SQL lint findings.")
}

func TestSQLLint_DisableByName_FailurePath(t *testing.T) {
	c := qt.New(t)
	path := writeSQLFile(c, t.TempDir(), "schema.sql", "CREATE TABLE users (email TEXT NOT NULL);")

	stdout, stderr, err := execute("lint", "--dialect", "postgres", "--disable", "design/no-primary", path)

	c.Assert(exitcode.Code(err, 0), qt.Equals, 2)
	c.Assert(stdout, qt.Equals, "")
	c.Assert(stderr, qt.Contains, `--disable "design/no-primary" is not the name of a SQL lint rule`)
}

func TestSQLLintOracleUnitAndFollowingStatement(t *testing.T) {
	c := qt.New(t)
	out, _, _ := executeWithStdin(`CREATE OR REPLACE PROCEDURE p AS
 BEGIN NULL; NULL; END;
 /
 CREATE TABLE orders (id NUMBER);
 `, "lint", "--dialect", "oracledb", "--stdin")
	c.Assert(out, qt.Contains, "design/no-primary-key")
}
