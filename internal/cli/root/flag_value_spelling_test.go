package root_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/errorkind"
)

// fixedValueFlags is a command line for every native flag that takes one of a
// fixed set of words, with a word the flag accepts. None of the runs needs a
// server.
var fixedValueFlags = []struct {
	name  string
	args  []string
	flag  string
	value string
}{
	{"assist provider list", []string{"assist", "provider", "list"}, "format", "json"},
	{"assist sessions list", []string{"assist", "sessions", "list"}, "format", "json"},
	{"assist context", []string{"assist", "context", "question"}, "format", "json"},
	{"assist explain", []string{"assist", "explain", "question"}, "format", "jsonl"},
	{"db capabilities", []string{"db", "capabilities", "--db-url", "sqlite://t.db"}, "format", "json"},
	{"db verify", []string{"db", "verify", "--db-url", "sqlite://t.db", "--checks", "s.sql"}, "format", "json"},
	{"db vulnerabilities format", vulnerabilityScan, "format", "json"},
	{"db vulnerabilities fail-on", vulnerabilityScan, "fail-on", "none"},
	{"db vulnerabilities deployment", vulnerabilityScan, "deployment", "managed"},
	{"db vulnerabilities min-severity", vulnerabilityScan, "min-severity", "high"},
	{"db vulnerabilities fail-severity", vulnerabilityScan, "fail-severity", "high"},
	{"inference describe", []string{"inference", "describe", "--spec", "spec.yaml"}, "format", "json"},
	{"inference probe", []string{"inference", "probe", "--spec", "spec.yaml"}, "format", "json"},
	{"inference status", []string{"inference", "status", "--run-id", "r", "--spec", "spec.yaml", "--db-url", "postgres://h/d"}, "format", "json"},
	{"mcp allow-write", agentWorkspace, "allow-write", "tests"},
	{"mcp allow-delete", agentWorkspace, "allow-delete", "tests"},
	{"mcp database-class", slices.Concat(agentDatabase, []string{"--allow-database-inspect", "ask"}), "database-class", "production"},
	{"mcp allow-database-inspect", slices.Concat(agentDatabase, []string{"--database-class", "production"}), "allow-database-inspect", "ask"},
	{"migrations generate", []string{"migrations", "generate", "--schema-file", "s.sql"}, "format", "json"},
	{"migrations import", []string{"migrations", "import", "--source-dir", "flyway", "--from", "flyway", "--dry-run"}, "repeatables", "on-change"},
	{"migrations lint format", []string{"migrations", "lint"}, "format", "github-actions"},
	{"migrations lint fail-on", []string{"migrations", "lint"}, "fail-on", "any"},
	{"migrations plan", []string{"migrations", "plan", "--db-url", "sqlite://t.db", "--schema-file", "s.sql"}, "format", "json"},
	{"migrations show", []string{"migrations", "show", "--version", "1"}, "direction", "down"},
	{"migrations status", []string{"migrations", "status", "--db-url", "sqlite://t.db", "--migrations-dir", "migrations"}, "log-format", "json"},
	{"migrations test", []string{"migrations", "test", "--dir", "tests", "--db-url", "sqlite://:memory:"}, "format", "json"},
	{"migrations push", []string{"migrations", "push", "oci-layout://layout:v1"}, "format", "text"},
	{"migrations down", []string{"migrations", "down", "--db-url", "sqlite://t.db", "--migrations-dir", "migrations", "--target", "0", "--dry-run"}, "format", "json"},
	{"migrations drift", []string{"migrations", "drift", "--db-url", "sqlite://t.db", "--migrations-dir", "migrations", "--shadow-db", "sqlite://shadow.db"}, "format", "json"},
	{"migrations log", []string{"migrations", "log", "--db-url", "sqlite://t.db"}, "format", "json"},
	{"migrations pull", []string{"migrations", "pull", "oci-layout://absent:v1", "--output", "out"}, "format", "json"},
	{"migrations rollout plan", []string{"migrations", "rollout", "plan", "--definition", "absent.yaml"}, "format", "json"},
	{"migrations rollout resume", []string{"migrations", "rollout", "resume", "--definition", "absent.yaml", "--migrations-dir", "migrations"}, "format", "json"},
	{"migrations rollout run", []string{"migrations", "rollout", "run", "--definition", "absent.yaml", "--migrations-dir", "migrations"}, "format", "json"},
	{"migrations status format", []string{"migrations", "status", "--db-url", "sqlite://t.db", "--migrations-dir", "migrations"}, "format", "json"},
	{"migrations up", []string{"migrations", "up", "--db-url", "sqlite://t.db", "--migrations-dir", "migrations", "--dry-run"}, "format", "json"},
	{"providers check", []string{"providers", "check", "ydb"}, "format", "json"},
	{"providers install", []string{"providers", "install", "nosuch"}, "format", "json"},
	{"providers list", []string{"providers", "list"}, "format", "json"},
	{"schema apply", []string{"schema", "apply", "--db-url", "sqlite://t.db", "--schema-file", "s.sql", "--dry-run"}, "format", "json"},
	{"schema plan", []string{"schema", "plan", "--db-url", "sqlite://t.db", "--schema-file", "s.sql", "--dry-run"}, "format", "json"},
	{"schema pull format", []string{"schema", "pull", "oci-layout://absent:v1", "--output", "out"}, "format", "json"},
	{"oci referrers format", []string{"oci", "referrers", "oci-layout://absent:v1"}, "format", "json"},
	{"oci referrers type", []string{"oci", "referrers", "oci-layout://absent:v1"}, "type", "lint"},
	{"oci tags", []string{"oci", "tags", "oci-layout://absent:v1"}, "format", "json"},
	{"project inspect", []string{"project", "inspect"}, "format", "json"},
	{"project adopt", []string{"project", "adopt"}, "format", "json"},
	{"schema annotations", []string{"schema", "annotations"}, "format", "json-schema"},
	{"schema diff", []string{"schema", "diff", "--from", "s.sql", "--to", "s.sql", "--dev-url", "sqlite://:memory:"}, "format", "json"},
	{"schema drift format", []string{"schema", "drift", "--db-url", "sqlite://t.db", "--schema-file", "s.sql"}, "format", "json"},
	{"schema drift severity", []string{"schema", "drift", "--db-url", "sqlite://t.db", "--schema-file", "s.sql"}, "severity", "destructive"},
	{"schema export from", []string{"schema", "export", "--to", "markdown", "--schema-file", "s.sql"}, "from", "sql"},
	{"schema export to", []string{"schema", "export", "--from", "sql", "--schema-file", "s.sql"}, "to", "markdown"},
	{"schema export proto-comments", protobufExport, "proto-comments", "all"},
	{"schema export proto-on-field-removal", protobufExport, "proto-on-field-removal", "reserve"},
	{"schema export proto-on-incompatible-change", protobufExport, "proto-on-incompatible-change", "renumber"},
	{"schema export proto-on-name-reuse", protobufExport, "proto-on-name-reuse", "release"},
	{"schema export proto-on-type-move", protobufExport, "proto-on-type-move", "relocate"},
	{"schema export proto-split", protobufExport, "proto-split", "none"},
	{"schema export proto-type-removal", protobufExport, "proto-type-removal", "drop"},
	{"schema inspect format", []string{"schema", "inspect", "--db-url", "sqlite://t.db"}, "format", "json"},
	{"schema inspect split", []string{"schema", "inspect", "--db-url", "sqlite://t.db", "--output", "out"}, "split", "schema"},
	{"schema lineage", []string{"schema", "lineage", "--schema-file", "s.sql", "--dialect", "sqlite"}, "format", "json"},
	{"schema pull", []string{"schema", "pull", "https://127.0.0.1:9/x", "--output", "p.sql", "--path", "p.sql", "--expect-download-digest", "x"}, "archive-format", "file"},
	{"schema security format", []string{"schema", "security", "--db-url", "sqlite://t.db"}, "format", "json"},
	{"schema security fail-on", []string{"schema", "security", "--db-url", "sqlite://t.db"}, "fail-on", "any"},
	{"schema test", []string{"schema", "test", "--dir", "tests", "--schema-file", "s.sql", "--db-url", "sqlite://:memory:"}, "format", "json"},
	{"schema test profile-require", []string{"schema", "test", "--dir", "tests", "--schema-file", "s.sql", "--db-url", "sqlite://:memory:", "--profile"}, "profile-require", "locks"},
	{"sql lint", []string{"sql", "lint", "s.sql"}, "format", "json"},
	{"viz format", []string{"viz", "--schema-file", "s.sql"}, "format", "dot"},
	{"viz theme", []string{"viz", "--schema-file", "s.sql"}, "theme", "dark"},
}

var (
	vulnerabilityScan = []string{"db", "vulnerabilities", "--db-url", "sqlite://t.db", "--advisory-source", "bundled"}
	agentWorkspace    = []string{"mcp", "--workspace", ".", "--dialect", "sqlite", "--migrations-dir", "migrations"}
	// The class these runs name is one the flag cannot grant, so no server
	// starts.
	agentDatabase  = []string{"mcp", "--database-url", "sqlite://t.db", "--database-name", "main"}
	protobufExport = []string{"schema", "export", "--to", "protobuf", "--from", "sql", "--schema-file", "s.sql", "--proto-package", "a.v1", "--output", "o.proto"}
)

// inFixtureProject runs the rest of the test in a directory that holds what the
// command lines above name.
func inFixtureProject(c *qt.C) {
	c.Helper()
	dir := c.TempDir()
	for name, text := range map[string]string{
		"s.sql":                            "CREATE TABLE users (id INTEGER PRIMARY KEY);\n",
		"spec.yaml":                        "version: 1\n",
		"flyway/V1__a.sql":                 "CREATE TABLE a (id INTEGER);\n",
		"flyway/R__b.sql":                  "SELECT 1;\n",
		"migrations/0000000001_a.up.sql":   "CREATE TABLE users (id INTEGER PRIMARY KEY);\n",
		"migrations/0000000001_a.down.sql": "DROP TABLE users;\n",
	} {
		path := filepath.Join(dir, filepath.FromSlash(name))
		c.Assert(os.MkdirAll(filepath.Dir(path), 0o700), qt.IsNil)
		c.Assert(os.WriteFile(path, []byte(text), 0o600), qt.IsNil)
	}
	c.Assert(os.Mkdir(filepath.Join(dir, "tests"), 0o700), qt.IsNil)
	for _, home := range []string{"HOME", "USERPROFILE"} {
		c.Setenv(home, dir)
	}
	c.Chdir(dir)
}

// A value that one command reads in any letter case is read the same way by
// every other one. The two runs differ only in the spelling, so whatever the
// command then does or refuses has to be the same.
func TestFixedValueFlags_IgnoreLetterCaseAndSpace(t *testing.T) {
	for _, test := range fixedValueFlags {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			inFixtureProject(c)
			spelled := " " + strings.ToUpper(test.value) + " "

			_, listed := runNativeRoot(c, slices.Concat(test.args, []string{"--" + test.flag, test.value})...)
			c.Assert(os.RemoveAll("out"), qt.IsNil)
			c.Assert(os.RemoveAll("t.db"), qt.IsNil)
			_, other := runNativeRoot(c, slices.Concat(test.args, []string{"--" + test.flag, spelled})...)

			c.Assert(errorText(other), qt.Equals, errorText(listed))
			c.Assert(errorText(listed), qt.Not(qt.Contains), "invalid --"+test.flag+" value")
		})
	}
}

// A refusal names the flag, the value as it was written and every accepted
// word, whichever command gives it.
func TestFixedValueFlags_RefusalNamesFlagValueAndAcceptedWords(t *testing.T) {
	for _, test := range fixedValueFlags {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			inFixtureProject(c)

			_, err := runNativeRoot(c, slices.Concat(test.args, []string{"--" + test.flag, "bogus"})...)

			c.Assert(err, qt.ErrorMatches, `invalid --`+test.flag+` value "bogus": expected (.* )?`+test.value+`(,? .*)?`)
		})
	}
}

// The part of the tree that reads a format before or after the command does
// follows the same rule, so the spelling does not decide which stream carries
// the run or whether a failed run prints its document.
func TestJSONFormats_IgnoreLetterCaseOutsideTheCommand(t *testing.T) {
	t.Run("a JSON log goes to standard output", func(t *testing.T) {
		c := qt.New(t)
		inFixtureProject(c)

		stdout, stderr, code := runRoot(c, "migrations", "status", "--db-url", "sqlite://t.db",
			"--migrations-dir", "migrations", "--log-format", "JSON")

		c.Assert(code, qt.Equals, 0)
		c.Assert(stdout, qt.Contains, `"level":"INFO"`)
		c.Assert(stderr, qt.Equals, "")
	})

	t.Run("a failed run prints its document", func(t *testing.T) {
		c := qt.New(t)
		inFixtureProject(c)

		stdout, _, code := runRoot(c, "sql", "lint", "--format", "JSON", "--dialect", "postgres", "absent.sql")

		c.Assert(code, qt.Equals, 2)
		var failure errorkind.Failure
		c.Assert(json.Unmarshal([]byte(stdout), &failure), qt.IsNil, qt.Commentf("%s", stdout))
		c.Assert(failure.Command, qt.Equals, "sql lint")
	})
}
