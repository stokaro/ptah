package schema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/internal/exitcode"
)

// `schema validate` exists so a pre-commit hook can use the status alone. The
// exit code therefore carries three distinct answers, and these tests hold each
// one apart from the others (stokaro/ptah#1711).

// validateExitCode runs the verb and returns its output and process exit code,
// resolving an ordinary error to the usage code the root command would use.
func validateExitCode(c *qt.C, args ...string) (string, int) {
	c.Helper()
	out, err := runSchema("", append([]string{"validate"}, args...)...)
	if err == nil {
		return out, 0
	}
	return out, exitcode.Code(err, 2)
}

func TestSchemaValidateCleanSchemaExitsZeroAndPrintsNothing(t *testing.T) {
	c := qt.New(t)
	path := writeSchemaSQLFile(c, t.TempDir(), "schema.sql",
		"CREATE TABLE orders (id INTEGER PRIMARY KEY, total INTEGER);\nCREATE INDEX i ON orders (total);\n")

	out, code := validateExitCode(c, "--schema-file", path, "--dialect", "postgres")

	c.Assert(code, qt.Equals, 0)
	c.Assert(out, qt.Equals, "")
}

func TestSchemaValidateReportsEveryProblemAndExitsOne(t *testing.T) {
	c := qt.New(t)
	path := writeSchemaSQLFile(c, t.TempDir(), "schema.sql",
		"CREATE TABLE orders (id INTEGER PRIMARY KEY, total INTEGER);\n"+
			"CREATE INDEX a ON orders (missing_one);\n"+
			"CREATE INDEX b ON orders (missing_two);\n")

	out, code := validateExitCode(c, "--schema-file", path, "--dialect", "postgres")

	c.Assert(code, qt.Equals, 1)
	c.Assert(out, qt.Contains, `index "a": names column "missing_one"`)
	c.Assert(out, qt.Contains, `index "b": names column "missing_two"`)
	c.Assert(out, qt.Contains, "2 structural problems")
}

// TestSchemaValidateSeparatesProblemsFromUsageErrors is the point of the exit
// codes: a caller that cannot tell "the schema is wrong" from "you passed a bad
// flag" cannot use the status alone.
func TestSchemaValidateSeparatesProblemsFromUsageErrors(t *testing.T) {
	c := qt.New(t)
	path := writeSchemaSQLFile(c, t.TempDir(), "schema.sql",
		"CREATE TABLE orders (id INTEGER PRIMARY KEY);\nCREATE INDEX a ON orders (missing);\n")

	_, problems := validateExitCode(c, "--schema-file", path, "--dialect", "postgres")
	_, noDialect := validateExitCode(c, "--schema-file", path)
	_, noSource := validateExitCode(c, "--dialect", "postgres")

	c.Assert(problems, qt.Equals, 1)
	c.Assert(noDialect, qt.Equals, 2)
	c.Assert(noSource, qt.Equals, 2)
}

// TestSchemaValidateReportsPerDialect holds the reason --dialect is repeatable:
// each target gets its own answer, under its own name.
func TestSchemaValidateReportsPerDialect(t *testing.T) {
	c := qt.New(t)
	path := writeSchemaSQLFile(c, t.TempDir(), "schema.sql",
		"CREATE TABLE orders (id INTEGER PRIMARY KEY);\nCREATE INDEX a ON orders (missing);\n")

	out, code := validateExitCode(c, "--schema-file", path, "--dialect", "postgres", "--dialect", "mysql")

	c.Assert(code, qt.Equals, 1)
	c.Assert(out, qt.Contains, "postgres: index")
	c.Assert(out, qt.Contains, "mysql: index")
	c.Assert(out, qt.Contains, "2 structural problems")
}

// TestSchemaValidateSingleProblemReadsAsOne guards the summary's grammar: a
// count rendered straight into "%d structural problems" says "1 problems".
func TestSchemaValidateSingleProblemReadsAsOne(t *testing.T) {
	c := qt.New(t)
	path := writeSchemaSQLFile(c, t.TempDir(), "schema.sql",
		"CREATE TABLE orders (id INTEGER PRIMARY KEY);\nCREATE INDEX a ON orders (missing);\n")

	out, _ := validateExitCode(c, "--schema-file", path, "--dialect", "postgres")

	c.Assert(out, qt.Contains, "1 structural problem\n")
	c.Assert(out, qt.Not(qt.Contains), "1 structural problems")
}

func TestSchemaValidateReportsAnUnreadableSourceRatherThanPassing(t *testing.T) {
	for _, args := range [][]string{{"--schema-file", "missing.sql"}, {"--root-dir", "missing"}, {"--schema-file", "oci://127.0.0.1:1/x:y", "--plain-http"}} {
		t.Run(args[1], func(t *testing.T) {
			c := qt.New(t)
			out, code := validateExitCode(c, append(args, "--dialect", "postgres", "--dialect", "mysql")...)
			c.Assert(code, qt.Equals, 2)
			c.Assert(out, qt.Not(qt.Contains), "structural problem")
		})
	}
}

func TestSchemaValidateCountsParseFailure(t *testing.T) {
	c := qt.New(t)
	path := writeSchemaSQLFile(c, t.TempDir(), "broken.sql", "CREATE TABLE ;")
	out, code := validateExitCode(c, "--schema-file", path, "--dialect", "postgres")
	c.Assert(code, qt.Equals, 1)
	c.Assert(out, qt.Contains, "postgres: source:")
}

// TestSchemaValidateAcceptsAFunctionalIndex is the fixture the package-level
// expression test could not stand in for. A declaration that fills Parts fills
// Fields from the same loop, and for an expression key it puts the whole
// expression in Fields: `CREATE INDEX i ON orders (lower(total))` parses to
// Fields ["lower(total)"] and one Part carrying the same string as Expr.
// Reading both spellings reported a valid functional index as a column no
// table declares.
func TestSchemaValidateAcceptsAFunctionalIndex(t *testing.T) {
	c := qt.New(t)
	path := writeSchemaSQLFile(c, t.TempDir(), "schema.sql",
		"CREATE TABLE orders (id INTEGER PRIMARY KEY, total INTEGER);\n"+
			"CREATE INDEX i_expr ON orders (lower(total));\n")

	out, code := validateExitCode(c, "--schema-file", path, "--dialect", "postgres")

	c.Assert(code, qt.Equals, 0)
	c.Assert(out, qt.Equals, "")
}

// TestSchemaValidateStillCatchesAPlainMissingColumn is the paired control: an
// index with no expression keys carries its columns in Fields, and preferring
// Parts must not stop that path being checked.
func TestSchemaValidateStillCatchesAPlainMissingColumn(t *testing.T) {
	c := qt.New(t)
	path := writeSchemaSQLFile(c, t.TempDir(), "schema.sql",
		"CREATE TABLE orders (id INTEGER PRIMARY KEY, total INTEGER);\n"+
			"CREATE INDEX i_plain ON orders (missing);\n")

	out, code := validateExitCode(c, "--schema-file", path, "--dialect", "postgres")

	c.Assert(code, qt.Equals, 1)
	c.Assert(out, qt.Contains, `names column "missing"`)
}

// TestSchemaValidateAcceptsAPinnedServerVersion holds the flag's normal path:
// --dialect selects a capability preset and --server-version refines it, the
// same contract the other offline verbs carry.
func TestSchemaValidateAcceptsAPinnedServerVersion(t *testing.T) {
	c := qt.New(t)
	path := writeSchemaSQLFile(c, t.TempDir(), "schema.sql",
		"CREATE TABLE orders (id INTEGER PRIMARY KEY, total INTEGER);\nCREATE INDEX i ON orders (total);\n")

	out, code := validateExitCode(c, "--schema-file", path, "--dialect", "postgres", "--server-version", "16.2")

	c.Assert(code, qt.Equals, 0)
	c.Assert(out, qt.Equals, "")
}

// TestSchemaValidateRefusesAVersionThatNamesNoServer is why the pin goes
// through the resolver: answering an unreadable version with the dialect
// default would report a clean schema against a server nobody asked about.
func TestSchemaValidateRefusesAVersionThatNamesNoServer(t *testing.T) {
	c := qt.New(t)
	path := writeSchemaSQLFile(c, t.TempDir(), "schema.sql",
		"CREATE TABLE orders (id INTEGER PRIMARY KEY);\n")

	out, code := validateExitCode(c, "--schema-file", path, "--dialect", "postgres", "--server-version", "not-a-version")

	c.Assert(code, qt.Equals, 2)
	c.Assert(out, qt.Contains, "--server-version")
}

// TestSchemaValidateRefusesAPinAcrossSeveralTargets holds the other half of the
// contract: one server version cannot describe two dialects, so pinning while
// naming several is a usage error rather than a version silently applied to
// whichever target happened to be first.
func TestSchemaValidateRefusesAPinAcrossSeveralTargets(t *testing.T) {
	c := qt.New(t)
	path := writeSchemaSQLFile(c, t.TempDir(), "schema.sql",
		"CREATE TABLE orders (id INTEGER PRIMARY KEY);\n")

	out, code := validateExitCode(c,
		"--schema-file", path, "--dialect", "postgres", "--dialect", "mysql", "--server-version", "16.2")

	c.Assert(code, qt.Equals, 2)
	c.Assert(out, qt.Contains, "one server version cannot describe all of them")
}

// TestSchemaValidateReadsPortableTypesForSQLServer is the native half of the
// type-name policy: Ptah's own `schema validate` reads a SQL schema file in
// portable names, as every native verb does, so a boolean is the BIT it
// writes and the file validates. The compatibility surface reads the same
// file in SQL Server's own types and refuses it (stokaro/ptah#7502).
func TestSchemaValidateReadsPortableTypesForSQLServer(t *testing.T) {
	c := qt.New(t)
	path := writeSchemaSQLFile(c, t.TempDir(), "schema.sql", "CREATE TABLE t (id int NOT NULL PRIMARY KEY, flag boolean NULL);\n")

	out, code := validateExitCode(c, "--schema-file", path, "--dialect", "sqlserver")

	c.Assert(code, qt.Equals, 0)
	c.Assert(out, qt.Equals, "")
}

func TestSchemaValidateRefusesUnknownTargets(t *testing.T) {
	for _, test := range []struct {
		name string
		args []string
	}{
		{"alone", []string{"--dialect", "mysqll"}},
		{"mixed", []string{"--dialect", "postgres", "--dialect", "mysqll"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			out, err := runSchema("", append([]string{"validate"}, test.args...)...)
			c.Assert(exitcode.Code(err, 2), qt.Equals, 2)
			c.Assert(err, qt.ErrorMatches, `(?s).*invalid --dialect value "mysqll".*`, qt.Commentf("%s", out))
		})
	}
}

func TestSchemaValidateNoSkippedMySQLDefiner(t *testing.T) {
	c := qt.New(t)
	file := writeSchemaSQLFile(c, t.TempDir(), "schema.sql", "CREATE TABLE t(n int); CREATE DEFINER='app'@'%' VIEW v AS SELECT n FROM t; CREATE DEFINER='app'@'%' PROCEDURE p() SELECT 1; CREATE DEFINER='app'@'%' TRIGGER tr BEFORE INSERT ON t FOR EACH ROW SET NEW.n = 1;")
	out, code := validateExitCode(c, "--schema-file", file, "--dialect", "mysql", "--no-skipped")
	c.Assert(code, qt.Equals, 1, qt.Commentf("%s", out))
	c.Assert(out, qt.Contains, "app@%")
	c.Assert(out, qt.Contains, "routine")
	c.Assert(out, qt.Contains, "view")
	c.Assert(out, qt.Contains, "trigger")
}

func TestSchemaValidateWarnsWhenSetNullCanFailAtWrite(t *testing.T) {
	for _, dialect := range []string{"postgres", "sqlite"} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			path := writeSchemaSQLFile(c, t.TempDir(), "schema.sql", "CREATE TABLE p (k INTEGER PRIMARY KEY); CREATE TABLE c (k INTEGER NOT NULL REFERENCES p(k) ON DELETE SET NULL);")
			out, code := validateExitCode(c, "--schema-file", path, "--dialect", dialect)
			c.Assert(code, qt.Equals, 0)
			c.Assert(out, qt.Contains, "SET NULL")
			c.Assert(out, qt.Contains, "NOT NULL")
		})
	}
}
