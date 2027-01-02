//go:build integration

package providercli_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/query"
	"ptah.run/core/sqlutil"
	"ptah.run/internal/providerconfig"
	"ptah.run/internal/providerhost"
	"ptah.run/internal/sqlident"
)

// sqlLexicalSpec builds the fixture command whose engine reads its SQL
// documents with the shared grammar, from the SDK version the host pins:
// lexical "postgres" states a PostgreSQL-family engine's lexical rules in its
// query dialect, "clickhouse" a ClickHouse-family engine's with heredoc dollar
// tags, "dollar-parameters" the PostgreSQL family's with $1 parameters,
// "backslash-names" an engine fixture-backslash-names whose backtick-quoted
// names read a backslash escape, "literal-names" an engine
// fixture-literal-names whose backtick-quoted names read a backslash as
// itself, "mysql-text", "clickhouse-text" and "oracle-text" every rule of the
// built-in dialect, "mysql-base" the MySQL rules without query.lexical-text, and
// "none" states none.
func sqlLexicalSpec(c *qt.C, lexical string) providerhost.Spec {
	c.Helper()
	return fixtureSpec(c, "sql-lexical", "FIXTURE_LEXICAL="+lexical)
}

// lexicalSchema is a SQL schema whose first comment holds a comment and a
// semicolon after it: one comment to a PostgreSQL-family engine, and a
// comment that ends at the first */ by the SQL standard's rules.
const lexicalSchema = "/* a /* nested */ comment; with a semicolon */\nCREATE TABLE notes (id INTEGER NOT NULL, note TEXT);\n"

// TestNativeCLIReadsAProviderEnginesTextByItsLexicalRules plans and applies a
// SQL schema with a nested block comment for an engine whose provider states
// a PostgreSQL-family engine's lexical rules: the shared grammar reads the
// comment whole, and the table the schema declares is created and read back.
func TestNativeCLIReadsAProviderEnginesTextByItsLexicalRules(t *testing.T) {
	c := qt.New(t)
	f := newProviderCLI(c, sqlLexicalSpec(c, "postgres"))
	dir := filepath.Dir(f.schemaPath)
	writeSQLSchema(c, dir, map[string]string{"schema.sql": lexicalSchema})

	planned := f.success(c, "plan", "--schema-file", filepath.Join(dir, "schema.sql"), "--output", f.planPath, "--format=json")
	applied := f.success(c, "apply", "--plan", f.planPath, "--tx-mode", "none", "--auto-approve", "--format=json")

	c.Assert(planned, qt.Contains, `"outcome": "changes"`)
	c.Assert(applied, qt.Contains, `"outcome": "applied"`)
	c.Assert(f.success(c, "inspect", "--format", "json"), qt.Contains, `"Name": "notes"`)
}

// TestNativeCLIReadsAProviderEnginesTextByTheStandard_FailurePath plans the
// same schema for an engine whose provider states no lexical rules: the
// comment ends at the first */, the text after it is read as a statement and
// refused, and nothing is planned.
func TestNativeCLIReadsAProviderEnginesTextByTheStandard_FailurePath(t *testing.T) {
	c := qt.New(t)
	f := newProviderCLI(c, sqlLexicalSpec(c, "none"))
	dir := filepath.Dir(f.schemaPath)
	writeSQLSchema(c, dir, map[string]string{"schema.sql": lexicalSchema})

	_, diagnostics, code := f.run(c, c.Context(), "plan", "--schema-file", filepath.Join(dir, "schema.sql"), "--output", f.planPath, "--format=json")

	c.Assert(code, qt.Equals, 2)
	c.Assert(diagnostics, qt.Contains, "schema.sql:1:26: expected ON after COMMENT")
	_, err := os.Stat(f.planPath)
	c.Assert(os.IsNotExist(err), qt.IsTrue)
}

// TestProviderHostSplitsByTheDollarRulesAProviderStates starts the host with
// a fixture engine that states a dollar rule and splits text for the engine
// through the shared lexer. A heredoc tag may begin with a digit, so the
// semicolon inside $1abc$...$1abc$ splits nothing; a $1 parameter ends with
// its digits, so a dollar quote opens right after it and holds the semicolon.
// The PostgreSQL family's rules, the rows without a dollar rule, split both
// texts at that semicolon. Without query.lexical-dollars listed by the host,
// the provider leaves both rules out and the first two rows split as the last
// two.
func TestProviderHostSplitsByTheDollarRulesAProviderStates(t *testing.T) {
	const heredoc, parameter = "SELECT $1abc$x; y$1abc$;\nSELECT 2;\n", "SELECT $1$b$;$b$;\nSELECT 2;\n"
	for _, test := range []struct {
		name    string
		lexical string
		text    string
		want    []string
	}{
		{name: "heredoc dollar tags", lexical: "clickhouse", text: heredoc, want: []string{"SELECT $1abc$x; y$1abc$", "SELECT 2"}},
		{name: "dollar parameters", lexical: "dollar-parameters", text: parameter, want: []string{"SELECT $1$b$;$b$", "SELECT 2"}},
		{name: "a heredoc by the PostgreSQL family's rules", lexical: "postgres", text: heredoc, want: []string{"SELECT $1abc$x", "y$1abc$", "SELECT 2"}},
		{name: "a parameter by the PostgreSQL family's rules", lexical: "postgres", text: parameter, want: []string{"SELECT $1$b$", "$b$;\nSELECT 2;"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			host, err := providerhost.Start(c.Context(), sqlLexicalSpec(c, test.lexical))
			c.Assert(err, qt.IsNil)
			c.Cleanup(host.Close)

			c.Assert(sqlutil.SplitStatementsWithCommentsForDialect(test.text, "fixture"), qt.DeepEquals, test.want)
		})
	}
}

// TestProviderHostQuotesAndSplitsNamesByTheIdentifierEscapesAProviderStates
// starts the host with a fixture engine whose names are quoted with
// backticks, and writes and reads a name holding a backslash and a backtick
// for it. Where the provider states that a backslash escapes the next
// character inside a quoted name, as ClickHouse reads one, the host doubles
// the backslash in the name it writes, through internal/sqlident and the query
// builder alike, and the shared lexer reads the backtick after a backslash as
// part of the name, so the semicolon inside `a\`;b` splits nothing. Where it
// does not, as MySQL reads a name, the backslash is written once and the
// backtick after it ends the name. Without query.lexical-identifier-escapes
// listed by the host, the provider leaves the rule out and the first row
// writes and splits as the second.
func TestProviderHostQuotesAndSplitsNamesByTheIdentifierEscapesAProviderStates(t *testing.T) {
	const name, text = "a\\b`c", "SELECT `a\\`;b`;\nSELECT 2;\n"
	for _, test := range []struct {
		name       string
		lexical    string
		engine     string
		wantQuoted string
		wantSplit  []string
	}{
		{name: "identifier backslash escapes", lexical: "backslash-names", engine: "fixture-backslash-names",
			wantQuoted: "`a\\\\b``c`", wantSplit: []string{"SELECT `a\\`;b`", "SELECT 2"}},
		{name: "a backslash as a character", lexical: "literal-names", engine: "fixture-literal-names",
			wantQuoted: "`a\\b``c`", wantSplit: []string{"SELECT `a\\`", "b`;\nSELECT 2;"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			host, err := providerhost.Start(c.Context(), sqlLexicalSpec(c, test.lexical))
			c.Assert(err, qt.IsNil)
			c.Cleanup(host.Close)

			rendered, _, err := query.RenderSelect(query.Select(name).From("t").Build(), test.engine)
			c.Assert(err, qt.IsNil)
			c.Assert(sqlident.Quote(test.engine, name), qt.Equals, test.wantQuoted)
			c.Assert(rendered, qt.Equals, "SELECT "+test.wantQuoted+" FROM `t`")
			c.Assert(sqlutil.SplitStatementsWithCommentsForDialect(text, test.engine), qt.DeepEquals, test.wantSplit)
		})
	}
}

// lexicalEngineCLI runs commands against the sql-lexical fixture under an engine
// of its own name, fixture- and the value of FIXTURE_LEXICAL. A process keeps the
// rules of an engine's name, so two variants in one test binary need two names.
func lexicalEngineCLI(c *qt.C, lexical string) (f providerCLI, engine string) {
	c.Helper()
	engine = "fixture-" + lexical
	f = newProviderCLI(c, sqlLexicalSpec(c, lexical))
	manifest, err := json.Marshal(providerconfig.Configuration{FormatVersion: providerconfig.FormatVersion,
		Providers: []providerconfig.Installation{{Spec: sqlLexicalSpec(c, lexical), Engines: []providerconfig.Engine{{ID: engine}}}}})
	c.Assert(err, qt.IsNil)
	c.Assert(os.WriteFile(f.manifestPath, manifest, 0o600), qt.IsNil)
	return f, engine
}

// renderedSchema runs `schema render` over a SQL file of text for the engine of
// a sql-lexical variant.
func renderedSchema(c *qt.C, lexical, text string) (stdout, stderr string, exitCode int) {
	c.Helper()
	f, engine := lexicalEngineCLI(c, lexical)
	path := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(path, []byte(text), 0o600), qt.IsNil)
	return executeProviderCLI(c.Context(), []string{"schema", "render", "--provider-config", f.manifestPath, "--dialect", engine, "--schema-file", path})
}

// textRuleSchemas are SQL files that an engine reads by the rules of
// query.lexical-text: the variant of the fixture that states every rule of a
// built-in dialect, the table each file creates, and the variant that states
// the rules of the earlier minors alone.
var textRuleSchemas = []struct{ name, lexical, earlier, text, table string }{
	{"a name that begins with a digit", "mysql-text", "mysql-base", "CREATE TABLE 1other (id INTEGER);\n", `"1other"`},
	{"names that begin with dollar signs", "mysql-text", "mysql-base", "CREATE TABLE $$a (id INTEGER); CREATE TABLE $$b (id INTEGER);\n", `"$$b"`},
	{"a name that holds U+00A0", "mysql-text", "mysql-base", "CREATE TABLE a\u00a0b (id INTEGER);\n", "\"a\u00a0b\""},
	{"a comment that # opens", "mysql-text", "mysql-base", "# it's a comment\nCREATE TABLE notes (id INTEGER);\n", `"notes"`},
	{"a comment that // opens", "clickhouse-text", "backslash-names", "// it's a comment\nCREATE TABLE notes (id INTEGER);\n", `"notes"`},
	{"white space that Unicode does not list", "clickhouse-text", "backslash-names", "CREATE TABLE\u200bnotes (id INTEGER);\n", `"notes"`},
}

// TestNativeCLIReadsAProviderEnginesTextByItsTextRules renders SQL schema files
// that a built-in dialect of the engine's family reads, for an engine whose
// provider states the same rules.
func TestNativeCLIReadsAProviderEnginesTextByItsTextRules(t *testing.T) {
	for _, test := range textRuleSchemas {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			rendered, diagnostics, code := renderedSchema(c, test.lexical, test.text)
			c.Assert(code, qt.Equals, 0, qt.Commentf("%s", diagnostics))
			c.Assert(rendered, qt.Contains, "CREATE TABLE "+test.table+` ("id" INTEGER`)
		})
	}
}

// TestNativeCLIReadsAProviderEnginesTextByItsTextRules_FailurePath renders the
// same files for an engine whose provider states the rules of the earlier
// minors alone. Each is refused, so the rules are what reads them above.
func TestNativeCLIReadsAProviderEnginesTextByItsTextRules_FailurePath(t *testing.T) {
	for _, test := range textRuleSchemas {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			_, diagnostics, code := renderedSchema(c, test.earlier, test.text)
			c.Assert(code, qt.Equals, 2)
			c.Assert(diagnostics, qt.Contains, "error parsing schema file: read SQL schema file")
		})
	}
}

// TestNativeCLIReadsALineCommentToTheLineFeed renders a file whose first comment
// holds a carriage return. An engine that states that a line feed alone ends a
// comment keeps the table after it. Without the rule the comment ends at the
// carriage return, the words after it take the CREATE TABLE with them, and the
// file declares nothing, without an error.
func TestNativeCLIReadsALineCommentToTheLineFeed(t *testing.T) {
	const text = "-- a comment\rwith a carriage return\nCREATE TABLE notes (id INTEGER);\n"
	for _, test := range []struct {
		lexical string
		want    string
	}{
		{lexical: "mysql-text", want: "Found 1 tables, 1 fields"},
		{lexical: "mysql-base", want: "Found 0 tables, 0 fields"},
	} {
		t.Run(test.lexical, func(t *testing.T) {
			c := qt.New(t)
			rendered, diagnostics, code := renderedSchema(c, test.lexical, text)
			c.Assert(code, qt.Equals, 0, qt.Commentf("%s", diagnostics))
			c.Assert(rendered+diagnostics, qt.Contains, test.want)
		})
	}
}

// TestNativeCLIReadsTheStringQuotesOfAProviderEngine reads Oracle's q'[...]' and
// ClickHouse's curly quotes as one default each, with the semicolon inside. The
// fixture's renderer takes no default, so the error that comes from it shows
// that the parser read the literal whole: without the rule the document is
// refused where the literal stands.
func TestNativeCLIReadsTheStringQuotesOfAProviderEngine(t *testing.T) {
	const alternative, curly = "CREATE TABLE notes (id INTEGER, v TEXT DEFAULT q'[a;'b]');\n", "CREATE TABLE notes (id INTEGER, v TEXT DEFAULT \u2018x;y\u2019);\n"
	for _, test := range []struct{ name, lexical, text, want string }{
		{"alternative quotes", "oracle-text", alternative, "error rendering fixture-oracle-text schema"},
		{"alternative quotes without the rule", "mysql-base", alternative, "error parsing schema file: read SQL schema file"},
		{"curly quotes", "clickhouse-text", curly, "error rendering fixture-clickhouse-text schema"},
		{"curly quotes without the rule", "backslash-names", curly, "error parsing schema file: read SQL schema file"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			_, diagnostics, code := renderedSchema(c, test.lexical, test.text)
			c.Assert(code, qt.Equals, 2)
			c.Assert(diagnostics, qt.Contains, test.want)
		})
	}
}
