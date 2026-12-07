//go:build integration

package providercli_test

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/query"
	"ptah.run/core/sqlutil"
	"ptah.run/internal/providerhost"
	"ptah.run/internal/sqlident"
	"ptah.run/internal/testutils"
)

// sqlLexicalSpec builds the fixture command whose engine reads its SQL
// documents with the shared grammar, from the SDK version the host pins:
// lexical "postgres" states a PostgreSQL-family engine's lexical rules in its
// query dialect, "clickhouse" a ClickHouse-family engine's with heredoc dollar
// tags, "dollar-parameters" the PostgreSQL family's with $1 parameters,
// "backslash-names" an engine fixture-backslash-names whose backtick-quoted
// names read a backslash escape, "literal-names" an engine
// fixture-literal-names whose backtick-quoted names read a backslash as
// itself, and "none" states none.
func sqlLexicalSpec(c *qt.C, lexical string) providerhost.Spec {
	c.Helper()
	binary := testutils.BuildFixtureProvider(c, "sql-lexical")
	data, err := os.ReadFile(binary)
	c.Assert(err, qt.IsNil)
	digest := sha256.Sum256(data)
	return providerhost.Spec{Executable: binary, SHA256: hex.EncodeToString(digest[:]), ProviderID: "example.org/fixture",
		Environment: []string{"FIXTURE_LEXICAL=" + lexical}}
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

	planned := f.success(c, "plan", "--schema-file", filepath.Join(dir, "schema.sql"), "--output", f.planPath, "--json")
	applied := f.success(c, "apply", "--plan", f.planPath, "--tx-mode", "none", "--auto-approve", "--json")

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

	_, diagnostics, code := f.run(c, c.Context(), "plan", "--schema-file", filepath.Join(dir, "schema.sql"), "--output", f.planPath, "--json")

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

			c.Assert(sqlutil.SplitSQLStatementsForDialect(test.text, "fixture"), qt.DeepEquals, test.want)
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
			c.Assert(sqlutil.SplitSQLStatementsForDialect(text, test.engine), qt.DeepEquals, test.wantSplit)
		})
	}
}
