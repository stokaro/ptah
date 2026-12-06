package sqllint_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/lintnames"
	"ptah.run/internal/sqllint"
)

// ruleNamePattern is the shape of a rule name: two lowercase hyphenated
// segments joined by a slash. A scan also asks whether the first segment is a
// declared category, so a path such as "text/plain" in the package is not
// mistaken for a rule.
var ruleNamePattern = regexp.MustCompile(`^[a-z][a-z0-9]*(-[a-z0-9]+)*/[a-z][a-z0-9]*(-[a-z0-9]+)*$`)

// isRuleName reports whether text is the name of a rule under a declared
// category.
func isRuleName(text string) bool {
	if !ruleNamePattern.MatchString(text) {
		return false
	}
	_, declared := lintnames.CategoryFor(lintnames.CategoryOf(text))
	return declared
}

// declaredRuleCodes reads the Go source in dir for every string literal whose
// value looks like a rule identifier, wherever it appears.
//
// The SQL linter has no registry to enumerate -- two of its identifiers are
// produced by the parse path, before any rule object exists -- so the source is
// the only place the full set is written down. Reading it here is what stops a
// new identifier from being emitted by a binary and documented nowhere.
//
// Every literal, not only the ones in const declarations, and that is
// deliberate. `migration/lint` writes a rule code straight into the Finding it
// builds thirteen times over; a scan restricted to constants would read a
// package written that way as having no rules at all and agree with an empty
// catalog. The cost is the opposite error: a rule-shaped literal that is not a
// rule -- a lookup key, an example -- makes this test demand a catalog entry it
// should not. That failure names the literal and stops the build, so it is
// found and fixed; the one a narrower scan allows is a rule reaching users with
// no page naming it, and nothing reports that at all.
//
// It takes the directory rather than assuming the package's own so the scan
// itself can be driven over a fixture, which is how the shapes it accepts are
// pinned rather than asserted.
func declaredRuleCodes(tb testing.TB, dir string) []string {
	c := qt.New(tb)

	entries, err := os.ReadDir(dir)
	c.Assert(err, qt.IsNil)

	fileSet := token.NewFileSet()
	var codes []string
	scanned := 0
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, parseErr := parser.ParseFile(fileSet, filepath.Join(dir, name), nil, 0)
		c.Assert(parseErr, qt.IsNil)
		scanned++
		ast.Inspect(file, func(node ast.Node) bool {
			literal, ok := node.(*ast.BasicLit)
			if !ok || literal.Kind != token.STRING {
				return true
			}
			text, unquoteErr := strconv.Unquote(literal.Value)
			if unquoteErr == nil && isRuleName(text) {
				codes = append(codes, text)
			}
			return true
		})
	}
	// A scan that read no files would report an empty set and agree with
	// nothing, which is the failure mode this whole test exists to prevent.
	c.Assert(scanned > 0, qt.IsTrue)

	slices.Sort(codes)
	return slices.Compact(codes)
}

// TestCatalogCoversEveryDeclaredRuleCode fails when a rule identifier is
// declared in this package and left out of the catalog the documentation reads.
func TestCatalogCoversEveryDeclaredRuleCode(t *testing.T) {
	c := qt.New(t)

	catalogued := sqllint.CatalogIDs()
	slices.Sort(catalogued)

	c.Assert(declaredRuleCodes(t, "."), qt.DeepEquals, catalogued)
}

// constFixture is a package declaring one rule identifier the way this package
// declares its own.
func constFixture(code string) string {
	return "package fixture\n\nconst RuleFixture = " + strconv.Quote(code) + "\n"
}

// TestDeclaredRuleCodesReadsEveryConventionalSpelling drives the scan over a
// fixture per identifier shape the convention allows, because a scan that
// silently skips a shape reports the same empty disagreement as a package with
// nothing to report. The suffixed row is the one that matters: a rule of ours
// inside an Atlas-owned family may only be spelled with the trailing `P`, so a
// scan that does not read that spelling cannot see the rules the convention
// will produce.
func TestDeclaredRuleCodesReadsEveryConventionalSpelling(t *testing.T) {
	rows := []struct {
		name  string
		code  string
		found []string
	}{
		{name: "a rule name", code: "naming/identifier-collision", found: []string{"naming/identifier-collision"}},
		{name: "a rule of another category", code: "coverage/dynamic-sql", found: []string{"coverage/dynamic-sql"}},
		{name: "a path is not a rule", code: "text/plain", found: nil},
		{name: "a code is not a name", code: "PG112P", found: nil},
		{name: "a name without a slash is not a rule", code: "coverage", found: nil},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			dir := t.TempDir()
			c.Assert(os.WriteFile(filepath.Join(dir, "rules.go"), []byte(constFixture(row.code)), 0o600), qt.IsNil)

			c.Assert(declaredRuleCodes(t, dir), qt.DeepEquals, row.found)
		})
	}
}

// TestDeclaredRuleCodesReadsIdentifiersOutsideConstDeclarations pins the
// breadth of the scan, not only the shape of what it matches.
//
// A rule code does not have to be a constant to reach a finding: the sibling
// migration linter writes one straight into the Finding literal it returns.
// Restricting this scan to const declarations would read a package written that
// way as declaring nothing, which is the failure that publishes an undocumented
// rule rather than the one that stops a build.
func TestDeclaredRuleCodesReadsIdentifiersOutsideConstDeclarations(t *testing.T) {
	rows := []struct {
		name   string
		source string
		found  []string
	}{
		{
			name:   "a code written into the finding the rule returns",
			source: "package fixture\n\ntype finding struct{ Rule string }\n\nfunc report() finding { return finding{Rule: \"coverage/dynamic-sql\"} }\n",
			found:  []string{"coverage/dynamic-sql"},
		},
		{
			name:   "a code used as a map key",
			source: "package fixture\n\nvar titles = map[string]string{\"correctness/index-on-undeclared-column\": \"a title\"}\n",
			found:  []string{"correctness/index-on-undeclared-column"},
		},
		{
			name:   "a code compared against inline",
			source: "package fixture\n\nfunc isParse(code string) bool { return code == \"coverage/unanalyzed-statements\" }\n",
			found:  []string{"coverage/unanalyzed-statements"},
		},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			dir := t.TempDir()
			c.Assert(os.WriteFile(filepath.Join(dir, "rules.go"), []byte(row.source), 0o600), qt.IsNil)

			c.Assert(declaredRuleCodes(t, dir), qt.DeepEquals, row.found)
		})
	}
}

// TestCatalogRowsMatchTheEmittedFindings drives the linter once per identifier
// and compares the finding it produces against the catalog row. The catalog is
// a declaration; without this it would be a claim about the code rather than a
// reading of it.
//
// It also asserts that the rows cover the catalog exactly. The source scan
// above only proves an identifier is written down somewhere in the package: an
// unused constant satisfies it, so a catalog entry plus a dead constant would
// put a rule on the documentation page that no LintSource path can produce.
// Requiring an emission fixture per entry is what makes a phantom rule fail
// instead of publish.
func TestCatalogRowsMatchTheEmittedFindings(t *testing.T) {
	rows := []struct {
		name    string
		source  sqllint.Source
		options sqllint.Options
		code    string
	}{
		{
			name:    "parse error",
			source:  sqllint.Source{Name: "broken.sql", SQL: "CREATE TABLE ;"},
			options: sqllint.Options{SQL: builtintest.Runtime().SQL(), Bodies: builtintest.Runtime(), Dialect: platform.Postgres},
			code:    "correctness/syntax-error",
		},
		{
			name:    "statement the linter does not model",
			source:  sqllint.Source{Name: "query.sql", SQL: "SELECT 1;"},
			options: sqllint.Options{SQL: builtintest.Runtime().SQL(), Bodies: builtintest.Runtime(), Dialect: platform.Postgres},
			code:    "coverage/unsupported-statement",
		},
		{
			name:    "a statement kind no rule analyzes",
			source:  sqllint.Source{Name: "policy.sql", SQL: "CREATE POLICY p ON users USING (true);"},
			options: sqllint.Options{SQL: builtintest.Runtime().SQL(), Bodies: builtintest.Runtime(), Dialect: platform.Postgres},
			code:    "coverage/unanalyzed-statements",
		},
		{
			// The index and the table it names are in one file, which is where
			// an index usually finds its table. Options.Schema is the other
			// route and is exercised by the rule's own tests.
			name: "index over a column the table does not declare",
			source: sqllint.Source{Name: "index.sql", SQL: "CREATE TABLE users (id INT PRIMARY KEY);\n" +
				"CREATE INDEX idx_users_email ON users (email);"},
			options: sqllint.Options{SQL: builtintest.Runtime().SQL(), Bodies: builtintest.Runtime(), Dialect: platform.Postgres},
			code:    "correctness/index-on-undeclared-column",
		},
		{
			name: "a name PostgreSQL cuts",
			source: sqllint.Source{Name: "index.sql", SQL: "CREATE TABLE users (id INT PRIMARY KEY);\n" +
				"CREATE INDEX " + strings.Repeat("i", 64) + " ON users (id);"},
			options: sqllint.Options{SQL: builtintest.Runtime().SQL(), Bodies: builtintest.Runtime(), Dialect: platform.Postgres},
			code:    "naming/identifier-too-long",
		},
		{
			name: "two names PostgreSQL stores as one",
			source: sqllint.Source{Name: "index.sql", SQL: "CREATE TABLE users (id INT PRIMARY KEY, email TEXT);\n" +
				"CREATE INDEX " + strings.Repeat("i", 63) + "_a ON users (id);\n" +
				"CREATE INDEX " + strings.Repeat("i", 63) + "_b ON users (email);"},
			options: sqllint.Options{SQL: builtintest.Runtime().SQL(), Bodies: builtintest.Runtime(), Dialect: platform.Postgres},
			code:    "naming/identifier-collision",
		},
		{
			name:    "table without a primary key",
			source:  sqllint.Source{Name: "schema.sql", SQL: "CREATE TABLE users (email TEXT NOT NULL);"},
			options: sqllint.Options{SQL: builtintest.Runtime().SQL(), Bodies: builtintest.Runtime(), Dialect: platform.Postgres},
			code:    "design/no-primary-key",
		},
		{
			name:   "capability the target lacks",
			source: sqllint.Source{Name: "index.sql", SQL: "CREATE INDEX CONCURRENTLY idx_users_email ON users (email);"},
			options: sqllint.Options{SQL: builtintest.Runtime().SQL(), Bodies: builtintest.Runtime(),
				Dialect:      platform.CockroachDB,
				Capabilities: capability.CockroachDB23(),
			},
			code: "capability/missing",
		},
		{
			// A routine also draws coverage/unsupported-statement, because the linter models no
			// CREATE PROCEDURE statement. Disabling it is what leaves one
			// finding for the assertion below, and it is a PROCEDURE rather
			// than a FUNCTION because only the procedure path parses a body:
			// on PostgreSQL, CREATE FUNCTION falls through to
			// parseCreateFunction and arrives with no statements at all.
			name: "dynamic SQL inside a routine body",
			source: sqllint.Source{Name: "routine.sql", SQL: "CREATE PROCEDURE p() AS $$\nBEGIN\n" +
				"EXECUTE 'TRUNCATE t';\nEND;\n$$ LANGUAGE plpgsql;"},
			options: sqllint.Options{SQL: builtintest.Runtime().SQL(), Bodies: builtintest.Runtime(),
				Dialect: platform.Postgres,
			},
			code: "coverage/dynamic-sql",
		},
		{
			name: "a guard RETURN with statements after its own",
			source: sqllint.Source{Name: "guard.sql", SQL: "IF COL_LENGTH('dbo.t', 'c') IS NOT NULL RETURN;\n" +
				"ALTER TABLE dbo.t ADD c int;\n"},
			options: sqllint.Options{SQL: builtintest.Runtime().SQL(), Bodies: builtintest.Runtime(), Dialect: platform.SQLServer},
			code:    "side-effect/batch-control-flow",
		},
	}

	driven := make([]string, 0, len(rows))
	for _, row := range rows {
		driven = append(driven, row.code)
	}
	slices.Sort(driven)

	catalogued := sqllint.CatalogIDs()
	slices.Sort(catalogued)

	c := qt.New(t)
	c.Assert(slices.Compact(driven), qt.DeepEquals, catalogued,
		qt.Commentf("every catalogued identifier needs a fixture that makes the linter emit it"))

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			findings, err := sqllint.LintSource(t.Context(), row.source, row.options)
			c.Assert(err, qt.IsNil)
			// The fixture has to EMIT the identifier; it need not be the only
			// one. A routine that composes SQL reports both that the linter
			// does not model the routine and where its analysis stops, and the
			// parse-path codes can no longer be disabled to isolate one
			// (stokaro/ptah#1270).
			emitted := findingFor(findings, row.code)
			c.Assert(emitted, qt.IsNotNil, qt.Commentf("findings: %#v", findings))
			c.Assert(emitted.Title, qt.Equals, sqllint.CatalogTitle(row.code))
			c.Assert(emitted.Severity, qt.Equals, sqllint.CatalogSeverity(row.code))
		})
	}
}

// findingFor returns the finding reporting one identifier, nil when none does.
func findingFor(findings []sqllint.Finding, code string) *sqllint.Finding {
	for i := range findings {
		if findings[i].Rule == code {
			return &findings[i]
		}
	}
	return nil
}
