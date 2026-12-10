package lintdialect_test

import (
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/platform"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/lintdialect"
	"ptah.run/migration/lint"
)

// acceptedSpellings reads the declaration used by built-in normalization and
// registration, so adding an alias automatically extends these sweeps.
func acceptedSpellings(c *qt.C) []string {
	spellings := platform.DialectSpellings()
	slices.Sort(spellings)
	c.Assert(len(spellings) > 9, qt.IsTrue,
		qt.Commentf("only %d spellings, so the sweep is incomplete", len(spellings)))
	return spellings
}

// platformCanonicalDialects returns the distinct canonical names the accepted
// spellings resolve to -- one per engine platform knows.
func platformCanonicalDialects(c *qt.C) []string {
	spellings := acceptedSpellings(c)
	canonicals := make([]string, 0, len(spellings))
	for _, spelling := range spellings {
		canonicals = append(canonicals, platform.NormalizeDialect(spelling))
	}
	slices.Sort(canonicals)
	return slices.Compact(canonicals)
}

// canonicalDialects returns the engines lint analyzes.
//
// Not every engine platform knows: the two lists agree only while there is no
// dialect lint has no rules for. The filter is lintdialect.Valid itself rather
// than a list copied into this file, so the anti-drift property of the shared
// declaration holds: what is asserted is the partition, and
// TestCanonical_RefusesEveryEngineLintCannotAnalyzeYet names which side each
// engine is on (stokaro/ptah#1875).
func canonicalDialects(c *qt.C) []string {
	return slices.DeleteFunc(platformCanonicalDialects(c), func(canonical string) bool {
		return !lintdialect.Valid(canonical)
	})
}

// lintSupportedSpellings returns every accepted spelling of an engine lint
// analyzes.
func lintSupportedSpellings(c *qt.C) []string {
	return slices.DeleteFunc(acceptedSpellings(c), func(spelling string) bool {
		return !lintdialect.Valid(spelling)
	})
}

// familyMembers groups the canonical dialects by the family lintdialect.Family
// assigns them to.
func familyMembers(c *qt.C) map[string][]string {
	members := make(map[string][]string)
	for _, canonical := range canonicalDialects(c) {
		family := lintdialect.Family(canonical)
		members[family] = append(members[family], canonical)
	}
	return members
}

// TestAcceptedSpellings_DeclarationControls pins representative aliases and
// canonical names so an incomplete declaration cannot vacate the sweeps.
func TestAcceptedSpellings_DeclarationControls(t *testing.T) {
	c := qt.New(t)

	spellings := acceptedSpellings(c)

	// Positive control: representative aliases from each engine family.
	for _, alias := range []string{"pgx", "postgresql", "ch", "sqlite3", "mssql", "tsql", "sql-server", "crdb", "cockroach", "ysql", "yugabyte", "sql_server"} {
		c.Assert(spellings, qt.Contains, alias)
	}
	// Positive control: canonical names are accepted spellings too.
	for _, canonical := range []string{
		platform.Postgres, platform.MySQL, platform.MariaDB, platform.ClickHouse,
		platform.SQLite, platform.SQLServer, platform.CockroachDB, platform.YugabyteDB,
	} {
		c.Assert(spellings, qt.Contains, canonical)
	}
	// Every enumerated spelling must resolve to a target.
	for _, spelling := range spellings {
		c.Assert(platform.NormalizeDialect(spelling), qt.Not(qt.Equals), "", qt.Commentf("collected %q, which is not an accepted spelling", spelling))
	}
	// The engine count is what the exhaustive sweeps below depend on.
	c.Assert(canonicalDialects(c), qt.HasLen, 8)
	c.Assert(platformCanonicalDialects(c), qt.HasLen, 9)
}

// TestCanonical_RefusesEveryEngineLintCannotAnalyzeYet is the other side of the
// partition, and the reason the two counts above differ.
//
// A dialect Ptah knows is not automatically a dialect lint can analyze:
// migration/lint selects Rule.Dialects by exact string comparison and
// internal/dialectlexer picks a scanner mode the same way, and neither
// validates the name. An engine neither of them has an arm for would therefore
// lint clean -- exit 0, no findings, nothing scanned in its own grammar --
// which reads exactly like a migration with no problems.
//
// Naming the engines here rather than deriving them is deliberate: adding one
// to platform.NormalizeDialect must fail this test until somebody decides
// which side it belongs on (stokaro/ptah#1875).
func TestCanonical_RefusesEveryEngineLintCannotAnalyzeYet(t *testing.T) {
	c := qt.New(t)

	unanalyzed := []string{platform.Oracle}

	for _, canonical := range unanalyzed {
		c.Assert(platformCanonicalDialects(c), qt.Contains, canonical,
			qt.Commentf("%q is not a dialect platform knows, so refusing it here proves nothing", canonical))
		c.Assert(lintdialect.Valid(canonical), qt.IsFalse)
		resolved, ok := lintdialect.Canonical(canonical)
		c.Assert(ok, qt.IsFalse)
		c.Assert(resolved, qt.Equals, "")
	}

	// The partition is exact: every engine platform knows is on exactly one
	// side, so an engine added to neither list fails here.
	c.Assert(len(canonicalDialects(c))+len(unanalyzed), qt.Equals, len(platformCanonicalDialects(c)))
}

// TestValid_HappyPath_AcceptsEveryAcceptedSpelling is the exhaustive alias
// coverage: one subtest per spelling platform.NormalizeDialect knows.
//
// A package accepting only the nine canonical names refuses every one of the
// fifteen aliases below as an "unsupported lint dialect" while `ptah sql lint`,
// `--dev-url` inference and the renderer all take it.
func TestValid_HappyPath_AcceptsEveryAcceptedSpelling(t *testing.T) {
	c := qt.New(t)

	for _, spelling := range lintSupportedSpellings(c) {
		t.Run(spelling, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(lintdialect.Valid(spelling), qt.IsTrue)
		})
	}
}

// TestCanonical_HappyPath_ResolvesEverySpellingToItsEngine is the half of the
// fix that accepting aliases would be unsafe without.
//
// migration/lint matches Rule.Dialects and picks its lexer mode by exact string
// comparison and validates neither, so a spelling that reached the engine
// unresolved would not fail -- it would silently select no dialect-specific
// rule. Each spelling must therefore come back as a canonical name, and
// resolving an already-canonical name must be a no-op.
func TestCanonical_HappyPath_ResolvesEverySpellingToItsEngine(t *testing.T) {
	c := qt.New(t)

	canonicals := canonicalDialects(c)

	for _, spelling := range lintSupportedSpellings(c) {
		t.Run(spelling, func(t *testing.T) {
			c := qt.New(t)
			canonical, ok := lintdialect.Canonical(spelling)

			c.Assert(ok, qt.IsTrue)
			c.Assert(canonicals, qt.Contains, canonical)

			idempotent, ok := lintdialect.Canonical(canonical)
			c.Assert(ok, qt.IsTrue)
			c.Assert(idempotent, qt.Equals, canonical)
		})
	}
}

// TestCanonical_HappyPath_EmptyDialectResolvesToItself pins the one supported
// value that is not an engine: the empty dialect means "run every
// dialect-independent rule".
func TestCanonical_HappyPath_EmptyDialectResolvesToItself(t *testing.T) {
	c := qt.New(t)

	canonical, ok := lintdialect.Canonical("")

	c.Assert(ok, qt.IsTrue)
	c.Assert(canonical, qt.Equals, "")
	c.Assert(lintdialect.Valid(""), qt.IsTrue)
}

func TestValid_FailurePath(t *testing.T) {
	for _, dialect := range []string{"oracle", "db2", "postgres!", "post gres", " ", "sqlserver2022", "grpc"} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(lintdialect.Valid(dialect), qt.IsFalse)
			canonical, ok := lintdialect.Canonical(dialect)
			c.Assert(ok, qt.IsFalse)
			c.Assert(canonical, qt.Equals, "")
		})
	}
}

// TestCompatible_HappyPath_EverySpellingMatchesItsOwnEngine is the exhaustive
// coverage for the comparison itself: one row per spelling.
//
// This is the sweep a raw `!=` comparison fails. It reddens for all fifteen
// aliases under the pre-fix gate, which compared the policy's spelling against
// the canonical name the wire reports.
func TestCompatible_HappyPath_EverySpellingMatchesItsOwnEngine(t *testing.T) {
	c := qt.New(t)

	for _, spelling := range lintSupportedSpellings(c) {
		t.Run(spelling, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(lintdialect.Compatible(spelling, platform.NormalizeDialect(spelling)), qt.IsTrue)
		})
	}
}

func TestCompatible(t *testing.T) {
	tests := []struct {
		name     string
		policy   string
		database string
		want     bool
	}{
		{
			name:     "an alias matches its own canonical name",
			policy:   "pgx",
			database: platform.Postgres,
			want:     true,
		},
		{
			name:     "two aliases of one engine match each other",
			policy:   "mssql",
			database: "tsql",
			want:     true,
		},
		{
			name:     "MySQL and MariaDB share a family",
			policy:   platform.MySQL,
			database: platform.MariaDB,
			want:     true,
		},
		{
			name:     "MariaDB and MySQL share a family in the other direction",
			policy:   platform.MariaDB,
			database: platform.MySQL,
			want:     true,
		},
		{
			name:     "CockroachDB rides the PostgreSQL family",
			policy:   platform.Postgres,
			database: platform.CockroachDB,
			want:     true,
		},
		{
			name:     "YugabyteDB rides the PostgreSQL family",
			policy:   platform.Postgres,
			database: platform.YugabyteDB,
			want:     true,
		},
		{
			name:     "an empty policy asserts nothing",
			policy:   "",
			database: platform.MariaDB,
			want:     true,
		},
		{
			name:     "an empty policy asserts nothing even about an unresolvable database",
			policy:   "",
			database: "oracle",
			want:     true,
		},
		{
			name:     "an unknown database dialect constrains nothing",
			policy:   platform.Postgres,
			database: "",
			want:     true,
		},
		{
			name:     "MySQL and PostgreSQL are different families",
			policy:   platform.MySQL,
			database: platform.Postgres,
			want:     false,
		},
		{
			name:     "MariaDB and PostgreSQL are different families",
			policy:   platform.MariaDB,
			database: platform.Postgres,
			want:     false,
		},
		{
			name:     "SQLite stands alone",
			policy:   platform.SQLite,
			database: platform.MySQL,
			want:     false,
		},
		{
			name:     "SQL Server stands alone",
			policy:   platform.SQLServer,
			database: platform.Postgres,
			want:     false,
		},
		{
			name:     "ClickHouse stands alone",
			policy:   platform.ClickHouse,
			database: platform.MySQL,
			want:     false,
		},
		{
			name:     "an unsupported policy dialect is never compatible",
			policy:   "oracle",
			database: platform.Postgres,
			want:     false,
		},
		{
			name:     "a nonempty policy is not compatible with an unresolvable database",
			policy:   platform.Postgres,
			database: "oracle",
			want:     false,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(lintdialect.Compatible(test.policy, test.database), qt.Equals, test.want)
		})
	}
}

// ruleDialectCoverage is how much of one family a single rule names.
type ruleDialectCoverage struct {
	rule   string
	family string
	named  []string
	want   []string
}

// ruleFamilyCoverage measures every built-in rule against every lint family.
func ruleFamilyCoverage(c *qt.C) []ruleDialectCoverage {
	members := familyMembers(c)
	rules := must.Must(lint.Rules(builtintest.Runtime()))
	c.Assert(len(rules) > 0, qt.IsTrue, qt.Commentf("no built-in rules to measure"))

	coverages := make([]ruleDialectCoverage, 0, len(rules)*len(members))
	for _, rule := range rules {
		for family, want := range members {
			named := slices.DeleteFunc(slices.Clone(want), func(member string) bool {
				return !slices.Contains(rule.Dialects, member)
			})
			coverages = append(coverages, ruleDialectCoverage{rule: rule.Name, family: family, named: named, want: want})
		}
	}
	return coverages
}

// TestBuiltInRules_MySQLFamilyMembersAreSplitOnlyWhereMeasured records the
// rules that name one MySQL-family member and not the other.
//
// Almost every built-in MySQL-family rule names both, because lint's scanner
// mode treats the two identically. Two do not, and in each case the statement
// the rule scans for is a syntax error on the member left out, so the rule
// could not fire there whatever it named: MariaDB has no ENFORCED at all, and
// MySQL 8.4 has no system versioning (stokaro/ptah#2972). Declaring the whole
// family for those would put a cost claim on a statement the server rejects
// before any cost is paid.
//
// This does not change what Compatible accepts. A policy's dialect never
// decides which rules run -- the dialect the connection reports does -- so a
// MariaDB database runs destructive/drop-system-versioning whether the policy says mariadb or mysql, and
// refusing that policy would diagnose nothing. What the split does change is
// that "the two members select an identical rule set" is no longer true, and
// the exceptions are written down here one at a time so a third one has to be
// argued for rather than inherited.
func TestBuiltInRules_MySQLFamilyMembersAreSplitOnlyWhereMeasured(t *testing.T) {
	c := qt.New(t)

	// The rules that name part of the family, and the member each names.
	measured := []string{
		"locking/enforce-check=" + platform.MySQL,
		"destructive/drop-system-versioning=" + platform.MariaDB,
	}
	slices.Sort(measured)

	mysqlFamily := slices.DeleteFunc(ruleFamilyCoverage(c), func(cov ruleDialectCoverage) bool {
		return cov.family != platform.MySQL
	})

	// Non-vacuity control: at least one rule has to name the whole family, or
	// the comparison below would hold no matter how Family grouped things.
	namesTheWholeFamily := slices.ContainsFunc(mysqlFamily, func(cov ruleDialectCoverage) bool {
		return len(cov.want) > 1 && len(cov.named) == len(cov.want)
	})
	c.Assert(namesTheWholeFamily, qt.IsTrue, qt.Commentf("no rule names the whole MySQL family, so this guard compares nothing"))

	split := slices.DeleteFunc(mysqlFamily, func(cov ruleDialectCoverage) bool {
		return len(cov.named) == 0 || len(cov.named) == len(cov.want)
	})
	partial := make([]string, 0, len(split))
	for _, cov := range split {
		named := slices.Clone(cov.named)
		slices.Sort(named)
		partial = append(partial, cov.rule+"="+strings.Join(named, ","))
	}
	slices.Sort(partial)

	c.Assert(partial, qt.DeepEquals, measured,
		qt.Commentf("a rule names part of the MySQL family that this test does not record as measured"))
}

// TestBuiltInRules_PostgresFamilyMembersAreNamedOnlyWhereMeasured pins the
// asymmetry that makes grouping the PostgreSQL family a policy decision rather
// than a consequence of the rule table.
//
// Unlike the MySQL family, the PostgreSQL family's members do NOT select the
// same rule set: every PG and TX rule names the literal "postgres", and a rule
// names cockroachdb or yugabytedb only where its behavior was
// measured on that engine. The measured set is written down here, one rule at
// a time, so a rule that widens to a wire-compatible engine without a
// measurement reddens this test rather than inheriting PostgreSQL's claims.
// So a CockroachDB database runs the dialect-independent families plus that
// set -- which is true whether or not a policy file exists, because what gets
// linted is the dialect the wire reports.
//
// lintdialect.Compatible still accepts `dialect: postgres` against those
// databases, on the separate ground that they share PostgreSQL's wire protocol
// and planner family and that the declaration is an honest description of the
// target.
func TestBuiltInRules_PostgresFamilyMembersAreNamedOnlyWhereMeasured(t *testing.T) {
	c := qt.New(t)

	// The rules measured on the wire-compatible engines, and the engines each
	// was measured on. locking/set-not-null: SET NOT NULL fails on a NULL row on CockroachDB
	// v25.2 and YugabyteDB 2025.1 alike (stokaro/ptah#2958). transaction/explicit-transaction reports
	// what Ptah's migrator refuses before a statement reaches the server, on
	// every engine it applies, so its claim is the migrator's and not
	// PostgreSQL's (stokaro/ptah#6004). correctness/syntax-error reports the
	// comment that migrations up refuses before its first statement, on every
	// engine whose descriptor nests block comments or ends a line comment only
	// at a line feed, so its claim is the migrator's too.
	measured := []string{
		"correctness/syntax-error=" + strings.Join([]string{platform.CockroachDB, platform.YugabyteDB}, ","),
		"locking/set-not-null=" + strings.Join([]string{platform.CockroachDB, platform.YugabyteDB}, ","),
		"transaction/explicit-transaction=" + strings.Join([]string{platform.CockroachDB, platform.YugabyteDB}, ","),
	}

	postgresFamily := slices.DeleteFunc(ruleFamilyCoverage(c), func(cov ruleDialectCoverage) bool {
		return cov.family != platform.Postgres
	})

	// Non-vacuity control: some rule must name postgres, or the assertion
	// below would hold on an empty rule table.
	namesPostgres := slices.ContainsFunc(postgresFamily, func(cov ruleDialectCoverage) bool {
		return slices.Contains(cov.named, platform.Postgres)
	})
	c.Assert(namesPostgres, qt.IsTrue, qt.Commentf("no rule names postgres, so this guard compares nothing"))

	widened := slices.DeleteFunc(postgresFamily, func(cov ruleDialectCoverage) bool {
		return len(cov.named) == 0 || slices.Equal(cov.named, []string{platform.Postgres})
	})
	beyondPostgres := make([]string, 0, len(widened))
	for _, cov := range widened {
		named := slices.DeleteFunc(slices.Clone(cov.named), func(member string) bool {
			return member == platform.Postgres
		})
		slices.Sort(named)
		beyondPostgres = append(beyondPostgres, cov.rule+"="+strings.Join(named, ","))
	}
	slices.Sort(beyondPostgres)

	c.Assert(beyondPostgres, qt.DeepEquals, measured,
		qt.Commentf("a rule names a PostgreSQL-family member other than postgres that this test does not record as measured"))
}

// Expected is the list a refusal prints, so it names exactly the dialects
// whose descriptor says lint analyzes them.
func TestExpected_NamesEveryAnalyzedDialect(t *testing.T) {
	c := qt.New(t)
	listed := make(map[string]bool)
	for name := range strings.SplitSeq(strings.ReplaceAll(lintdialect.Expected, ", or ", ", "), ", ") {
		listed[name] = true
		c.Assert(lintdialect.Valid(name), qt.IsTrue, qt.Commentf("%s", name))
	}
	for _, described := range platform.Dialects().Dialects() {
		c.Assert(listed[described.Name], qt.Equals, described.Lint.Analyzed, qt.Commentf("%s", described.Name))
	}
}
