package atlaslint_test

import (
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlasschema"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/cli/atlas/internal/atlaslint"
	"ptah.run/migration/lint"
)

// TestApplyLintOptions_ReadsAtlasSpellingsThroughTheTable holds the policy keys
// an atlas.hcl `lint` block may use to the rules the lint pass is handed. A key
// the pass cannot read leaves its rule disabled, and the unsafe plan applies
// clean (stokaro/ptah#1631).
func TestApplyLintOptions_ReadsAtlasSpellingsThroughTheTable(t *testing.T) {
	rows := []struct {
		name      string
		policyKey string
		rule      string
		wantKeyed bool
	}{
		{name: "an atlas code keys the ptah rule it stands for", policyKey: "BC102", rule: "rollout/rename", wantKeyed: true},
		{name: "an atlas code that is its own ptah rule's check", policyKey: "MY133", rule: "rewrite/drop-primary-key", wantKeyed: true},
		{
			// An Atlas code does not expand to the generic rule it would
			// otherwise be mistaken for.
			name: "a postgres code does not key the generic rule", policyKey: "PG301",
			rule: "data-dependent/alter-column-type", wantKeyed: false,
		},
		{name: "a ptah name stays as written", policyKey: "data-dependent/alter-column-type", rule: "data-dependent/alter-column-type", wantKeyed: true},
		{name: "an analyzer keys the rules it covers", policyKey: "incompatible", rule: "rollout/drop-column", wantKeyed: true},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			opts := atlaslint.ApplyLintOptions("postgres", map[string]lint.RuleConfig{row.policyKey: {}}, nil)

			_, keyed := opts.RuleConfigs[row.rule]
			c.Assert(keyed, qt.Equals, row.wantKeyed)
			c.Assert(opts.Dialect, qt.Equals, "postgres")
		})
	}
}

func TestApplyLintOptions_ReadsDisabledEntriesThroughTheTable(t *testing.T) {
	c := qt.New(t)

	opts := atlaslint.ApplyLintOptions("postgres", nil, []string{"DS102", "rollout/rename", "DS102"})

	c.Assert(opts.Disabled, qt.DeepEquals, []string{"destructive/drop-table", "rollout/rename"})
}

// TestApplyLintOptions_RunsTheRuleAnAtlasCodeNames drives the translated policy
// through the lint pass `schema apply` runs: an error-rated policy keyed by an
// Atlas code refuses a plan its rule reports on. Without the translation the
// code selects no rule, every rule is disabled, and the pass reports nothing.
func TestApplyLintOptions_RunsTheRuleAnAtlasCodeNames(t *testing.T) {
	c := qt.New(t)

	opts := atlaslint.ApplyLintOptions("postgres", map[string]lint.RuleConfig{"DS102": {Severity: lint.SeverityError}}, nil)
	findings, err := atlasschema.LintPlan(c.Context(), builtintest.Runtime(), []string{"DROP TABLE users;"}, opts)

	c.Assert(err, qt.IsNil)
	rules := make([]string, 0, len(findings))
	for _, finding := range findings {
		rules = append(rules, finding.Rule)
	}
	c.Assert(slices.Compact(rules), qt.DeepEquals, []string{"destructive/drop-table"})
}

// TestFormatPlanLintFindings_NamesTheRuleByTheDialectsCode holds the refusal
// to the code each engine reports: rewrite/alter-column-type is Atlas PG301 on
// PostgreSQL and MY130 on MySQL, so a lookup that ignores the dialect fails one
// row whichever engine it falls back to. A rule Atlas has no check for keeps
// its name.
func TestFormatPlanLintFindings_NamesTheRuleByTheDialectsCode(t *testing.T) {
	tests := []struct {
		name    string
		rule    string
		dialect string
		want    string
	}{
		{name: "postgres", rule: "rewrite/alter-column-type", dialect: "postgres", want: "\n  - PG301 error: m"},
		{name: "mysql", rule: "rewrite/alter-column-type", dialect: "mysql", want: "\n  - MY130 error: m"},
		{name: "a rule with no Atlas check", rule: "destructive/truncate-table", dialect: "postgres", want: "\n  - destructive/truncate-table error: m"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := atlaslint.FormatPlanLintFindings([]lint.Finding{{Rule: test.rule, Severity: lint.SeverityError, Message: "m"}}, test.dialect)

			c.Assert(got, qt.Equals, test.want)
		})
	}
}
