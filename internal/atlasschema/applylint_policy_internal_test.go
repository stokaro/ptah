package atlasschema

// White-box testing required: the enabled/disabled split the schema-apply lint
// pass builds is internal, and a policy rule that never runs is invisible from
// outside — the pass simply reports no findings.

import (
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/internal/builtintest"
	"ptah.run/migration/lint"
)

// policyRow is one schema-apply policy entry, as a rule selector, and whether
// the rule it is asked about must be left running.
type policyRow struct {
	name      string
	policyKey string
	rule      string
	wantRuns  bool
}

// policyRuleRuns reports whether the pass would run rule, which is the whole
// question: a rule in the disabled set produces no findings and the plan
// applies clean.
func policyRuleRuns(policyKey, rule string) bool {
	enabled := lintPlanEnabledSelectors(map[string]lint.RuleConfig{policyKey: {}})
	return !slices.Contains(lintPlanDisabledNames(must.Must(lint.Rules(builtintest.Runtime())), enabled), rule)
}

func TestLintPlanEnabledSelectorsRunsWhatThePolicyNames(t *testing.T) {
	rows := []policyRow{{
		name:      "a name runs its rule",
		policyKey: "data-dependent/alter-column-type",
		rule:      "data-dependent/alter-column-type",
		wantRuns:  true,
	}, {
		// A name selects itself alone: the missing-down rule is not enabled
		// by a policy naming the unique-index check.
		name:      "a name does not reach its neighbor",
		policyKey: "data-dependent/add-unique-index",
		rule:      "file-form/missing-down",
		wantRuns:  false,
	}, {
		name:      "a category reaches every rule in it",
		policyKey: "file-form",
		rule:      "file-form/missing-down",
		wantRuns:  true,
	}, {
		// A category is matched whole, never as a prefix of a longer one.
		name:      "a category does not reach a rule of another category",
		policyKey: "rollout",
		rule:      "destructive/drop-table",
		wantRuns:  false,
	}}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(policyRuleRuns(row.policyKey, row.rule), qt.Equals, row.wantRuns)
		})
	}
}

func TestLintPlanEnabledSelectorsLeavesUnrelatedRulesDisabled(t *testing.T) {
	c := qt.New(t)

	// The pass runs exactly the policy's rules: naming one rule widens the
	// enabled set by that rule only, not open the whole catalog.
	enabled := lintPlanEnabledSelectors(map[string]lint.RuleConfig{"rollout/rename": {}})
	disabled := lintPlanDisabledNames(must.Must(lint.Rules(builtintest.Runtime())), enabled)

	c.Assert(enabled, qt.DeepEquals, []string{"rollout/rename"})
	c.Assert(disabled, qt.Not(qt.Contains), "rollout/rename")
	c.Assert(disabled, qt.Contains, "rollout/drop-table")
}
