package atlaslint

import (
	"strings"

	"ptah.run/internal/atlascodes"
	"ptah.run/internal/atlasschema"
	"ptah.run/migration/lint"
)

// ApplyLintOptions is the lint pass `schema apply` runs over its plan, for the
// policy an atlas.hcl `lint` block declares. The block names rules by Atlas
// check code and analyzer name as well as by Ptah rule name and category, and
// [atlasschema.LintPlan] reads only the last two, so each key of rules and each
// entry of disabled is read through the Atlas check table: an analyzer name or a
// check code becomes the rule names it covers, and a Ptah selector stays as
// written.
func ApplyLintOptions(dialect string, rules map[string]lint.RuleConfig, disabled []string) atlasschema.PlanLintOptions {
	return atlasschema.PlanLintOptions{
		Dialect:     dialect,
		RuleConfigs: atlascodes.RuleConfigKeys(rules),
		Disabled:    atlascodes.SelectorList(disabled),
	}
}

// FormatPlanLintFindings renders the blocking findings of a `schema apply` lint
// pass for its refusal message. A finding is named the way every other
// ptah-compat lint report names it: by the Atlas check code its rule reports on
// dialect, and by its Ptah rule name when Atlas has no check for it.
func FormatPlanLintFindings(findings []lint.Finding, dialect string) string {
	var out strings.Builder
	for _, finding := range findings {
		out.WriteString("\n  - ")
		out.WriteString(atlascodes.FindingRule(finding, dialect).Code)
		out.WriteString(" ")
		out.WriteString(string(finding.Severity))
		out.WriteString(": ")
		out.WriteString(finding.Message)
	}
	return out.String()
}
