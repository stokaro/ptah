package atlasschema

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"ptah.run/migration/lint"
	"ptah.run/migration/risk"
)

// planLintFileName is the name the planned statements are linted under. The
// lint engine reads migration files, so the plan is presented as one, and the
// name is what findings point at.
const planLintFileName = "0001_schema_apply.up.sql"

// PlanLintOptions configures a lint pass over a planned schema apply.
type PlanLintOptions struct {
	// Dialect gates dialect-specific rules and selects the lexer.
	Dialect string
	// RuleConfigs carries the per-rule severities the project's lint policy
	// declares, keyed by rule selector: a Ptah rule name or category. It also
	// decides which rules run at all: see [LintPlan].
	RuleConfigs map[string]lint.RuleConfig
	// Disabled lists additional rules to skip, as rule selectors.
	Disabled []string
}

// LintPlan runs the lint rules the project's policy configures over the
// statements a schema apply would execute, and returns the blocking findings.
//
// Only rules the policy names run. The engine ships rules for concerns a
// declarative apply cannot answer -- a plan is not a migration directory, so it
// has no paired down file and no history to be non-linear against -- and
// enabling the whole registry would refuse applies over findings the operator
// never asked about. Running only the policy's own selectors keeps the pass
// equal to what the policy declares and nothing else, which is also why an
// empty policy is not a lint pass at all: the caller skips it entirely.
//
// The policy names rules as the lint core does. A policy written in another
// vocabulary, such as the Atlas check codes and analyzer names of an atlas.hcl
// `lint` block, is translated by its caller before it reaches this pass.
//
// The statements are linted as a migration file in a scratch directory because
// the engine reads a filesystem. Nothing is left behind.
func LintPlan(ctx context.Context, runtime lint.Runtime, statements []string, opts PlanLintOptions) ([]lint.Finding, error) {
	enabled := lintPlanEnabledSelectors(opts.RuleConfigs)
	if len(enabled) == 0 {
		return nil, nil
	}
	rules, err := lint.Rules(runtime)
	if err != nil {
		return nil, fmt.Errorf("lint schema apply plan: %w", err)
	}
	dir, err := os.MkdirTemp("", "ptah-apply-lint-")
	if err != nil {
		return nil, fmt.Errorf("stage schema apply lint input: %w", err)
	}
	defer func() { _ = os.RemoveAll(dir) }()
	path := filepath.Join(dir, planLintFileName)
	if err := os.WriteFile(path, []byte(FormatMigrationSQL(opts.Dialect, statements)), 0o600); err != nil {
		return nil, fmt.Errorf("stage schema apply lint input: %w", err)
	}

	findings, err := lint.LintFS(ctx, runtime, os.DirFS(dir), lint.Options{
		Dialect:     opts.Dialect,
		Disabled:    append(lintPlanDisabledNames(rules, enabled), opts.Disabled...),
		RuleConfigs: opts.RuleConfigs,
	})
	if err != nil {
		return nil, fmt.Errorf("lint schema apply plan: %w", err)
	}
	blocking := make([]lint.Finding, 0, len(findings))
	for _, finding := range findings {
		if risk.IsBlocking(finding.Severity) {
			blocking = append(blocking, finding)
		}
	}
	return blocking, nil
}

// lintPlanEnabledSelectors returns the non-empty rule selectors the policy
// declares. Each covers the rules it names, so a rated entry is never left in
// the disabled set below and an error-rated policy never silently fails to run
// (stokaro/ptah#1631).
func lintPlanEnabledSelectors(configs map[string]lint.RuleConfig) []string {
	enabled := make([]string, 0, len(configs))
	for selector := range configs {
		if strings.TrimSpace(selector) != "" {
			enabled = append(enabled, selector)
		}
	}
	return enabled
}

// lintPlanDisabledNames lists every rule that no enabled selector covers, so
// the pass runs exactly the policy's rules.
func lintPlanDisabledNames(rules []lint.Rule, enabled []string) []string {
	var disabled []string
	for _, rule := range rules {
		covered := slices.ContainsFunc(enabled, func(selector string) bool { return lint.SelectorSelects(selector, rule.Name) })
		if !covered && !slices.Contains(disabled, rule.Name) {
			disabled = append(disabled, rule.Name)
		}
	}
	return disabled
}
