package migrationlintreport

import (
	"context"
	"os"
	"strings"

	"ptah.run/catalog"
	"ptah.run/config/projectconfig"
	"ptah.run/internal/fsnapshot"
	"ptah.run/internal/sqlscript"
	"ptah.run/migration/lint"
)

// Desired runs the project's naming and declared rules over one complete
// schema. Migration-only checks apply only when the policy selects them.
func Desired(ctx context.Context, opts Options, project projectconfig.Config, db *catalog.Database, statements []string) ([]lint.Finding, error) {
	if option := project.Lint.UnsupportedAnalyzerOption; option != "" {
		return nil, unsupportedOption(option)
	}
	cfg, err := loadEffectiveConfig(opts, project, os.DirFS("."))
	if err != nil {
		return nil, err
	}
	rules, err := lint.Rules(opts.Runtime)
	if err != nil {
		return nil, err
	}
	for _, rule := range rules {
		if strings.HasPrefix(rule.Name, "naming/") {
			continue
		}
		if _, enabled := cfg.Rules[rule.Name]; !enabled {
			cfg.DisabledRules = append(cfg.DisabledRules, rule.Name)
		}
	}
	const file = "0001_desired.up.sql"
	var sql strings.Builder
	for _, statement := range statements {
		sql.WriteString(sqlscript.WithBatchEnd(opts.Dialect, statement))
		sql.WriteByte('\n')
	}
	source, err := fsnapshot.FromFiles(map[string][]byte{file: []byte(sql.String())})
	if err != nil {
		return nil, err
	}
	return lint.LintFS(ctx, opts.Runtime, source, lint.Options{
		Dialect:         opts.Dialect,
		Naming:          cfg.Naming,
		Disabled:        cfg.DisabledRules,
		RuleConfigs:     cfg.Rules,
		DatabaseChanges: map[string]lint.DatabaseChange{file: lint.CompareObjects(nil, db)},
	})
}
