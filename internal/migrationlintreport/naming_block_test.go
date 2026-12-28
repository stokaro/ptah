package migrationlintreport_test

import (
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/config/projectconfig"
	"ptah.run/internal/migrationlintreport"
	migrationlint "ptah.run/migration/lint"
	"ptah.run/migration/migrationfile"
)

// buildWithProjectNaming runs a lint report over one migration with the
// project config a `lint { naming ... }` block would have produced, and the
// `.ptah-lint.yaml` beside the migration when one is given.
func buildWithProjectNaming(
	c *qt.C, sql, policy string, naming *projectconfig.LintNamingConfig,
) (migrationlintreport.Report, error) {
	c.Helper()
	fsys := fstest.MapFS{"1_init.sql": {Data: []byte(sql)}}
	if policy != "" {
		fsys[migrationlint.ConfigFileName] = &fstest.MapFile{Data: []byte(policy)}
	}
	return migrationlintreport.Build(c.TB.Context(), migrationlintreport.Options{
		Runtime:   selectedRuntime(c),
		Dir:       "unused",
		FS:        fsys,
		DirFormat: string(migrationfile.DirFormatAtlas),
		Dialect:   "postgres",
		FailOn:    migrationlintreport.FailOnNone,
		Changed:   migrationlintreport.ChangedOptions{Dialect: true},
	}, projectconfig.Config{Lint: projectconfig.LintConfig{Naming: naming}})
}

// TestBuild_ProjectNamingBlockReachesTheRules is the end-to-end assertion for
// the project-file spelling: the Atlas naming block reaches the six rules,
// `error = true` is their severity, and a kind's own pattern wins.
func TestBuild_ProjectNamingBlockReachesTheRules(t *testing.T) {
	c := qt.New(t)

	report, err := buildWithProjectNaming(c, "CREATE TABLE Invoices (id int);\nCREATE INDEX invoices_id ON Invoices (id);\n", "",
		&projectconfig.LintNamingConfig{
			Match:   "^[a-z_]+$",
			Message: "lower snake case",
			Error:   true,
			Index:   &projectconfig.LintNamingPattern{Match: "^idx_", Message: "prefix with idx_"},
		})

	c.Assert(err, qt.IsNil)
	c.Assert(messagesOf(report, "naming/table-name"), qt.DeepEquals, []string{"table name Invoices does not match the naming convention ^[a-z_]+$: lower snake case"})
	c.Assert(messagesOf(report, "naming/index-name"), qt.DeepEquals, []string{"index name invoices_id does not match the naming convention ^idx_: prefix with idx_"})
	c.Assert(severitiesOf(report, "naming/table-name"), qt.DeepEquals, []migrationlint.Severity{migrationlint.SeverityError})
}

// TestBuild_PolicyFileNamingWinsOverTheProjectBlock: the merge keeps the
// precedence `rules` entries have, so the file beside the migrations decides.
func TestBuild_PolicyFileNamingWinsOverTheProjectBlock(t *testing.T) {
	c := qt.New(t)

	report, err := buildWithProjectNaming(c, "CREATE TABLE Invoices (id int);\n",
		"naming:\n  match: '^[A-Z][a-z]+$'\n",
		&projectconfig.LintNamingConfig{Match: "^[a-z_]+$", Error: true})

	c.Assert(err, qt.IsNil)
	c.Assert(messagesOf(report, "naming/table-name"), qt.HasLen, 0)
	c.Assert(messagesOf(report, "naming/column-name"), qt.DeepEquals, []string{"column name id does not match the naming convention ^[A-Z][a-z]+$"})
}

func TestBuild_WithoutANamingBlockTheRulesStaySilent(t *testing.T) {
	c := qt.New(t)

	report, err := buildWithProjectNaming(c, "CREATE TABLE Invoices (Id int);\n", "", nil)

	c.Assert(err, qt.IsNil)
	c.Assert(messagesOf(report, "naming/table-name"), qt.HasLen, 0)
	c.Assert(messagesOf(report, "naming/column-name"), qt.HasLen, 0)
}

func TestBuild_CombinesDisabledRulesFromBothFilesAndFlags(t *testing.T) {
	c := qt.New(t)
	report, err := migrationlintreport.Build(c.Context(), migrationlintreport.Options{
		Runtime: selectedRuntime(c),
		Dir:     "unused",
		FS: fstest.MapFS{
			"1_drop.sql":                 {Data: []byte("DROP TABLE widgets;\nCREATE INDEX idx_id ON t (id);\n")},
			migrationlint.ConfigFileName: {Data: []byte("disabled-rules: [rollout/drop-table]\n")},
		},
		DirFormat: string(migrationfile.DirFormatAtlas),
		Disabled:  []string{"locking/create-index"},
		FailOn:    migrationlintreport.FailOnNone,
	}, projectconfig.Config{Lint: projectconfig.LintConfig{Dialect: "postgres", DisabledRules: []string{"destructive/drop-table"}}})

	c.Assert(err, qt.IsNil)
	c.Assert(report.DisabledRules, qt.ContentEquals, []string{"destructive/drop-table", "rollout/drop-table", "locking/create-index"})
	c.Assert(messagesOf(report, "destructive/drop-table"), qt.HasLen, 0)
	c.Assert(messagesOf(report, "rollout/drop-table"), qt.HasLen, 0)
	c.Assert(messagesOf(report, "locking/create-index"), qt.HasLen, 0)
}
