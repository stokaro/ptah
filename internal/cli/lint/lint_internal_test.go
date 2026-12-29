package lint

// White-box testing required: these tests verify the command's pre-resolution
// precedence and immutable snapshot handoff before report construction.

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/config/projectconfig"
	"ptah.run/engine/builtin"
	"ptah.run/internal/migrationlintreport"
	"ptah.run/migration/migrationfile"
)

func TestPrepareReportOptions_PresentEmptyDirSuppressesDefault(t *testing.T) {
	c := qt.New(t)
	cfg, err := projectconfig.ParsePtah([]byte("migration:\n  dir: \"\"\n"), "ptah.yaml", "")
	c.Assert(err, qt.IsNil)
	cmd := NewLintCommand()

	got, provenance, err := prepareReportOptions(
		cmd,
		migrationlintreport.Options{Dir: "oci://"},
		cfg,
		sourceOptions{attach: true},
	)

	c.Assert(err, qt.ErrorMatches, "--attach requires an OCI migration source")
	c.Assert(got, qt.DeepEquals, migrationlintreport.Options{})
	c.Assert(provenance, qt.IsNil)
}

func TestPrepareReportOptions_CapturesLocalDirectoryBeforeBuild(t *testing.T) {
	c := qt.New(t)
	root := t.TempDir()
	dir := filepath.Join(root, "migrations")
	c.Assert(os.Mkdir(dir, 0o700), qt.IsNil)
	c.Assert(
		os.WriteFile(
			filepath.Join(dir, "1_drop.sql"),
			[]byte("DROP TABLE original;\n"),
			0o600,
		),
		qt.IsNil,
	)
	cmd := NewLintCommand()
	// The command's context carries the run's provider selection; this run
	// selects none, as an invocation with no provider configuration does.
	cmd.SetContext(t.Context())
	c.Assert(cmd.Flags().Set("migrations-dir", dir), qt.IsNil)

	got, provenance, err := prepareReportOptions(
		cmd,
		migrationlintreport.Options{
			Dir:       dir,
			DirFormat: string(migrationfile.DirFormatAtlas),
			FailOn:    migrationlintreport.FailOnNone,
			Changed: migrationlintreport.ChangedOptions{
				Dir:       true,
				DirFormat: true,
			},
		},
		projectconfig.Config{},
		sourceOptions{},
	)
	c.Assert(err, qt.IsNil)
	c.Assert(provenance, qt.IsNil)

	c.Assert(os.Rename(dir, filepath.Join(root, "captured")), qt.IsNil)
	c.Assert(os.Mkdir(dir, 0o700), qt.IsNil)
	c.Assert(
		os.WriteFile(
			filepath.Join(dir, "1_create.sql"),
			[]byte("CREATE TABLE replacement (id INTEGER);\n"),
			0o600,
		),
		qt.IsNil,
	)

	got.Runtime, err = builtin.New()
	c.Assert(err, qt.IsNil)
	report, err := migrationlintreport.Build(c.Context(), got, projectconfig.Config{})

	c.Assert(err, qt.IsNil)
	// The captured directory is what was analyzed, so both findings name the
	// table the original file dropped rather than the replacement's.
	c.Assert(report.Findings, qt.HasLen, 2)
	c.Assert(report.Findings[0].Rule, qt.Equals, "destructive/drop-table")
	c.Assert(report.Findings[0].Context.Subjects[0].Name, qt.Equals, "original")
	c.Assert(report.Findings[1].Rule, qt.Equals, "rollout/drop-table")
	c.Assert(report.Findings[1].Context.Subjects[0].Name, qt.Equals, "original")
}

func TestPrepareReportOptions_ExplicitDirWinsPresentEmptyConfig(t *testing.T) {
	c := qt.New(t)
	cfg, err := projectconfig.ParsePtah([]byte("migration:\n  dir: \"\"\n"), "ptah.yaml", "")
	c.Assert(err, qt.IsNil)
	cmd := NewLintCommand()
	c.Assert(cmd.Flags().Set("migrations-dir", "oci://"), qt.IsNil)

	got, provenance, err := prepareReportOptions(
		cmd,
		migrationlintreport.Options{Dir: "oci://"},
		cfg,
		sourceOptions{attach: true},
	)

	c.Assert(err, qt.ErrorMatches, "invalid OCI reference: invalid reference: missing registry or repository")
	c.Assert(got, qt.DeepEquals, migrationlintreport.Options{})
	c.Assert(provenance, qt.IsNil)
}
