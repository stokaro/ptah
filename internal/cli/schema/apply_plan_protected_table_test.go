package schema_test

import (
	"bytes"
	"context"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/atlasschema"
	"ptah.run/internal/cli/root"
	"ptah.run/internal/envbool/envbooltest"
	"ptah.run/internal/errorkind"
)

// runApplyThroughRoot runs `ptah schema apply` from the root command. The
// PTAH_* binding is installed there, so a tree assembled from the schema
// command alone reads no environment variable and can say nothing about a
// fence that arrives through one.
func runApplyThroughRoot(args ...string) (stdout, stderr string, err error) {
	return runProtectedTableCommand("apply", args...)
}

func runProtectedTableCommand(verb string, args ...string) (stdout, stderr string, err error) {
	cmd := root.NewRootCommand()
	var out, errOut bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&errOut)
	cmd.SetArgs(append([]string{"schema", verb}, args...))
	err = cmd.Execute()
	return out.String(), errOut.String(), err
}

// saveRowsPlan saves, with no fence, the plan that renames the fixture's one
// region, and returns its path.
func (f rowsFixture) saveRowsPlan(c *qt.C) string {
	c.Helper()
	planPath := filepath.Join(f.dir, "rename-region.plan.json")
	out, err := runSchema("", "plan", "--db-url", f.dbURL, "--root-dir", f.entities, "--output", planPath)
	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	return planPath
}

// regionName reads the name the fixture's regions table holds for code.
func regionName(c *qt.C, dbPath, code string) string {
	c.Helper()
	conn, err := dbschema.ConnectToDatabase(context.Background(), "sqlite://"+dbPath)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)
	var name string
	c.Assert(conn.QueryRowContext(context.Background(),
		`SELECT name FROM regions WHERE code = ?`, code).Scan(&name), qt.IsNil)
	return name
}

// protectedTableSources are the two spellings of one fence. Each row sets
// PTAH_PROTECTED_TABLE, to an empty value where the fence is typed: a flag
// typed on the command line does not read its variable, so the typed row runs
// with no fence from the environment, whatever the shell exported.
var protectedTableSources = []struct {
	name        string
	environment string
	args        []string
	source      string
}{
	{
		name:   "typed flag",
		args:   []string{"--protected-table", "regions"},
		source: "--protected-table",
	},
	{
		name:        "environment",
		environment: "regions",
		source:      "PTAH_PROTECTED_TABLE",
	},
}

// TestSchemaApplyPlanRefusesAProtectedTable is the fence on the plan-file path.
// A saved plan records its statements, not which declared row sets they
// change, so this apply cannot decide the fence. Without the refusal it takes
// the fence and applies the plan anyway, and the row the fence names changes.
func TestSchemaApplyPlanRefusesAProtectedTable(t *testing.T) {
	for _, tc := range protectedTableSources {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			f := newRowsFixture(c)
			planPath := f.saveRowsPlan(c)
			t.Setenv("PTAH_PROTECTED_TABLE", tc.environment)

			stdout, stderr, err := runApplyThroughRoot(append([]string{
				"--db-url", f.dbURL, "--plan", planPath, "--auto-approve", "--format=json",
			}, tc.args...)...)

			c.Assert(err, qt.ErrorMatches,
				`ptah schema apply --plan cannot be combined with `+tc.source+`: `+
					`the fence is read when the plan is computed.*`,
				qt.Commentf("stderr:\n%s", stderr))
			c.Assert(err, qt.ErrorMatches, `.*ptah schema plan --protected-table.*`)
			c.Assert(decodeOneDocument[atlasschema.ApplyReport](c, stdout), qt.DeepEquals, atlasschema.ApplyReport{
				ContractVersion: atlasschema.ApplyReportContractVersion,
				Command:         atlasschema.ApplyReportCommand,
				Outcome:         atlasschema.ApplyOutcomeFailed,
				Error:           &errorkind.Report{Message: err.Error()},
			})
			c.Assert(regionName(c, f.dbPath, "NO"), qt.Equals, "Norway")
		})
	}
}

// TestSchemaApplyPlanWithoutAFenceChangesTheRow is the control for the refusal
// above: the same plan with no fence renames the region, so the row the
// refusal leaves alone is one the plan would have changed.
func TestSchemaApplyPlanWithoutAFenceChangesTheRow(t *testing.T) {
	c := qt.New(t)
	f := newRowsFixture(c)
	planPath := f.saveRowsPlan(c)
	// Unset rather than empty: an empty PTAH_PROTECTED_TABLE is refused.
	envbooltest.Unset("PTAH_PROTECTED_TABLE")(t)

	_, stderr, err := runApplyThroughRoot("--db-url", f.dbURL, "--plan", planPath, "--auto-approve")

	c.Assert(err, qt.IsNil, qt.Commentf("stderr:\n%s", stderr))
	c.Assert(regionName(c, f.dbPath, "NO"), qt.Equals, "Norge")
}

// TestSchemaApplyWithoutAPlanRefusesAProtectedTable is the control on the
// computed path: both spellings reach the fence there, and the apply refuses
// the change with the protected-table refusal rather than a usage error.
func TestSchemaApplyWithoutAPlanRefusesAProtectedTable(t *testing.T) {
	for _, tc := range protectedTableSources {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			f := newRowsFixture(c)
			t.Setenv("PTAH_PROTECTED_TABLE", tc.environment)

			stdout, stderr, err := runApplyThroughRoot(append([]string{
				"--db-url", f.dbURL, "--root-dir", f.entities, "--auto-approve", "--format=json",
			}, tc.args...)...)

			c.Assert(err, qt.ErrorMatches, `refusing to change protected table\(s\) regions: .*`,
				qt.Commentf("stderr:\n%s", stderr))
			c.Assert(decodeOneDocument[atlasschema.ApplyReport](c, stdout).Refusal, qt.DeepEquals,
				&atlasschema.Refusal{Code: atlasschema.RefusalProtectedTable, Tables: []string{"regions"}})
			c.Assert(regionName(c, f.dbPath, "NO"), qt.Equals, "Norway")
		})
	}
}

func TestSchemaApplyRefusesUnusedApprovalOptions(t *testing.T) {
	for _, test := range []struct {
		name, env, value, want string
		args                   []string
	}{
		{"approval", "PTAH_REQUIRE_APPROVAL", "true", "--require-approval requires --plan", []string{"--require-approval"}},
		{"principal", "PTAH_SIGNER", "reviewer", "--signer requires --require-approval", []string{"--signer", "reviewer"}},
		{"list", "PTAH_ALLOWED_SIGNERS", "allowed", "--allowed-signers requires --require-approval", []string{"--allowed-signers", "allowed"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			_, _, flagErr := runApplyThroughRoot(test.args...)
			c.Assert(flagErr, qt.ErrorMatches, "(?s).*"+test.want+".*")
			t.Setenv(test.env, test.value)
			_, _, envErr := runApplyThroughRoot()
			c.Assert(envErr, qt.ErrorMatches, "(?s).*"+test.want+".*")
		})
	}
}

func TestSchemaApplyRefusesSignerWithoutVerificationOfSavedPlan(t *testing.T) {
	c := qt.New(t)
	_, _, err := runApplyThroughRoot("--plan", "unsigned", "--signer", "reviewer")
	c.Assert(err, qt.ErrorMatches, "(?s).*--signer requires --require-approval.*")
}

func TestSchemaUnmatchedProtectedTable(t *testing.T) {
	for _, verb := range []string{"apply", "plan"} {
		t.Run(verb, func(t *testing.T) {
			c := qt.New(t)
			f := newRowsFixture(c)
			t.Setenv("PTAH_PROTECTED_TABLE", "region")
			stdout, stderr, err := runProtectedTableCommand(verb, "--db-url", f.dbURL, "--root-dir", f.entities, "--dry-run", "--format=json")
			c.Assert(err, qt.IsNil, qt.Commentf("%s", stderr))
			c.Assert(stderr, qt.Contains, `--protected-table "region" matched no declared row set`)
			report := decodeOneDocument[map[string]any](c, stdout)
			c.Assert(report["unmatched_protected_tables"], qt.DeepEquals, []any{"region"})
			c.Assert(regionName(c, f.dbPath, "NO"), qt.Equals, "Norway")
		})
	}
}
