package lint_test

import (
	"bytes"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/santhosh-tekuri/jsonschema/v6"

	"ptah.run/internal/cli/internal/exitcode"
	cmdlint "ptah.run/internal/cli/lint"
	migrationlint "ptah.run/migration/lint"
)

func execute(args ...string) (stdout, stderr string, err error) {
	cmd := cmdlint.NewLintCommand()
	var out, errOut bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&errOut)
	cmd.SetArgs(args)
	err = cmd.Execute()
	return out.String(), errOut.String(), err
}

func writeLintTestFile(c *qt.C, dir, name, content string) {
	c.Helper()
	c.Assert(os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600), qt.IsNil)
}

func runGit(c *qt.C, dir string, args ...string) {
	c.Helper()
	// Fixture commits must not start detached maintenance that writes into
	// .git/objects while TempDir cleanup removes the repository.
	gitArgs := append([]string{"-c", "maintenance.auto=false"}, args...)
	cmd := exec.Command("git", gitArgs...)
	cmd.Dir = dir
	output, err := cmd.CombinedOutput()
	c.Assert(err, qt.IsNil, qt.Commentf("git %s: %s", strings.Join(args, " "), strings.TrimSpace(string(output))))
}

type sarifForTest struct {
	Version string `json:"version"`
	Schema  string `json:"$schema"`
	Runs    []struct {
		Tool struct {
			Driver struct {
				Name           string             `json:"name"`
				InformationURI string             `json:"informationUri"`
				Rules          []sarifRuleForTest `json:"rules"`
			} `json:"driver"`
		} `json:"tool"`
		OriginalURIBaseIDs map[string]sarifArtifactLocationForTest `json:"originalUriBaseIds"`
		Results            []sarifResultForTest                    `json:"results"`
	} `json:"runs"`
}

type sarifRuleForTest struct {
	ID                   string                 `json:"id"`
	Name                 string                 `json:"name"`
	ShortDescription     struct{ Text string }  `json:"shortDescription"`
	DefaultConfiguration struct{ Level string } `json:"defaultConfiguration"`
}

type sarifResultForTest struct {
	RuleID              string                 `json:"ruleId"`
	RuleIndex           int                    `json:"ruleIndex"`
	Level               string                 `json:"level"`
	Message             struct{ Text string }  `json:"message"`
	Locations           []sarifLocationForTest `json:"locations"`
	PartialFingerprints map[string]string      `json:"partialFingerprints"`
}

type sarifLocationForTest struct {
	PhysicalLocation struct {
		ArtifactLocation sarifArtifactLocationForTest `json:"artifactLocation"`
		Region           struct {
			StartLine int `json:"startLine"`
		} `json:"region"`
	} `json:"physicalLocation"`
}

type sarifArtifactLocationForTest struct {
	URI       string `json:"uri"`
	URIBaseID string `json:"uriBaseId"`
}

func TestNewLintCommand_Creation(t *testing.T) {
	c := qt.New(t)

	cmd := cmdlint.NewLintCommand()

	c.Assert(cmd, qt.IsNotNil)
	c.Assert(cmd.Use, qt.Equals, "lint")
	c.Assert(cmd.Short, qt.Contains, "Lint")
}

func TestRunLint_DefaultTextKeepsNativePtahDiagnostics(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	writeLintTestFile(c, dir, "0000000001_drop.up.sql", "DROP TABLE users;\n")
	writeLintTestFile(c, dir, "0000000001_drop.down.sql", "CREATE TABLE users (id INT);\n")

	stdout, stderr, err := execute(
		"--migrations-dir", dir,
		"--dir-format", "ptah",
		"--fail-on", "none",
	)

	c.Assert(err, qt.IsNil)
	c.Assert(stderr, qt.Equals, "")
	c.Assert(stdout, qt.Contains, "DROP TABLE permanently deletes table users and every row in it")
	c.Assert(stdout, qt.Contains, "verified backup first and consider a rename-and-retire window instead")
	c.Assert(stdout, qt.Not(qt.Contains), `Dropping table "users"`)
	c.Assert(stdout, qt.Not(qt.Contains), "https://atlasgo.io/lint/analyzers")
}

// reportRulesOf collects the rule each finding reports, in order.
func reportRulesOf(findings []migrationlint.Finding) []string {
	rules := make([]string, 0, len(findings))
	for _, finding := range findings {
		rules = append(rules, finding.Rule)
	}
	return rules
}

// sarifResultMessagesOf collects each SARIF result's message text, in order.
func sarifResultMessagesOf(results []sarifResultForTest) []string {
	messages := make([]string, 0, len(results))
	for _, result := range results {
		messages = append(messages, result.Message.Text)
	}
	return messages
}

// distinctSARIFFingerprints collects the set of primary-location fingerprints
// across results.
func distinctSARIFFingerprints(results []sarifResultForTest) map[string]struct{} {
	fingerprints := make(map[string]struct{}, len(results))
	for _, result := range results {
		fingerprints[result.PartialFingerprints["primaryLocationLineHash"]] = struct{}{}
	}
	return fingerprints
}

// TestRunLint_MultiTargetDropFingerprintsEveryTable pins the SARIF consequence
// of reporting one finding per dropped table per consequence. Within a rule the
// three results share a file and a line, so their fingerprints can only differ
// through the message. Were the three to carry one shared message, GitHub code
// scanning would fold them into a single alert and two of the three destroyed
// tables would never reach the security tab.
func TestRunLint_MultiTargetDropFingerprintsEveryTable(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	writeLintTestFile(c, dir, "0000000001_init.up.sql",
		"CREATE TABLE mid (id INT);\nCREATE TABLE zeta (id INT);\nCREATE TABLE alpha (id INT);\n")
	writeLintTestFile(c, dir, "0000000001_init.down.sql", "DROP TABLE alpha;\n")
	writeLintTestFile(c, dir, "0000000002_drop.up.sql", "DROP TABLE zeta, alpha, mid;\n")
	writeLintTestFile(c, dir, "0000000002_drop.down.sql", "CREATE TABLE mid (id INT);\n")

	stdout, _, err := execute("--migrations-dir", dir, "--dir-format", "ptah", "--format", "sarif", "--fail-on", "none")

	c.Assert(err, qt.IsNil)
	assertSARIFSchemaValid(c, stdout)
	var report sarifForTest
	c.Assert(json.Unmarshal([]byte(stdout), &report), qt.IsNil)
	results := report.Runs[0].Results
	rollout := func(table string) string {
		return "dropped table breaks deployed code: dropping table " + table + " retires a name " +
			"application versions already deployed against the old schema still query, so each of them " +
			"starts failing the moment this migration commits -- a rollout break that lands even on an " +
			"empty table, which no backup mitigates; deploy code that no longer reads it first, then " +
			"drop it in a later release"
	}
	dataLoss := func(table string) string {
		return "table dropped: DROP TABLE permanently deletes table " + table + " and every row in it; " +
			"take a verified backup first and consider a rename-and-retire window instead"
	}
	c.Assert(sarifResultMessagesOf(results), qt.DeepEquals, []string{
		dataLoss("alpha"), dataLoss("mid"), dataLoss("zeta"),
		rollout("alpha"), rollout("mid"), rollout("zeta"),
	})
	// Six results, six fingerprints. The rule id is part of the fingerprint,
	// so the two consequences for one table do not fold together either.
	c.Assert(distinctSARIFFingerprints(results), qt.HasLen, 6)
}

func TestRunLint_CuratedFixtureProducesExpectedRuleHits(t *testing.T) {
	c := qt.New(t)

	stdout, _, err := execute("--migrations-dir", "testdata/bad", "--format", "json")

	// The fixture contains DS errors, so the default --fail-on=error exits 1.
	c.Assert(err, qt.IsNotNil)
	c.Assert(exitcode.Code(err, 0), qt.Equals, 1)

	var report struct {
		Failed   bool                    `json:"failed"`
		Findings []migrationlint.Finding `json:"findings"`
	}
	c.Assert(json.Unmarshal([]byte(stdout), &report), qt.IsNil)
	c.Assert(report.Failed, qt.IsTrue)

	rules := make(map[string]int)
	for _, f := range report.Findings {
		rules[f.Rule]++
	}
	for _, want := range []string{"rollout/drop-table", "destructive/drop-table", "rollout/drop-column", "destructive/drop-column", "data-dependent/alter-column-type", "rollout/rename", "file-form/missing-down", "file-form/empty-migration", "file-form/refused-file", "locking/create-index", "transaction/add-enum-value", "locking/blocking-alter-table"} {
		c.Assert(rules[want] >= 1, qt.IsTrue,
			qt.Commentf("expected at least one %s hit; got rule tally %v", want, rules))
	}
}

func TestRunLint_GitHubActionsFormatAnnotatesFileAndLine(t *testing.T) {
	c := qt.New(t)

	stdout, _, err := execute("--migrations-dir", "testdata/bad", "--format", "github-actions")

	c.Assert(err, qt.IsNotNil)
	c.Assert(exitcode.Code(err, 0), qt.Equals, 1)
	c.Assert(stdout, qt.Contains, "::error file=testdata/bad/0000000002_bad_stuff.up.sql,line=2::destructive/drop-table:")
	c.Assert(stdout, qt.Contains, "::warning file=testdata/bad/0000000002_bad_stuff.up.sql,line=10::locking/create-index:")
	c.Assert(stdout, qt.Contains, "::error file=testdata/bad/misnamed.sql::file-form/refused-file:")
}

func TestRunLint_SARIFFormat(t *testing.T) {
	c := qt.New(t)

	stdout, _, err := execute("--migrations-dir", "testdata/bad", "--format", "sarif", "--fail-on", "none")

	c.Assert(err, qt.IsNil)
	assertSARIFSchemaValid(c, stdout)
	assertGitHubCodeScanningSARIF(c, stdout)
	var report sarifForTest
	c.Assert(json.Unmarshal([]byte(stdout), &report), qt.IsNil)
	c.Assert(report.Version, qt.Equals, "2.1.0")
	c.Assert(report.Schema, qt.Equals, "https://json.schemastore.org/sarif-2.1.0.json")
	c.Assert(report.Runs, qt.HasLen, 1)
	c.Assert(report.Runs[0].Tool.Driver.Name, qt.Equals, "ptah migrations lint")
	c.Assert(report.Runs[0].Tool.Driver.Rules[0].ID, qt.Not(qt.Equals), "")
	resultsByRule := make(map[string]sarifResultForTest, len(report.Runs[0].Results))
	for _, result := range report.Runs[0].Results {
		resultsByRule[result.RuleID] = result
	}
	dropTableResult := resultsByRule["destructive/drop-table"]
	c.Assert(dropTableResult.RuleID, qt.Equals, "destructive/drop-table")
	c.Assert(dropTableResult.RuleIndex, qt.Equals, ruleIndexByID(report.Runs[0].Tool.Driver.Rules, "destructive/drop-table"))
	c.Assert(dropTableResult.Level, qt.Equals, "error")
	c.Assert(dropTableResult.Locations[0].PhysicalLocation.ArtifactLocation.URI, qt.Contains, "testdata/bad/")
	c.Assert(dropTableResult.Locations[0].PhysicalLocation.ArtifactLocation.URIBaseID, qt.Equals, "%SRCROOT%")
	c.Assert(dropTableResult.Locations[0].PhysicalLocation.Region.StartLine, qt.Equals, 2)
}

func TestRunLint_SARIFGoldenOutput(t *testing.T) {
	c := qt.New(t)

	stdout, _, err := execute("--migrations-dir", "testdata/sarif/migrations", "--format", "sarif", "--fail-on", "none")

	c.Assert(err, qt.IsNil)
	assertSARIFSchemaValid(c, stdout)
	assertGitHubCodeScanningSARIF(c, stdout)
	expected, err := os.ReadFile("testdata/sarif/expected.sarif.json")
	c.Assert(err, qt.IsNil)
	c.Assert(stdout, qt.Equals, string(expected))
}

func TestRunLint_SARIFCleanOutputValidatesForUpload(t *testing.T) {
	c := qt.New(t)

	stdout, _, err := execute("--migrations-dir", "testdata/clean", "--format", "sarif", "--fail-on", "none")

	c.Assert(err, qt.IsNil)
	assertSARIFSchemaValid(c, stdout)
	var report sarifForTest
	c.Assert(json.Unmarshal([]byte(stdout), &report), qt.IsNil)
	assertSARIFCommonGitHubFields(c, report)
	c.Assert(report.Runs[0].Tool.Driver.Rules, qt.HasLen, 0)
	c.Assert(report.Runs[0].Results, qt.HasLen, 0)
}

func TestRunLint_ConfigFileDisablesRulesAndSetsDialect(t *testing.T) {
	c := qt.New(t)

	stdout, _, err := execute("--migrations-dir", "testdata/with-config", "--format", "json")

	c.Assert(err, qt.IsNotNil, qt.Commentf("DS errors remain, so the run still fails"))
	c.Assert(exitcode.Code(err, 0), qt.Equals, 1)

	var report struct {
		Dialect  string                  `json:"dialect"`
		Findings []migrationlint.Finding `json:"findings"`
	}
	c.Assert(json.Unmarshal([]byte(stdout), &report), qt.IsNil)
	c.Assert(report.Dialect, qt.Equals, "postgres")

	for _, f := range report.Findings {
		c.Assert(f.Rule, qt.Not(qt.Contains), "file-form/",
			qt.Commentf("the file-form category is disabled by .ptah-lint.yaml; got %v", f))
		c.Assert(f.Rule, qt.Not(qt.Equals), "rollout/rename")
		c.Assert(f.Rule, qt.Not(qt.Equals), "locking/blocking-alter-table",
			qt.Commentf("dialect: postgres from the config must gate MY rules; got %v", f))
	}
}

func TestRunLint_LatestRestrictsToLatestMigrationVersions(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	writeLintTestFile(c, dir, "0000000001_old.up.sql", "DROP TABLE old_data;\n")
	writeLintTestFile(c, dir, "0000000001_old.down.sql", "CREATE TABLE old_data (id INT);\n")
	writeLintTestFile(c, dir, "0000000002_new.up.sql", "ALTER TABLE users DROP COLUMN legacy;\n")
	writeLintTestFile(c, dir, "0000000002_new.down.sql", "ALTER TABLE users ADD COLUMN legacy TEXT;\n")

	stdout, _, err := execute("--migrations-dir", dir, "--format", "json", "--fail-on", "none", "--latest", "1")

	c.Assert(err, qt.IsNil)
	var report struct {
		Findings []migrationlint.Finding `json:"findings"`
	}
	c.Assert(json.Unmarshal([]byte(stdout), &report), qt.IsNil)
	c.Assert(reportRulesOf(report.Findings), qt.DeepEquals, []string{"destructive/drop-column", "rollout/drop-column"})
	c.Assert(report.Findings[0].File, qt.Contains, "0000000002_new.up.sql")
	c.Assert(report.Findings[1].File, qt.Contains, "0000000002_new.up.sql")
}

func TestRunLint_ProjectConfigLatestRestrictsToLatestMigrationVersions(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	migrationsDir := filepath.Join(dir, "migrations")
	c.Assert(os.Mkdir(migrationsDir, 0o750), qt.IsNil)
	writeLintTestFile(c, migrationsDir, "0000000001_old.up.sql", "DROP TABLE old_data;\n")
	writeLintTestFile(c, migrationsDir, "0000000001_old.down.sql", "CREATE TABLE old_data (id INT);\n")
	writeLintTestFile(c, migrationsDir, "0000000002_new.up.sql", "ALTER TABLE users DROP COLUMN legacy;\n")
	writeLintTestFile(c, migrationsDir, "0000000002_new.down.sql", "ALTER TABLE users ADD COLUMN legacy TEXT;\n")
	c.Assert(os.WriteFile(filepath.Join(dir, "atlas.hcl"), []byte(`env "ci" {
  migration {
    dir = "file://migrations"
  }
  lint {
    latest = 1
  }
}
`), 0o600), qt.IsNil)
	originalWD, err := os.Getwd()
	c.Assert(err, qt.IsNil)
	c.Assert(os.Chdir(dir), qt.IsNil)
	defer func() {
		c.Assert(os.Chdir(originalWD), qt.IsNil)
	}()

	stdout, _, err := execute("--env", "ci", "--format", "json", "--fail-on", "none")

	c.Assert(err, qt.IsNil)
	var report struct {
		Findings []migrationlint.Finding `json:"findings"`
	}
	c.Assert(json.Unmarshal([]byte(stdout), &report), qt.IsNil)
	c.Assert(reportRulesOf(report.Findings), qt.DeepEquals, []string{"destructive/drop-column", "rollout/drop-column"})
	c.Assert(report.Findings[0].File, qt.Contains, "0000000002_new.up.sql")
	c.Assert(report.Findings[1].File, qt.Contains, "0000000002_new.up.sql")
}

func TestRunLint_ExplicitGitBaseSuppressesProjectLatest(t *testing.T) {
	c := qt.New(t)
	root := t.TempDir()
	migrationsDir := filepath.Join(root, "migrations")
	c.Assert(os.Mkdir(migrationsDir, 0o750), qt.IsNil)
	writeLintTestFile(c, migrationsDir, "1.sql", "CREATE TABLE users (id INT);\n")
	c.Assert(os.WriteFile(filepath.Join(root, "atlas.hcl"), []byte(`env "ci" {
  migration {
    dir = "file://migrations"
  }
  lint {
    latest = 1
  }
}
`), 0o600), qt.IsNil)
	t.Chdir(root)

	_, stderr, err := execute("--env", "ci", "--git-base=-unsafe")

	c.Assert(err, qt.IsNotNil)
	c.Assert(stderr, qt.Contains, `--git-base "-unsafe" is not a safe Git ref`)
	c.Assert(stderr, qt.Not(qt.Contains), "--latest and --git-base are mutually exclusive")
}

func TestRunLint_ExplicitLatestSuppressesProjectGitSelector(t *testing.T) {
	c := qt.New(t)
	root := t.TempDir()
	migrationsDir := filepath.Join(root, "migrations")
	c.Assert(os.Mkdir(migrationsDir, 0o750), qt.IsNil)
	writeLintTestFile(c, migrationsDir, "1.sql", "CREATE TABLE users (id INT);\n")
	c.Assert(os.WriteFile(filepath.Join(root, "atlas.hcl"), []byte(`env "ci" {
  migration {
    dir = "file://migrations"
  }
  lint {
    git {
      base = "-unsafe"
      dir  = "/not/a/repository"
    }
  }
}
`), 0o600), qt.IsNil)
	t.Chdir(root)

	_, _, err := execute("--env", "ci", "--latest", "1", "--format", "json", "--fail-on", "none")

	c.Assert(err, qt.IsNil)
}

func TestRunLint_GitBaseRestrictsToChangedMigrationVersions(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	migrationsDir := filepath.Join(dir, "migrations")
	c.Assert(os.Mkdir(migrationsDir, 0o750), qt.IsNil)
	runGit(c, dir, "init", "-b", "master")
	runGit(c, dir, "config", "user.email", "ptah@example.test")
	runGit(c, dir, "config", "user.name", "Ptah Test")
	runGit(c, dir, "config", "commit.gpgsign", "false")
	writeLintTestFile(c, migrationsDir, "0000000001_old.up.sql", "DROP TABLE old_data;\n")
	writeLintTestFile(c, migrationsDir, "0000000001_old.down.sql", "CREATE TABLE old_data (id INT);\n")
	runGit(c, dir, "add", ".")
	runGit(c, dir, "commit", "-m", "base")
	runGit(c, dir, "checkout", "-b", "feature")
	writeLintTestFile(c, migrationsDir, "0000000002_new.up.sql", "ALTER TABLE users DROP COLUMN legacy;\n")
	writeLintTestFile(c, migrationsDir, "0000000002_new.down.sql", "ALTER TABLE users ADD COLUMN legacy TEXT;\n")
	runGit(c, dir, "add", ".")
	runGit(c, dir, "commit", "-m", "feature")
	originalWD, err := os.Getwd()
	c.Assert(err, qt.IsNil)
	c.Assert(os.Chdir(dir), qt.IsNil)
	defer func() {
		c.Assert(os.Chdir(originalWD), qt.IsNil)
	}()

	stdout, _, err := execute("--migrations-dir", "migrations", "--format", "json", "--fail-on", "none", "--git-base", "master")

	c.Assert(err, qt.IsNil)
	var report struct {
		Findings []migrationlint.Finding `json:"findings"`
	}
	c.Assert(json.Unmarshal([]byte(stdout), &report), qt.IsNil)
	c.Assert(reportRulesOf(report.Findings), qt.DeepEquals, []string{"destructive/drop-column", "rollout/drop-column"})
	c.Assert(report.Findings[0].File, qt.Contains, "0000000002_new.up.sql")
	c.Assert(report.Findings[1].File, qt.Contains, "0000000002_new.up.sql")
}

func TestRunLint_ProjectConfigGitBaseRestrictsToChangedMigrationVersions(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	migrationsDir := filepath.Join(dir, "migrations")
	c.Assert(os.Mkdir(migrationsDir, 0o750), qt.IsNil)
	runGit(c, dir, "init", "-b", "master")
	runGit(c, dir, "config", "user.email", "ptah@example.test")
	runGit(c, dir, "config", "user.name", "Ptah Test")
	runGit(c, dir, "config", "commit.gpgsign", "false")
	writeLintTestFile(c, migrationsDir, "0000000001_old.up.sql", "DROP TABLE old_data;\n")
	writeLintTestFile(c, migrationsDir, "0000000001_old.down.sql", "CREATE TABLE old_data (id INT);\n")
	runGit(c, dir, "add", ".")
	runGit(c, dir, "commit", "-m", "base")
	runGit(c, dir, "checkout", "-b", "feature")
	writeLintTestFile(c, migrationsDir, "0000000002_new.up.sql", "ALTER TABLE users DROP COLUMN legacy;\n")
	writeLintTestFile(c, migrationsDir, "0000000002_new.down.sql", "ALTER TABLE users ADD COLUMN legacy TEXT;\n")
	c.Assert(os.WriteFile(filepath.Join(dir, "atlas.hcl"), []byte(`env "ci" {
  migration {
    dir = "file://migrations"
  }
  lint {
    git {
      base = "master"
      dir  = "."
    }
  }
}
`), 0o600), qt.IsNil)
	runGit(c, dir, "add", ".")
	runGit(c, dir, "commit", "-m", "feature")
	originalWD, err := os.Getwd()
	c.Assert(err, qt.IsNil)
	c.Assert(os.Chdir(dir), qt.IsNil)
	defer func() {
		c.Assert(os.Chdir(originalWD), qt.IsNil)
	}()

	stdout, _, err := execute("--env", "ci", "--format", "json", "--fail-on", "none")

	c.Assert(err, qt.IsNil)
	var report struct {
		Findings []migrationlint.Finding `json:"findings"`
	}
	c.Assert(json.Unmarshal([]byte(stdout), &report), qt.IsNil)
	c.Assert(reportRulesOf(report.Findings), qt.DeepEquals, []string{"destructive/drop-column", "rollout/drop-column"})
	c.Assert(report.Findings[0].File, qt.Contains, "0000000002_new.up.sql")
	c.Assert(report.Findings[1].File, qt.Contains, "0000000002_new.up.sql")
}

func TestRunLint_GitBaseRejectsUnversionedSQLFiles(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	migrationsDir := filepath.Join(dir, "migrations")
	c.Assert(os.Mkdir(migrationsDir, 0o750), qt.IsNil)
	runGit(c, dir, "init", "-b", "master")
	runGit(c, dir, "config", "user.email", "ptah@example.test")
	runGit(c, dir, "config", "user.name", "Ptah Test")
	runGit(c, dir, "config", "commit.gpgsign", "false")
	writeLintTestFile(c, migrationsDir, "0000000001_base.up.sql", "CREATE TABLE users (id INT);\n")
	writeLintTestFile(c, migrationsDir, "0000000001_base.down.sql", "DROP TABLE users;\n")
	runGit(c, dir, "add", ".")
	runGit(c, dir, "commit", "-m", "base")
	runGit(c, dir, "checkout", "-b", "feature")
	writeLintTestFile(c, migrationsDir, "misnamed.sql", "DROP TABLE users;\n")
	runGit(c, dir, "add", ".")
	runGit(c, dir, "commit", "-m", "feature")
	originalWD, err := os.Getwd()
	c.Assert(err, qt.IsNil)
	c.Assert(os.Chdir(dir), qt.IsNil)
	defer func() {
		c.Assert(os.Chdir(originalWD), qt.IsNil)
	}()

	_, stderr, err := execute("--migrations-dir", "migrations", "--git-base", "master")

	c.Assert(err, qt.IsNotNil)
	c.Assert(stderr, qt.Contains, "--git-base requires versioned migration files")
	c.Assert(stderr, qt.Contains, "migrations/misnamed.sql")
}

func TestRunLint_GitBaseHonorsExplicitAtlasDirFormat(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	migrationsDir := filepath.Join(dir, "migrations")
	c.Assert(os.Mkdir(migrationsDir, 0o750), qt.IsNil)
	runGit(c, dir, "init", "-b", "master")
	runGit(c, dir, "config", "user.email", "ptah@example.test")
	runGit(c, dir, "config", "user.name", "Ptah Test")
	runGit(c, dir, "config", "commit.gpgsign", "false")
	writeLintTestFile(c, migrationsDir, "1_base.sql", "CREATE TABLE users (id INT);\n")
	runGit(c, dir, "add", ".")
	runGit(c, dir, "commit", "-m", "base")
	runGit(c, dir, "checkout", "-b", "feature")
	writeLintTestFile(c, migrationsDir, "2_drop_users.sql", "DROP TABLE users;\n")
	runGit(c, dir, "add", ".")
	runGit(c, dir, "commit", "-m", "feature")
	originalWD, err := os.Getwd()
	c.Assert(err, qt.IsNil)
	c.Assert(os.Chdir(dir), qt.IsNil)
	defer func() {
		c.Assert(os.Chdir(originalWD), qt.IsNil)
	}()

	stdout, _, err := execute("--migrations-dir", "migrations", "--dir-format", "atlas", "--git-base", "master")

	c.Assert(err, qt.IsNotNil)
	c.Assert(stdout, qt.Contains, "destructive/drop-table")
	c.Assert(stdout, qt.Contains, "migrations/2_drop_users.sql")
	c.Assert(stdout, qt.Not(qt.Contains), "migrations/1_base.sql")
}

func TestRunLint_GitBaseRejectsOptionShapedRef(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	writeLintTestFile(c, dir, "0000000001_base.up.sql", "CREATE TABLE users (id INT);\n")

	_, stderr, err := execute("--migrations-dir", dir, "--git-base=-c")

	c.Assert(err, qt.IsNotNil)
	c.Assert(stderr, qt.Contains, `--git-base "-c" is not a safe Git ref`)
}

func TestRunLint_ProjectConfigGitBaseRejectsOptionShapedRef(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	migrationsDir := filepath.Join(dir, "migrations")
	c.Assert(os.Mkdir(migrationsDir, 0o750), qt.IsNil)
	writeLintTestFile(c, migrationsDir, "0000000001_base.up.sql", "CREATE TABLE users (id INT);\n")
	c.Assert(os.WriteFile(filepath.Join(dir, "atlas.hcl"), []byte(`env "ci" {
  migration {
    dir = "file://migrations"
  }
  lint {
    git {
      base = "-c"
      dir  = "."
    }
  }
}
`), 0o600), qt.IsNil)
	originalWD, err := os.Getwd()
	c.Assert(err, qt.IsNil)
	c.Assert(os.Chdir(dir), qt.IsNil)
	defer func() {
		c.Assert(os.Chdir(originalWD), qt.IsNil)
	}()

	_, stderr, err := execute("--env", "ci")

	c.Assert(err, qt.IsNotNil)
	c.Assert(stderr, qt.Contains, `--git-base "-c" is not a safe Git ref`)
}

func TestRunLint_LatestRejectsZero(t *testing.T) {
	c := qt.New(t)

	_, stderr, err := execute("--migrations-dir", "testdata/clean", "--latest", "0")

	c.Assert(err, qt.IsNotNil)
	c.Assert(stderr, qt.Contains, "--latest must be greater than zero")
}

func TestRunLint_LatestRejectsUnversionedSQLFiles(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	writeLintTestFile(c, dir, "0000000002_new.up.sql", "CREATE TABLE users (id INT);\n")
	writeLintTestFile(c, dir, "0000000002_new.down.sql", "DROP TABLE users;\n")
	writeLintTestFile(c, dir, "misnamed.sql", "DROP TABLE hidden;\n")

	_, stderr, err := execute("--migrations-dir", dir, "--latest", "1")

	c.Assert(err, qt.IsNotNil)
	c.Assert(stderr, qt.Contains, "--latest requires versioned migration files")
	c.Assert(stderr, qt.Contains, "misnamed.sql")
}

func TestRunLint_LatestHonorsExplicitAtlasDirFormat(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	writeLintTestFile(c, dir, "1_init.sql", "CREATE TABLE users (id INT);\n")
	writeLintTestFile(c, dir, "2_drop_users.sql", "DROP TABLE users;\n")

	stdout, _, err := execute("--migrations-dir", dir, "--dir-format", "atlas", "--latest", "1")

	c.Assert(err, qt.IsNotNil)
	c.Assert(stdout, qt.Contains, "destructive/drop-table")
	c.Assert(stdout, qt.Contains, "2_drop_users.sql")
	c.Assert(stdout, qt.Not(qt.Contains), "1_init.sql")
}

func TestRunLint_ProjectConfigDisablesRulesAndSetsDialect(t *testing.T) {
	c := qt.New(t)
	badDir, err := filepath.Abs("testdata/bad")
	c.Assert(err, qt.IsNil)
	dir := t.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, "ptah.yaml"), []byte(`lint:
  dialect: postgres
  disabled-rules:
    - file-form
`), 0o600), qt.IsNil)
	originalWD, err := os.Getwd()
	c.Assert(err, qt.IsNil)
	c.Assert(os.Chdir(dir), qt.IsNil)
	defer func() {
		c.Assert(os.Chdir(originalWD), qt.IsNil)
	}()

	stdout, _, err := execute("--migrations-dir", badDir, "--format", "json")

	c.Assert(err, qt.IsNotNil, qt.Commentf("DS errors remain, so the run still fails"))
	c.Assert(exitcode.Code(err, 0), qt.Equals, 1)

	var report struct {
		Dialect  string                  `json:"dialect"`
		Findings []migrationlint.Finding `json:"findings"`
	}
	c.Assert(json.Unmarshal([]byte(stdout), &report), qt.IsNil)
	c.Assert(report.Dialect, qt.Equals, "postgres")
	for _, f := range report.Findings {
		c.Assert(f.Rule, qt.Not(qt.Contains), "file-form/",
			qt.Commentf("the MF family is disabled by ptah.yaml; got %v", f))
		c.Assert(f.Rule, qt.Not(qt.Equals), "locking/blocking-alter-table",
			qt.Commentf("dialect: postgres from ptah.yaml must gate MY rules; got %v", f))
	}
}

func TestRunLint_AtlasProjectConfigDestructivePolicyDowngradesSeverity(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	migrationsDir := filepath.Join(dir, "migrations")
	c.Assert(os.Mkdir(migrationsDir, 0o750), qt.IsNil)
	writeLintTestFile(c, migrationsDir, "0000000001_drop_column.up.sql", "ALTER TABLE users DROP COLUMN legacy;\n")
	writeLintTestFile(c, migrationsDir, "0000000001_drop_column.down.sql", "ALTER TABLE users ADD COLUMN legacy TEXT;\n")
	c.Assert(os.WriteFile(filepath.Join(dir, "atlas.hcl"), []byte(`env "ci" {
  migration {
    dir = "file://migrations"
  }
  lint {
    destructive {
      error = false
    }
  }
}
`), 0o600), qt.IsNil)
	originalWD, err := os.Getwd()
	c.Assert(err, qt.IsNil)
	c.Assert(os.Chdir(dir), qt.IsNil)
	defer func() {
		c.Assert(os.Chdir(originalWD), qt.IsNil)
	}()

	stdout, _, err := execute("--env", "ci", "--format", "json")

	c.Assert(err, qt.IsNil)
	var report struct {
		Findings []migrationlint.Finding `json:"findings"`
	}
	c.Assert(json.Unmarshal([]byte(stdout), &report), qt.IsNil)
	// The policy downgrades the destructive rule it names. rollout/drop-column is not in
	// that family and keeps the severity it was registered with.
	c.Assert(reportRulesOf(report.Findings), qt.DeepEquals, []string{"destructive/drop-column", "rollout/drop-column"})
	c.Assert(report.Findings[1].Severity, qt.Equals, migrationlint.SeverityWarning)
}

func TestRunLint_AtlasProjectConfigConcurrentIndexPolicyRaisesSeverity(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	migrationsDir := filepath.Join(dir, "migrations")
	c.Assert(os.Mkdir(migrationsDir, 0o750), qt.IsNil)
	writeLintTestFile(c, migrationsDir, "0000000001_index.up.sql", "CREATE INDEX user_email_idx ON users (email);\n")
	writeLintTestFile(c, migrationsDir, "0000000001_index.down.sql", "DROP INDEX user_email_idx;\n")
	c.Assert(os.WriteFile(filepath.Join(dir, "atlas.hcl"), []byte(`env "ci" {
  lint {
    concurrent_index {
      error = true
    }
  }
}
`), 0o600), qt.IsNil)
	originalWD, err := os.Getwd()
	c.Assert(err, qt.IsNil)
	c.Assert(os.Chdir(dir), qt.IsNil)
	defer func() {
		c.Assert(os.Chdir(originalWD), qt.IsNil)
	}()

	stdout, _, err := execute("--env", "ci", "--migrations-dir", migrationsDir, "--dialect", "postgres", "--format", "json", "--fail-on", "none")

	c.Assert(err, qt.IsNil)
	var report struct {
		Findings []migrationlint.Finding `json:"findings"`
	}
	c.Assert(json.Unmarshal([]byte(stdout), &report), qt.IsNil)
	// The down file's blocking DROP INDEX is reported too (stokaro/ptah#997),
	// and the concurrent_index policy family does not cover locking/drop-index, so its
	// severity stays at the rule default while locking/create-index is raised.
	severityByRule := make(map[string]migrationlint.Severity, len(report.Findings))
	for _, finding := range report.Findings {
		severityByRule[finding.Rule] = finding.Severity
	}
	c.Assert(severityByRule, qt.DeepEquals, map[string]migrationlint.Severity{
		"locking/create-index": migrationlint.SeverityError,
		"locking/drop-index":   migrationlint.SeverityWarning,
	})
}

func TestRunLint_AtlasProjectConfigPolicyAffectsSARIFLevels(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	migrationsDir := filepath.Join(dir, "migrations")
	c.Assert(os.Mkdir(migrationsDir, 0o750), qt.IsNil)
	writeLintTestFile(c, migrationsDir, "0000000001_policy_levels.up.sql", `ALTER TABLE users DROP COLUMN legacy;
CREATE INDEX user_email_idx ON users (email);
`)
	writeLintTestFile(c, migrationsDir, "0000000001_policy_levels.down.sql", `DROP INDEX user_email_idx;
ALTER TABLE users ADD COLUMN legacy TEXT;
`)
	c.Assert(os.WriteFile(filepath.Join(dir, "atlas.hcl"), []byte(`env "ci" {
  lint {
    destructive {
      error = false
    }
    concurrent_index {
      error = true
    }
  }
}
`), 0o600), qt.IsNil)
	originalWD, err := os.Getwd()
	c.Assert(err, qt.IsNil)
	c.Assert(os.Chdir(dir), qt.IsNil)
	defer func() {
		c.Assert(os.Chdir(originalWD), qt.IsNil)
	}()

	stdout, _, err := execute("--env", "ci", "--migrations-dir", migrationsDir, "--dialect", "postgres", "--format", "sarif", "--fail-on", "none")

	c.Assert(err, qt.IsNil)
	var report sarifForTest
	c.Assert(json.Unmarshal([]byte(stdout), &report), qt.IsNil)
	run := report.Runs[0]
	rulesByID := make(map[string]sarifRuleForTest, len(run.Tool.Driver.Rules))
	for _, rule := range run.Tool.Driver.Rules {
		rulesByID[rule.ID] = rule
	}
	c.Assert(rulesByID["destructive/drop-column"].DefaultConfiguration.Level, qt.Equals, "warning")
	c.Assert(rulesByID["locking/create-index"].DefaultConfiguration.Level, qt.Equals, "error")
	// Keyed by rule rather than by position: the down file's blocking DROP
	// INDEX is now a result too (stokaro/ptah#997), and it sorts ahead of the
	// up file's results.
	levelByRule := make(map[string]string, len(run.Results))
	for _, result := range run.Results {
		levelByRule[result.RuleID] = result.Level
	}
	c.Assert(levelByRule, qt.DeepEquals, map[string]string{
		"rollout/drop-column":     "warning",
		"destructive/drop-column": "warning",
		"locking/create-index":    "error",
		"locking/drop-index":      "warning",
	})
}

func TestRunLint_ConfigRuleSeverityAndExclude(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	write := func(name, content string) {
		path := filepath.Join(dir, filepath.FromSlash(name))
		c.Assert(os.MkdirAll(filepath.Dir(path), 0o750), qt.IsNil)
		c.Assert(os.WriteFile(path, []byte(content), 0o600), qt.IsNil)
	}
	write(migrationlint.ConfigFileName, `rules:
  destructive/drop-column:
    severity: warning
    exclude:
      - legacy/**
`)
	write("legacy/0000000001_legacy.up.sql", "ALTER TABLE users DROP COLUMN old_legacy;\n")
	write("legacy/0000000001_legacy.down.sql", "ALTER TABLE users ADD COLUMN old_legacy TEXT;\n")
	write("main/0000000002_main.up.sql", "ALTER TABLE users DROP COLUMN old_main;\n")
	write("main/0000000002_main.down.sql", "ALTER TABLE users ADD COLUMN old_main TEXT;\n")

	stdout, _, err := execute("--migrations-dir", dir, "--format", "json")

	c.Assert(err, qt.IsNil)
	var report struct {
		Findings []migrationlint.Finding `json:"findings"`
	}
	c.Assert(json.Unmarshal([]byte(stdout), &report), qt.IsNil)
	// The exclusion names destructive/drop-column, so the legacy path is excluded for that rule
	// alone and rollout/drop-column still reports there.
	c.Assert(reportRulesOf(report.Findings), qt.DeepEquals, []string{"rollout/drop-column", "destructive/drop-column", "rollout/drop-column"})
	c.Assert(report.Findings[2].Severity, qt.Equals, migrationlint.SeverityWarning)
	c.Assert(report.Findings[2].File, qt.Contains, "main/0000000002_main.up.sql")
}

// TestRunLint_SeverityDecidesTheExitCode pins the whole severity vocabulary
// against the one thing it governs.
//
// stokaro/ptah#1633 added `info` because a rule was either loud enough to fail
// or absent from the report, with nothing in between -- which is what a team
// needs to introduce a rule to a repository that still violates it. The three
// rows are the vocabulary, and the exit code is the only axis that separates
// them: all three REPORT, and only `error` gates.
//
// The exit code is asserted rather than inferred from the finding count,
// because "reported and not gated" is exactly the pair a severity level is for.
func TestRunLint_SeverityDecidesTheExitCode(t *testing.T) {
	tests := []struct {
		name     string
		severity migrationlint.Severity
		wantExit int
	}{
		{name: "info reports and does not gate", severity: migrationlint.SeverityInfo, wantExit: 0},
		{name: "warning reports and does not gate", severity: migrationlint.SeverityWarning, wantExit: 0},
		{name: "error reports and gates", severity: migrationlint.SeverityError, wantExit: 1},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir := t.TempDir()
			c.Assert(os.WriteFile(
				filepath.Join(dir, migrationlint.ConfigFileName),
				[]byte("rules:\n  destructive/drop-table:\n    severity: "+string(test.severity)+"\n"),
				0o600,
			), qt.IsNil)
			c.Assert(os.WriteFile(
				filepath.Join(dir, "0000000001_drop.up.sql"),
				[]byte("DROP TABLE users;\n"),
				0o600,
			), qt.IsNil)

			stdout, stderr, err := execute("--migrations-dir", dir, "--format", "json")

			c.Assert(exitcode.Code(err, 0), qt.Equals, test.wantExit)
			var report struct {
				Findings []migrationlint.Finding `json:"findings"`
			}
			// A gating run writes its report to stderr and a passing one to
			// stdout, which is the same choice `ptah migrations lint` makes for
			// a caller piping the report somewhere. The row still reads the
			// report either way: "reported and not gated" needs both halves.
			c.Assert(json.Unmarshal([]byte(reportStream(stdout, stderr)), &report), qt.IsNil)
			// The fixture also trips file-form/missing-down (a migration with no down file), so
			// the destructive/drop-table finding is selected rather than assumed to be the only
			// one. Adding a down file would silence file-form/missing-down and take destructive/drop-table's
			// second statement with it.
			dropped := findingForRule(c, report.Findings, "destructive/drop-table")
			c.Assert(dropped.Severity, qt.Equals, test.severity)
		})
	}
}

// sarifLevelForRule returns the level of the one SARIF result for a rule,
// failing when the report carries none. Selecting inside a loop in the test
// body would let a report with no such result assert nothing at all.
func sarifLevelForRule(c *qt.C, report sarifForTest, code string) string {
	c.Helper()
	levels := make([]string, 0, 1)
	for _, run := range report.Runs {
		for _, result := range run.Results {
			if result.RuleID == code {
				levels = append(levels, result.Level)
			}
		}
	}
	c.Assert(levels, qt.HasLen, 1, qt.Commentf("results: %+v", report.Runs))
	return levels[0]
}

// reportStream picks whichever stream carried the JSON report.
func reportStream(stdout, stderr string) string {
	if strings.TrimSpace(stdout) != "" {
		return stdout
	}
	return stderr
}

// findingForRule returns the one finding for a rule code, failing when the
// report carries none or more than one.
func findingForRule(c *qt.C, findings []migrationlint.Finding, code string) migrationlint.Finding {
	c.Helper()
	matched := make([]migrationlint.Finding, 0, 1)
	for _, finding := range findings {
		if finding.Rule == code {
			matched = append(matched, finding)
		}
	}
	c.Assert(matched, qt.HasLen, 1, qt.Commentf("report: %+v", findings))
	return matched[0]
}

// TestRunLint_InfoSeverityIsASARIFNote pins the other half of what the level
// means. SARIF has a rank below "warning" and a finding nothing should act on
// is what it is for; collapsing info into "warning" would put an advisory
// result at the same level as one asking for review, which is the distinction
// the level was added to make (stokaro/ptah#1633).
func TestRunLint_InfoSeverityIsASARIFNote(t *testing.T) {
	tests := []struct {
		name     string
		severity migrationlint.Severity
		want     string
	}{
		{name: "info is a note", severity: migrationlint.SeverityInfo, want: "note"},
		{name: "warning stays a warning", severity: migrationlint.SeverityWarning, want: "warning"},
		{name: "error stays an error", severity: migrationlint.SeverityError, want: "error"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir := t.TempDir()
			c.Assert(os.WriteFile(
				filepath.Join(dir, migrationlint.ConfigFileName),
				[]byte("rules:\n  destructive/drop-table:\n    severity: "+string(test.severity)+"\n"),
				0o600,
			), qt.IsNil)
			c.Assert(os.WriteFile(
				filepath.Join(dir, "0000000001_drop.up.sql"),
				[]byte("DROP TABLE users;\n"),
				0o600,
			), qt.IsNil)

			stdout, _, err := execute("--migrations-dir", dir, "--format", "sarif", "--fail-on", "none")

			c.Assert(err, qt.IsNil)
			var report sarifForTest
			c.Assert(json.Unmarshal([]byte(stdout), &report), qt.IsNil)
			c.Assert(report.Runs, qt.HasLen, 1)
			c.Assert(sarifLevelForRule(c, report, "destructive/drop-table"), qt.Equals, test.want)
		})
	}
}

// TestRunLint_UnknownSeverityIsStillRefused is the control for the table above.
// Adding a level must not turn the vocabulary into "anything goes": a value
// nothing understands is a configuration error, and refusing it at exit 2 is
// what tells the operator their file does not say what they think it says.
func TestRunLint_UnknownSeverityIsStillRefused(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	c.Assert(os.WriteFile(
		filepath.Join(dir, migrationlint.ConfigFileName),
		[]byte("rules:\n  destructive/drop-table:\n    severity: informational\n"),
		0o600,
	), qt.IsNil)

	_, stderr, err := execute("--migrations-dir", dir)

	c.Assert(exitcode.Code(err, 0), qt.Equals, 2)
	c.Assert(stderr, qt.Contains, `unsupported severity "informational"`)
}

func TestRunLint_MalformedExclusionGlobFailsBeforeAnalysis(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	c.Assert(os.WriteFile(
		filepath.Join(dir, migrationlint.ConfigFileName),
		[]byte("rules:\n  destructive/drop-table:\n    exclude:\n      - '[legacy/**'\n"),
		0o600,
	), qt.IsNil)
	c.Assert(os.WriteFile(
		filepath.Join(dir, "0000000001_create_users.up.sql"),
		[]byte("CREATE TABLE users (id INTEGER PRIMARY KEY);\n"),
		0o600,
	), qt.IsNil)
	c.Assert(os.WriteFile(
		filepath.Join(dir, "0000000001_create_users.down.sql"),
		[]byte("DROP TABLE users;\n"),
		0o600,
	), qt.IsNil)

	stdout, stderr, err := execute("--migrations-dir", dir)

	c.Assert(exitcode.Code(err, 0), qt.Equals, 2)
	c.Assert(stdout, qt.Equals, "")
	c.Assert(stderr, qt.Contains, `rule destructive/drop-table has invalid exclude pattern "[legacy/**": syntax error in pattern`)
}

func TestRunLint_FailOnThresholds(t *testing.T) {
	c := qt.New(t)

	// none: findings are reported but the exit code stays zero.
	stdout, _, err := execute("--migrations-dir", "testdata/bad", "--fail-on", "none")
	c.Assert(err, qt.IsNil)
	c.Assert(stdout, qt.Contains, "destructive/drop-table")

	// any: even warning-only runs fail. Disable the destructive error rules and keep
	// warnings; the exit code must still be 1.
	_, _, err = execute("--migrations-dir", "testdata/bad", "--fail-on", "any", "--disable", "destructive")
	c.Assert(err, qt.IsNotNil)
	c.Assert(exitcode.Code(err, 0), qt.Equals, 1)

	// error (default): warnings alone do not fail. misnamed.sql is an error
	// too, file-form/refused-file, since the migrator refuses the directory for it.
	stdout, _, err = execute("--migrations-dir", "testdata/bad", "--disable", "destructive", "--disable", "file-form/refused-file")
	c.Assert(err, qt.IsNil)
	c.Assert(stdout, qt.Contains, "locking/create-index")
}

func TestRunLint_InvalidFlagValuesExitCode2(t *testing.T) {
	c := qt.New(t)

	_, stderr, err := execute("--migrations-dir", "testdata/bad", "--format", "yaml")
	c.Assert(exitcode.Code(err, 0), qt.Equals, 2)
	c.Assert(stderr, qt.Contains, "invalid --format")

	_, stderr, err = execute("--migrations-dir", "testdata/bad", "--fail-on", "sometimes")
	c.Assert(exitcode.Code(err, 0), qt.Equals, 2)
	c.Assert(stderr, qt.Contains, "invalid --fail-on")

	_, stderr, err = execute("--migrations-dir", "testdata/bad", "--dialect", "otherdb")
	c.Assert(exitcode.Code(err, 0), qt.Equals, 2)
	c.Assert(stderr, qt.Contains, "invalid --dialect")
	c.Assert(stderr, qt.Contains, "clickhouse")
	c.Assert(stderr, qt.Contains, "yugabytedb")

	stdout, _, err := execute("--migrations-dir", "testdata/clean", "--dialect", "clickhouse")
	c.Assert(err, qt.IsNil)
	c.Assert(stdout, qt.Contains, "No lint findings.")

	_, stderr, err = execute("--migrations-dir", "testdata/does-not-exist")
	c.Assert(exitcode.Code(err, 0), qt.Equals, 2)
	c.Assert(stderr, qt.Contains, "migrations directory testdata/does-not-exist")

	_, stderr, err = execute("--migrations-dir", "testdata/bad", "--lint-config", "testdata/nope.yaml")
	c.Assert(exitcode.Code(err, 0), qt.Equals, 2)
	c.Assert(stderr, qt.Contains, "lint config")

	_, stderr, err = execute("--migrations-dir", "testdata/bad", "--lint-config", "testdata/invalid-dialect.yaml")
	c.Assert(exitcode.Code(err, 0), qt.Equals, 2)
	c.Assert(stderr, qt.Contains, `unsupported lint dialect "otherdb"`)

	_, stderr, err = execute("--migrations-dir", "testdata/bad", "--no-such-flag")
	c.Assert(exitcode.Code(err, 0), qt.Equals, 2)
	c.Assert(stderr, qt.Contains, "unknown flag")

	// Positional arguments would silently lint the default --migrations-dir instead of
	// what the user pointed at — a silent false negative in CI.
	_, stderr, err = execute("testdata/bad")
	c.Assert(exitcode.Code(err, 0), qt.Equals, 2)
	c.Assert(stderr, qt.Contains, "unexpected positional arguments")
}

func TestRunLint_LocalSourceValidationPrecedence(t *testing.T) {
	c := qt.New(t)
	root := t.TempDir()
	missingDir := filepath.Join(root, "missing")
	validDir := filepath.Join(root, "valid")
	c.Assert(os.Mkdir(validDir, 0o700), qt.IsNil)
	invalidMetadataDir := filepath.Join(root, "invalid-metadata")
	c.Assert(os.Mkdir(invalidMetadataDir, 0o700), qt.IsNil)
	writeLintTestFile(c, invalidMetadataDir, "ATLAS.SUM", "metadata\n")

	tests := []struct {
		name string
		args []string
		want string
	}{
		{
			name: "dialect before directory",
			args: []string{"--migrations-dir", missingDir, "--dialect", "otherdb"},
			want: "invalid --dialect",
		},
		{
			name: "positional arguments before directory",
			args: []string{"--migrations-dir", missingDir, "unexpected"},
			want: "unexpected positional arguments",
		},
		{
			name: "directory before directory format",
			args: []string{"--migrations-dir", missingDir, "--dir-format", "custom"},
			want: "migrations directory",
		},
		{
			name: "directory format before dev url",
			args: []string{
				"--migrations-dir", validDir,
				"--dir-format", "custom",
				"--dev-url", "postgres://localhost/dev",
			},
			want: `unknown migration directory format "custom"`,
		},
		{
			name: "dev url before directory capture",
			args: []string{
				"--migrations-dir", invalidMetadataDir,
				"--dev-url", "db2://localhost/dev",
			},
			want: `unsupported --dev-url dialect "db2://localhost/dev"`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			_, stderr, err := execute(test.args...)

			c.Assert(exitcode.Code(err, 0), qt.Equals, 2)
			c.Assert(stderr, qt.Contains, test.want)
		})
	}
}

func TestRunLint_ExplicitEmptyDialectOverridesConfig(t *testing.T) {
	c := qt.New(t)

	// The config sets dialect: postgres; an explicit --dialect "" must win
	// and re-enable the MY family.
	stdout, _, err := execute("--migrations-dir", "testdata/with-config", "--format", "json", "--dialect", "")

	c.Assert(err, qt.IsNotNil)
	c.Assert(exitcode.Code(err, 0), qt.Equals, 1)

	var report struct {
		Dialect  string                  `json:"dialect"`
		Findings []migrationlint.Finding `json:"findings"`
	}
	c.Assert(json.Unmarshal([]byte(stdout), &report), qt.IsNil)
	c.Assert(report.Dialect, qt.Equals, "")

	rules := make(map[string]int)
	for _, f := range report.Findings {
		rules[f.Rule]++
	}
	c.Assert(rules["locking/blocking-alter-table"] >= 1, qt.IsTrue,
		qt.Commentf("explicit empty --dialect runs every rule; got tally %v", rules))
}

func TestRunLint_JSONReportsEmptyFindingsAsArray(t *testing.T) {
	c := qt.New(t)

	stdout, _, err := execute("--migrations-dir", "testdata/clean", "--format", "json")

	c.Assert(err, qt.IsNil)
	c.Assert(stdout, qt.Contains, `"findings": []`,
		qt.Commentf("an empty findings list must serialize as [], not null; got: %s", stdout))
}

func assertSARIFSchemaValid(c *qt.C, data string) {
	c.Helper()

	compiler := jsonschema.NewCompiler()
	compiler.DefaultDraft(jsonschema.Draft4)
	compiler.AssertFormat()
	schema, err := compiler.Compile("testdata/sarif/sarif-schema-2.1.0.json")
	c.Assert(err, qt.IsNil)
	doc, err := jsonschema.UnmarshalJSON(strings.NewReader(data))
	c.Assert(err, qt.IsNil)
	c.Assert(schema.Validate(doc), qt.IsNil)
}

func assertGitHubCodeScanningSARIF(c *qt.C, data string) {
	c.Helper()

	var report sarifForTest
	c.Assert(json.Unmarshal([]byte(data), &report), qt.IsNil)
	assertSARIFCommonGitHubFields(c, report)
	run := report.Runs[0]
	c.Assert(run.Tool.Driver.Rules, qt.Not(qt.HasLen), 0)

	rulesByID := make(map[string]sarifRuleForTest, len(run.Tool.Driver.Rules))
	for _, rule := range run.Tool.Driver.Rules {
		c.Assert(rule.ID, qt.Not(qt.Equals), "")
		c.Assert(rule.Name, qt.Not(qt.Equals), "")
		c.Assert(rule.ShortDescription.Text, qt.Not(qt.Equals), "")
		c.Assert(validSARIFLevel(rule.DefaultConfiguration.Level), qt.IsTrue,
			qt.Commentf("unexpected defaultConfiguration.level for rule %s", rule.ID))
		rulesByID[rule.ID] = rule
	}

	for _, result := range run.Results {
		c.Assert(result.RuleID, qt.Not(qt.Equals), "")
		c.Assert(rulesByID[result.RuleID].ID, qt.Equals, result.RuleID)
		c.Assert(result.RuleIndex >= 0 && result.RuleIndex < len(run.Tool.Driver.Rules), qt.IsTrue)
		c.Assert(run.Tool.Driver.Rules[result.RuleIndex].ID, qt.Equals, result.RuleID)
		c.Assert(validSARIFLevel(result.Level), qt.IsTrue,
			qt.Commentf("unexpected level for result %s", result.RuleID))
		c.Assert(result.Message.Text, qt.Not(qt.Equals), "")
		c.Assert(result.Locations, qt.Not(qt.HasLen), 0)
		location := result.Locations[0].PhysicalLocation
		c.Assert(location.ArtifactLocation.URI, qt.Not(qt.Equals), "")
		c.Assert(strings.HasPrefix(location.ArtifactLocation.URI, "/"), qt.IsFalse)
		c.Assert(strings.HasPrefix(location.ArtifactLocation.URI, "file:"), qt.IsFalse)
		c.Assert(location.ArtifactLocation.URIBaseID, qt.Equals, "%SRCROOT%")
		c.Assert(location.Region.StartLine, qt.Not(qt.Equals), 0)
		c.Assert(result.PartialFingerprints["primaryLocationLineHash"], qt.Not(qt.Equals), "")
	}
}

func assertSARIFCommonGitHubFields(c *qt.C, report sarifForTest) {
	c.Helper()

	c.Assert(report.Version, qt.Equals, "2.1.0")
	c.Assert(report.Schema, qt.Equals, "https://json.schemastore.org/sarif-2.1.0.json")
	c.Assert(report.Runs, qt.HasLen, 1)
	run := report.Runs[0]
	c.Assert(run.Tool.Driver.Name, qt.Not(qt.Equals), "")
	c.Assert(run.Tool.Driver.InformationURI, qt.Not(qt.Equals), "")
	c.Assert(run.OriginalURIBaseIDs["%SRCROOT%"].URI, qt.Equals, "file:///")
}

func ruleIndexByID(rules []sarifRuleForTest, id string) int {
	for i, rule := range rules {
		if rule.ID == id {
			return i
		}
	}
	return -1
}

func validSARIFLevel(level string) bool {
	switch level {
	case "none", "note", "warning", "error":
		return true
	default:
		return false
	}
}

// writeDropFixture writes one migration that drops a table, which reports
// destructive/drop-table (destructive/drop-table) and rollout/drop-table (rollout/drop-table).
func writeDropFixture(c *qt.C) string {
	dir := c.TempDir()
	writeLintTestFile(c, dir, "0000000001_drop.up.sql", "DROP TABLE users;\n")
	writeLintTestFile(c, dir, "0000000001_drop.down.sql", "CREATE TABLE users (id INT);\n")
	return dir
}

// TestRunLint_TextAndJSONCarryTheRuleName reads the Ptah name, the only
// identifier a finding carries, in both report formats.
func TestRunLint_TextAndJSONCarryTheRuleName(t *testing.T) {
	c := qt.New(t)
	dir := writeDropFixture(c)

	text, _, err := execute("--migrations-dir", dir, "--dir-format", "ptah", "--fail-on", "none")
	c.Assert(err, qt.IsNil)
	jsonOut, _, err := execute("--migrations-dir", dir, "--dir-format", "ptah", "--fail-on", "none", "--format", "json")
	c.Assert(err, qt.IsNil)

	var report struct {
		Findings []migrationlint.Finding `json:"findings"`
	}
	c.Assert(json.Unmarshal([]byte(jsonOut), &report), qt.IsNil)
	var rules []string
	for _, finding := range report.Findings {
		rules = append(rules, finding.Rule)
	}
	c.Assert(text, qt.Contains, "0000000001_drop.up.sql:1 [error] destructive/drop-table: DROP TABLE permanently deletes")
	c.Assert(rules, qt.DeepEquals, []string{"destructive/drop-table", "rollout/drop-table"})
	c.Assert(jsonOut, qt.Contains, `"rule": "destructive/drop-table"`)
}

// TestRunLint_DisableByName disables by Ptah name and by category, from the
// flag and from the policy file.
func TestRunLint_DisableByName(t *testing.T) {
	rows := []struct {
		name   string
		args   []string
		policy string
		want   []string
	}{
		{name: "a name on the flag", args: []string{"--disable", "destructive/drop-table"}, policy: "{}\n", want: []string{"rollout/drop-table"}},
		{name: "a category on the flag", args: []string{"--disable", "rollout"}, policy: "{}\n", want: []string{"destructive/drop-table"}},
		{name: "a name in disabled-rules", policy: "disabled-rules: [rollout/drop-table]\n", want: []string{"destructive/drop-table"}},
		{name: "a category in disabled-rules", policy: "disabled-rules: [destructive/]\n", want: []string{"rollout/drop-table"}},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			dir := writeDropFixture(c)
			writeLintTestFile(c, dir, migrationlint.ConfigFileName, row.policy)

			stdout, _, err := execute(append([]string{"--migrations-dir", dir, "--dir-format", "ptah", "--fail-on", "none", "--format", "json"}, row.args...)...)

			c.Assert(err, qt.IsNil)
			var report struct {
				Findings []migrationlint.Finding `json:"findings"`
			}
			c.Assert(json.Unmarshal([]byte(stdout), &report), qt.IsNil)
			c.Assert(reportRulesOf(report.Findings), qt.DeepEquals, row.want)
		})
	}
}

// TestRunLint_DisableByName_FailurePath refuses a name migration lint does not
// have, at exit 2, before reporting anything.
func TestRunLint_DisableByName_FailurePath(t *testing.T) {
	c := qt.New(t)
	dir := writeDropFixture(c)

	stdout, stderr, err := execute("--migrations-dir", dir, "--dir-format", "ptah", "--disable", "destructive/drop")

	c.Assert(exitcode.Code(err, 0), qt.Equals, 2)
	c.Assert(reportStream(stdout, stderr), qt.Contains,
		`rule selector "destructive/drop" is not the name of a migration lint rule; `+
			`a name is a category and a rule joined by a slash, such as locking/add-foreign-key`)
}

func TestRunLint_SARIFCommandFailure(t *testing.T) {
	for _, tt := range []struct {
		name   string
		args   []string
		reason string
	}{
		{name: "missing directory", args: []string{"--migrations-dir", "testdata/does-not-exist"}, reason: "migrations directory testdata/does-not-exist"},
		{name: "invalid threshold", args: []string{"--fail-on", "bogus"}, reason: "invalid --fail-on"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			stdout, stderr, err := execute(append([]string{"--format", "sarif"}, tt.args...)...)
			c.Assert(exitcode.Code(err, 0), qt.Equals, 2)
			c.Assert(stdout, qt.Equals, "")
			assertSARIFSchemaValid(c, stderr)
			var report struct {
				Runs []struct {
					Invocations []struct {
						ExecutionSuccessful *bool `json:"executionSuccessful"`
						Notifications       []struct {
							Message struct {
								Text string `json:"text"`
							} `json:"message"`
						} `json:"toolExecutionNotifications"`
					} `json:"invocations"`
				} `json:"runs"`
			}
			c.Assert(json.Unmarshal([]byte(stderr), &report), qt.IsNil)
			c.Assert(report.Runs, qt.HasLen, 1)
			c.Assert(report.Runs[0].Invocations, qt.HasLen, 1)
			invocation := report.Runs[0].Invocations[0]
			c.Assert(invocation.ExecutionSuccessful, qt.IsNotNil)
			c.Assert(*invocation.ExecutionSuccessful, qt.IsFalse)
			c.Assert(invocation.Notifications, qt.HasLen, 1)
			c.Assert(invocation.Notifications[0].Message.Text, qt.Contains, tt.reason)
		})
	}
}

func TestOracleMigrationAfterProcedure(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	writeLintTestFile(c, dir, "0000000001_change.up.sql", `CREATE OR REPLACE PROCEDURE p AS
 BEGIN
   UPDATE orders SET note = 'x';
 END;
 /
 DROP TABLE orders;
 ALTER TABLE customers DROP (note);
 ALTER TABLE products RENAME COLUMN code TO sku;
 ALTER TABLE items MODIFY (note NOT NULL);
 UNREADABLE EXAMPLE;
 `)
	out, _, err := execute("--migrations-dir", dir, "--dialect", "oracle")
	c.Assert(exitcode.Code(err, 0), qt.Equals, 1, qt.Commentf("%s", out))
	for _, rule := range []string{":6 [error] destructive/drop-table", ":7 [error] destructive/drop-column", ":8 [warning] rollout/rename", ":10 [info] coverage/unparsed-statement"} {
		c.Assert(out, qt.Contains, rule)
	}
}
