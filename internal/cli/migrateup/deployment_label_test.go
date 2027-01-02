package migrateup_test

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/root"
	"ptah.run/internal/deploymentreport"
	"ptah.run/internal/ocireferrers"
	"ptah.run/internal/ociregistrytest"
)

// labeledRun is what one invocation of the shipped command tree printed.
type labeledRun struct {
	stdout string
	stderr string
	code   int
}

func runPtahTree(c *qt.C, args ...string) labeledRun {
	c.Helper()
	cmd := root.NewRootCommand()
	var stdout, stderr bytes.Buffer
	cmd.SetOut(&stdout)
	cmd.SetErr(&stderr)
	code := root.RunContext(c.Context(), cmd, args...)
	return labeledRun{stdout: stdout.String(), stderr: stderr.String(), code: code}
}

// publishedMigrations pushes one migration directory to a registry of its own
// and returns the reference of it.
func publishedMigrations(c *qt.C) string {
	c.Helper()
	c.Setenv("DOCKER_CONFIG", c.TempDir())
	c.Setenv("PTAH_OCI_CONFIG", filepath.Join(c.TempDir(), "registries.json"))
	c.Setenv("PTAH_OCI_CREDENTIAL_STORE", "file")
	registry := ociregistrytest.Start(c, "acme/app-migrations")
	registry.EnableIndex()
	dir := c.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, "0000000001_users.up.sql"), []byte("CREATE TABLE users (id INTEGER PRIMARY KEY);\n"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "0000000001_users.down.sql"), []byte("DROP TABLE users;\n"), 0o600), qt.IsNil)
	reference := registry.Reference("v1")
	push := runPtahTree(c, "migrations", "push", reference, "--migrations-dir", dir, "--plain-http")
	c.Assert(push.code, qt.Equals, 0, qt.Commentf("%s%s", push.stdout, push.stderr))
	return reference
}

func deploymentReferrers(c *qt.C, reference string) []ocireferrers.Record {
	c.Helper()
	listed := runPtahTree(c, "oci", "referrers", reference, "--type", "deployment", "--format", "json", "--plain-http")
	c.Assert(listed.code, qt.Equals, 0, qt.Commentf("%s", listed.stderr))
	var records []ocireferrers.Record
	c.Assert(json.Unmarshal([]byte(listed.stdout), &records), qt.IsNil)
	return records
}

func deploymentDocument(c *qt.C, reference, digest string) map[string]any {
	c.Helper()
	fetched := runPtahTree(c, "oci", "fetch", reference, "--digest", digest, "--plain-http")
	c.Assert(fetched.code, qt.Equals, 0, qt.Commentf("%s", fetched.stderr))
	var document map[string]any
	c.Assert(json.Unmarshal([]byte(fetched.stdout), &document), qt.IsNil)
	return document
}

// Two environments apply one digest, so both reports are attached to the same
// artifact, and the listing says which report belongs to which environment.
func TestMigrateUpDeploymentLabelNamesEachReport_HappyPath(t *testing.T) {
	c := qt.New(t)
	reference := publishedMigrations(c)
	for _, label := range []string{"staging", "prod-eu_1"} {
		up := runPtahTree(c, "migrations", "up",
			"--db-url", "sqlite://"+filepath.Join(c.TempDir(), "target.db"),
			"--migrations-dir", reference, "--plain-http", "--deployment-label", label)
		c.Assert(up.code, qt.Equals, 0, qt.Commentf("%s%s", up.stdout, up.stderr))
	}

	labels := make(map[string]any)
	for _, record := range deploymentReferrers(c, reference) {
		annotated := record.Annotations[deploymentreport.LabelAnnotation]
		labels[annotated] = deploymentDocument(c, reference, record.Digest)["deployment_label"]
	}
	text := runPtahTree(c, "oci", "referrers", reference, "--type", "deployment", "--plain-http")

	c.Assert(labels, qt.DeepEquals, map[string]any{"staging": "staging", "prod-eu_1": "prod-eu_1"})
	c.Assert(text.code, qt.Equals, 0)
	c.Assert(text.stdout, qt.Contains, "SIZE\tDEPLOYMENT LABEL\n")
	c.Assert(text.stdout, qt.Contains, "\tstaging\n")
	c.Assert(text.stdout, qt.Contains, "\tprod-eu_1\n")
}

// A run without the flag writes no label, and the env the run selected is not
// taken for one: an env name is free text the project chose for its own files.
func TestMigrateUpWithoutDeploymentLabelRecordsNone_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		args []string
	}{
		{name: "no env"},
		{name: "a selected env", args: []string{"--env", "prod"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			reference := publishedMigrations(c)
			config := filepath.Join(c.TempDir(), "ptah.yaml")
			c.Assert(os.WriteFile(config, []byte("env:\n  prod:\n    migration:\n      tx_mode: file\n"), 0o600), qt.IsNil)
			args := append([]string{
				"migrations", "up", "--config", config,
				"--db-url", "sqlite://" + filepath.Join(c.TempDir(), "target.db"),
				"--migrations-dir", reference, "--plain-http",
			}, test.args...)

			up := runPtahTree(c, args...)

			c.Assert(up.code, qt.Equals, 0, qt.Commentf("%s%s", up.stdout, up.stderr))
			records := deploymentReferrers(c, reference)
			c.Assert(records, qt.HasLen, 1)
			_, annotated := records[0].Annotations[deploymentreport.LabelAnnotation]
			c.Assert(annotated, qt.IsFalse)
			_, written := deploymentDocument(c, reference, records[0].Digest)["deployment_label"]
			c.Assert(written, qt.IsFalse)
			text := runPtahTree(c, "oci", "referrers", reference, "--plain-http")
			c.Assert(text.stdout, qt.Not(qt.Contains), "DEPLOYMENT LABEL")
		})
	}
}

// A label that could carry a secret or an address is refused before the run
// opens the database, and the refusal does not repeat the value.
func TestMigrateUpDeploymentLabelFormat_FailurePath(t *testing.T) {
	tests := []struct {
		name  string
		label string
	}{
		{name: "a URL", label: "postgres://db/app"},
		{name: "a host name", label: "db.internal"},
		{name: "an access key", label: "AKIA" + "IOSFODNN7EXAMPLE"},
		{name: "a long token", label: "a0123456789abcdef0123456789abcdef"},
		{name: "a space", label: "prod eu"},
		{name: "a digit first", label: "1prod"},
		{name: "a trailing line break", label: "eu\n"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dbPath := filepath.Join(c.TempDir(), "refused.db")

			out, err := runUp("--db-url", "sqlite://"+dbPath, "--migrations-dir", "oci://127.0.0.1:1/acme/app:v1",
				"--deployment-label", test.label)

			c.Assert(err, qt.ErrorIs, deploymentreport.ErrInvalidReport)
			c.Assert(err, qt.ErrorMatches, `--deployment-label: .*a deployment label is a lowercase letter.*`)
			c.Assert(out+err.Error(), qt.Not(qt.Contains), test.label)
			_, statErr := os.Stat(dbPath)
			c.Assert(statErr, qt.ErrorIs, os.ErrNotExist)
		})
	}
}

// A typed label no report can carry is refused rather than dropped.
func TestMigrateUpDeploymentLabelWithNoReport_FailurePath(t *testing.T) {
	tests := []struct {
		name      string
		args      []string
		wantError string
	}{
		{
			name:      "the report is turned off",
			args:      []string{"--skip-report"},
			wantError: `--deployment-label names the deployment report, and --skip-report attaches none`,
		},
		{
			name:      "a local directory",
			wantError: `--deployment-label names the deployment report of an OCI migration artifact, and --migrations-dir .* is not one`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dbPath := filepath.Join(c.TempDir(), "refused.db")
			args := append([]string{
				"--db-url", "sqlite://" + dbPath, "--migrations-dir", writeUpMigrations(t), "--deployment-label", "prod",
			}, test.args...)

			_, err := runUp(args...)

			c.Assert(err, qt.ErrorMatches, test.wantError)
			_, statErr := os.Stat(dbPath)
			c.Assert(statErr, qt.ErrorIs, os.ErrNotExist)
		})
	}
}

// The variable is set for a whole job, which can also run a local directory,
// so there it labels the reports that exist and refuses nothing else.
func TestMigrateUpDeploymentLabelVariable(t *testing.T) {
	t.Run("a local directory runs", func(t *testing.T) {
		c := qt.New(t)
		c.Setenv("PTAH_DEPLOYMENT_LABEL", "prod")

		run := runPtahTree(c, "migrations", "up",
			"--db-url", "sqlite://"+filepath.Join(c.TempDir(), "local.db"), "--migrations-dir", writeUpMigrations(t))

		c.Assert(run.code, qt.Equals, 0, qt.Commentf("%s%s", run.stdout, run.stderr))
	})

	t.Run("a registry artifact carries it", func(t *testing.T) {
		c := qt.New(t)
		reference := publishedMigrations(c)
		c.Setenv("PTAH_DEPLOYMENT_LABEL", "prod")

		run := runPtahTree(c, "migrations", "up",
			"--db-url", "sqlite://"+filepath.Join(c.TempDir(), "remote.db"), "--migrations-dir", reference, "--plain-http")

		c.Assert(run.code, qt.Equals, 0, qt.Commentf("%s%s", run.stdout, run.stderr))
		records := deploymentReferrers(c, reference)
		c.Assert(records, qt.HasLen, 1)
		c.Assert(records[0].Annotations[deploymentreport.LabelAnnotation], qt.Equals, "prod")
	})

	t.Run("a malformed value names the variable", func(t *testing.T) {
		c := qt.New(t)
		c.Setenv("PTAH_DEPLOYMENT_LABEL", "https://prod.example")

		run := runPtahTree(c, "migrations", "up",
			"--db-url", "sqlite://"+filepath.Join(c.TempDir(), "bad.db"), "--migrations-dir", writeUpMigrations(t))

		c.Assert(run.code, qt.Not(qt.Equals), 0)
		c.Assert(run.stderr, qt.Contains, "PTAH_DEPLOYMENT_LABEL")
		c.Assert(run.stderr, qt.Not(qt.Contains), "prod.example")
	})
}
