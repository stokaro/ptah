package atlas_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/atlas"
	"ptah.run/internal/envbool/envbooltest"
)

// scanPolicyEnv turns the scan on, keeps it off the network and clears the
// variables that name a policy.
func scanPolicyEnv(c *qt.C) {
	c.Helper()
	c.Setenv(securityScanVar, "1")
	c.Setenv("PTAH_ADVISORY_SOURCE", "bundled")
	for _, name := range []string{
		"PTAH_URL", "PTAH_DB_URL", "PTAH_FAIL_ON", "PTAH_FAIL_SEVERITY", "PTAH_MIN_SEVERITY", "PTAH_IGNORE",
	} {
		envbooltest.Unset(name)(c)
	}
}

// scanProject writes atlas.hcl into the working directory: global at the top of
// the file, and an env named e over a SQLite database that holds security.
func scanProject(c *qt.C, global, security string) {
	c.Helper()
	dir := c.TempDir()
	c.Chdir(dir)
	c.Assert(os.WriteFile("atlas.hcl", []byte(global+`
env "e" {
  url = "sqlite://`+filepath.ToSlash(filepath.Join(dir, "scan.db"))+`"
`+security+`
}
`), 0o600), qt.IsNil)
}

// severityFloor reads the floor the report says it was narrowed with.
func severityFloor(c *qt.C, stdout string) string {
	c.Helper()
	var document struct {
		Targets []struct {
			Filter struct {
				MinSeverity string `json:"min_severity"`
			} `json:"filter"`
		} `json:"targets"`
	}
	c.Assert(json.Unmarshal([]byte(stdout), &document), qt.IsNil, qt.Commentf("%s", stdout))
	c.Assert(document.Targets, qt.HasLen, 1)
	return document.Targets[0].Filter.MinSeverity
}

// The level of --min-severity and of the security block reaches the report as
// the CVSS rating it stands for. The flag replaces the level the block sets for
// every check, and the level of the cve check still holds where it is higher.
func TestCompatSecurityScan_MinSeverity_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		global   string
		security string
		variable string
		args     []string
		want     string
	}{
		{name: "nothing", want: ""},
		{name: "NORMAL", args: []string{"--min-severity", "NORMAL"}, want: "low"},
		{name: "ELEVATED", args: []string{"--min-severity=ELEVATED"}, want: "medium"},
		{name: "HIGH", args: []string{"--min-severity", "HIGH"}, want: "high"},
		{name: "CRITICAL", args: []string{"--min-severity", "CRITICAL"}, want: "critical"},
		{name: "the last occurrence", args: []string{"--min-severity", "HIGH", "--min-severity", "ELEVATED"}, want: "medium"},
		{name: "a level of the env", security: `security { min_severity = ELEVATED }`, want: "medium"},
		{name: "a level written as a string", security: `security { min_severity = "HIGH" }`, want: "high"},
		{name: "a level of the cve check", security: "security {\n  cve { min_severity = HIGH }\n}", want: "high"},
		{name: "the higher of both", security: "security {\n  min_severity = CRITICAL\n  cve { min_severity = HIGH }\n}", want: "critical"},
		{name: "a level of the file", global: `security { min_severity = HIGH }`, want: "high"},
		{name: "the env over the file", global: `security { min_severity = HIGH }`, security: `security { min_severity = NORMAL }`, want: "low"},
		{
			name: "an env block that sets another attribute", global: `security { min_severity = HIGH }`,
			security: `security { fail_on = CRITICAL }`, want: "high",
		},
		{
			name: "the flag over the block", security: `security { min_severity = CRITICAL }`,
			args: []string{"--min-severity", "ELEVATED"}, want: "medium",
		},
		{
			name: "the flag under the cve check", security: "security {\n  min_severity = NORMAL\n  cve { min_severity = HIGH }\n}",
			args: []string{"--min-severity", "ELEVATED"}, want: "high",
		},
		{name: "the native variable alone", variable: "critical", want: "critical"},
		{name: "the block over the native variable", security: `security { min_severity = ELEVATED }`, variable: "critical", want: "medium"},
		{name: "the flag over the native variable", variable: "critical", args: []string{"--min-severity", "ELEVATED"}, want: "medium"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			scanPolicyEnv(c)
			scanProject(c, test.global, test.security)
			c.Setenv("PTAH_MIN_SEVERITY", test.variable)
			args := append([]string{"security", "scan", "--env", "e", "--format", "{{ json . }}"}, test.args...)

			got := runTree(atlas.NewCompatCommand("atlas"), args...)

			c.Assert(got.code, qt.Equals, 0, qt.Commentf("%s", got.stderr))
			c.Assert(severityFloor(c, got.stdout), qt.Equals, test.want)
		})
	}
}

// SQLite has no reviewed advisories, so its report is incomplete and holds no
// finding: the native default policy fails it, and a run that gates on findings
// passes it.
func TestCompatSecurityScan_FailurePolicyOverAnIncompleteReport(t *testing.T) {
	tests := []struct {
		name     string
		security string
		variable string
		args     []string
		want     int
	}{
		{name: "no level", want: 0},
		{name: "no level and a separator with nothing behind it", args: []string{"--"}, want: 0},
		{name: "a level", args: []string{"--fail-on", "NORMAL"}, want: 0},
		{name: "a level of the env", security: `security { fail_on = NORMAL }`, want: 0},
		{name: "the native variable alone", variable: "both", want: 1},
		{name: "a level over the native variable", variable: "both", args: []string{"--fail-on", "NORMAL"}, want: 0},
		{name: "a level of the env over the native variable", variable: "both", security: `security { fail_on = NORMAL }`, want: 0},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			scanPolicyEnv(c)
			scanProject(c, "", test.security)
			c.Setenv("PTAH_FAIL_ON", test.variable)

			got := runTree(atlas.NewCompatCommand("atlas"), append([]string{"security", "scan", "--env", "e"}, test.args...)...)

			c.Assert(got.code, qt.Equals, test.want, qt.Commentf("%s%s", got.stdout, got.stderr))
		})
	}
}

// A database that could not be scanned fails the run although findings do not.
func TestCompatSecurityScan_UnreadableDatabaseFailsWithoutALevel_FailurePath(t *testing.T) {
	c := qt.New(t)
	scanPolicyEnv(c)

	got := runTree(atlas.NewCompatCommand("atlas"), "security", "scan", "--url", "postgres://127.0.0.1:1/none?sslmode=disable")

	c.Assert(got.code, qt.Equals, 1)
	c.Assert(got.stdout, qt.Contains, "SCAN ERROR: database connection failed\n")
}

// An ID named on the command line, in the variable and in the file is one ID:
// the native command refuses a repeated one.
func TestCompatSecurityScan_IgnoreJoinsEverySource_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		variable string
		args     []string
	}{
		{name: "repeated flags", args: []string{"--ignore", "CVE-2099-10001", "--ignore", "CVE-2099-10002"}},
		{name: "one flag with commas", args: []string{"--ignore", "CVE-2099-10001, CVE-2099-10002"}},
		{name: "the variable", variable: "CVE-2099-10001,CVE-2099-10002"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			scanPolicyEnv(c)
			scanProject(c, "", "security {\n  cve { ignore = [\"CVE-2099-10002\", \"CVE-2099-10003\"] }\n}")
			c.Setenv("PTAH_IGNORE", test.variable)

			got := runTree(atlas.NewCompatCommand("atlas"), append([]string{"security", "scan", "--env", "e"}, test.args...)...)

			c.Assert(got.code, qt.Equals, 0, qt.Commentf("%s", got.stderr))
			c.Assert(got.stderr, qt.Equals, "")
		})
	}
}

// A level that does not read is refused by the command that reads the block,
// with the place it was written.
func TestCompatSecurityScan_MalformedBlock_FailurePath(t *testing.T) {
	tests := []struct {
		name     string
		security string
		want     string
	}{
		{
			name: "min_severity", security: `security { min_severity = "MEDIUM" }`,
			want: `Error: atlas.hcl security at atlas.hcl:4: min_severity: unknown severity level "MEDIUM": expected NORMAL, ELEVATED, HIGH or CRITICAL` + "\n",
		},
		{
			name: "fail_on", security: `security { fail_on = "high" }`,
			want: `Error: atlas.hcl security at atlas.hcl:4: fail_on: unknown severity level "high": expected NORMAL, ELEVATED, HIGH or CRITICAL` + "\n",
		},
		{
			name: "the cve check", security: "security {\n  cve { min_severity = \"x\" }\n}",
			want: `Error: atlas.hcl security at atlas.hcl:4: cve.min_severity: unknown severity level "x": expected NORMAL, ELEVATED, HIGH or CRITICAL` + "\n",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			scanPolicyEnv(c)
			scanProject(c, "", test.security)

			got := runTree(atlas.NewCompatCommand("atlas"), "security", "scan", "--env", "e")

			c.Assert(got, qt.Equals, compatRun{stderr: test.want, code: 1})
		})
	}
}

// Ptah sends no notification, so the block that asks for one is reported. Its
// body names values only a scan has, which must not stop the file from loading.
func TestCompatSecurityScan_NotifyIsReportedAsIgnored(t *testing.T) {
	c := qt.New(t)
	scanPolicyEnv(c)
	scanProject(c, "", `security {
  fail_on = HIGH
  notify {
    on = [FINDINGS, FAILURE]
    http "slack" {
      url  = "https://example.invalid/hook"
      body = jsonencode({ text = "${scan.count} issues" })
    }
  }
}`)

	got := runTree(atlas.NewCompatCommand("atlas"), "security", "scan", "--env", "e")

	c.Assert(got.code, qt.Equals, 0, qt.Commentf("%s", got.stderr))
	c.Assert(got.stderr, qt.Contains, "notify")
	c.Assert(got.stderr, qt.Contains, "has no effect")
}
