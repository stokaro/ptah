//go:build integration

package providercli_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
)

// scannedTarget is what the JSON of `db vulnerabilities` says about a target.
type scannedTarget struct {
	Applicability string `json:"applicability"`
	Inventory     struct {
		Product string `json:"product"`
	} `json:"inventory"`
	Assessments []struct {
		ID     string `json:"id"`
		Status string `json:"status"`
	} `json:"assessments"`
}

// scan runs `db vulnerabilities` against the devdb fixture with environment
// and returns the one target of its report. The scan reads no source but the
// provider's.
func scan(c *qt.C, environment ...string) scannedTarget {
	c.Helper()
	f := newProviderCLI(c, fixtureSpec(c, "devdb", environment...))
	stdout, stderr, code := executeProviderCLI(c.Context(), []string{"db", "vulnerabilities", "--provider-config", f.manifestPath, "--db-url", f.address,
		"--advisory-source", "bundled", "--format", "json", "--fail-on", "none"})
	c.Assert(code, qt.Equals, 0, qt.Commentf("%s", stderr))
	var report struct {
		Targets []scannedTarget `json:"targets"`
	}
	c.Assert(json.Unmarshal([]byte(stdout), &report), qt.IsNil, qt.Commentf("%s", stdout))
	c.Assert(report.Targets, qt.HasLen, 1)
	return report.Targets[0]
}

// A provider says what a scan of its engine can assess: a server it reviews
// advisories for, one it does not, or none at all, as for an engine that runs
// inside the provider's process. Without a word from the provider the target
// is unassessed.
func TestProviderVulnerabilityScanApplicability(t *testing.T) {
	for _, test := range []struct {
		name        string
		environment []string
		want        string
	}{
		{name: "an engine that says nothing", want: "unassessed"},
		{name: "a server without reviewed advisories", environment: []string{"FIXTURE_SERVER_SCAN=supported"}, want: "unassessed"},
		{name: "an engine without a server", environment: []string{"FIXTURE_SERVER_SCAN=not-applicable"}, want: "not_applicable"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			target := scan(c, test.environment...)
			c.Assert(target.Applicability, qt.Equals, test.want)
			c.Assert(target.Inventory.Product, qt.Equals, "fixture")
			c.Assert(target.Assessments, qt.HasLen, 0)
		})
	}
}

// fixtureAdvisories is a reviewed snapshot for the fixture's release line 1.2.
const fixtureAdvisories = `{"schema_version": 2, "product": "fixture", "source": "https://example.org/advisories", "retrieved_at": "2027-01-01T00:00:00Z",
	"source_sha256": "HASH", "coverage": "complete", "covered_lines": ["1.2"], "advisories": [{"id": "CVE-2027-0001", "component": "core",
	"description": "A request can read another session's rows.", "url": "https://example.org/CVE-2027-0001", "cvss": "9.8",
	"ranges": [{"line": "1.2", "from": "1.2", "fixed": "1.2.5"}]}]}`

// The advisories a provider reviews for its engine are matched against the
// version its session reports.
func TestProviderAdvisorySnapshotReachesTheScan(t *testing.T) {
	for _, test := range []struct{ name, version, want string }{
		{name: "an affected version", version: "1.2.4", want: "affected"},
		{name: "a fixed version", version: "1.2.5", want: "fixed"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			snapshot := filepath.Join(c.TempDir(), "advisories.json")
			c.Assert(os.WriteFile(snapshot, []byte(strings.Replace(fixtureAdvisories, "HASH", strings.Repeat("ab", 32), 1)), 0o600), qt.IsNil)

			target := scan(c, "FIXTURE_SERVER_SCAN=supported", "FIXTURE_ADVISORY_SNAPSHOT="+snapshot, "FIXTURE_SERVER_VERSION="+test.version)

			c.Assert(target.Assessments, qt.HasLen, 1)
			c.Assert(target.Assessments[0].ID, qt.Equals, "CVE-2027-0001")
			c.Assert(target.Assessments[0].Status, qt.Equals, test.want)
		})
	}
}
