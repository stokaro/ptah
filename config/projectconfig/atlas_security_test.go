package projectconfig_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/config/projectconfig"
)

func TestParseAtlasSecurityScan_HappyPath(t *testing.T) {
	rows := []struct {
		name    string
		global  string
		body    string
		want    *projectconfig.SecurityScan
		ignored []string
	}{
		{name: "no block"},
		{
			name: "every setting, as identifiers",
			body: "  security {\n    min_severity = ELEVATED\n    fail_on = HIGH\n    cve {\n      min_severity = CRITICAL\n      ignore = [\"CVE-2026-18022\"]\n    }\n  }\n",
			want: &projectconfig.SecurityScan{
				MinSeverity: "ELEVATED", FailOn: "HIGH", CVEMinSeverity: "CRITICAL",
				Ignore: []string{"CVE-2026-18022"}, IgnoreSet: true, Filename: "atlas.hcl", Line: 4,
			},
		},
		{
			name: "levels as strings and an expression",
			body: "  security {\n    min_severity = \"NORMAL\"\n    fail_on = atlas.env == \"prod\" ? HIGH : CRITICAL\n  }\n",
			want: &projectconfig.SecurityScan{MinSeverity: "NORMAL", FailOn: "CRITICAL", Filename: "atlas.hcl", Line: 4},
		},
		{
			name: "another string is left to the command that reads it",
			body: "  security {\n    fail_on = \"MEDIUM\"\n  }\n",
			want: &projectconfig.SecurityScan{FailOn: "MEDIUM", Filename: "atlas.hcl", Line: 4},
		},
		{
			name:   "the env takes what it does not set from the file",
			global: "security {\n  min_severity = NORMAL\n  fail_on = HIGH\n  cve {\n    min_severity = ELEVATED\n    ignore = [\"CVE-2026-1\"]\n  }\n}\n",
			body:   "  security {\n    min_severity = HIGH\n  }\n",
			want: &projectconfig.SecurityScan{
				MinSeverity: "HIGH", FailOn: "HIGH", CVEMinSeverity: "ELEVATED",
				Ignore: []string{"CVE-2026-1"}, IgnoreSet: true, Filename: "atlas.hcl", Line: 12,
			},
		},
		{
			name:   "an empty list in the env replaces the one of the file",
			global: "security {\n  cve {\n    ignore = [\"CVE-2026-1\"]\n  }\n}\n",
			body:   "  security {\n    cve {\n      ignore = []\n    }\n  }\n",
			want:   &projectconfig.SecurityScan{Ignore: make([]string, 0), IgnoreSet: true, Filename: "atlas.hcl", Line: 9},
		},
		{
			name: "what has no effect is reported",
			body: "  security {\n    cve {\n      timeout = \"10s\"\n    }\n    notify {\n      on = [FINDINGS]\n    }\n    future {}\n  }\n",
			want: &projectconfig.SecurityScan{Filename: "atlas.hcl", Line: 4}, ignored: []string{"timeout", "notify", "future"},
		},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			cfg, err := projectconfig.ParseAtlas(append([]byte(row.global), driftEnv(row.body)...), "atlas.hcl", "local")

			c.Assert(err, qt.IsNil)
			c.Assert(cfg.SecurityScan, qt.DeepEquals, row.want)
			c.Assert(ignoredNames(cfg), qt.DeepEquals, append(make([]string, 0), row.ignored...))
		})
	}
}

func TestParseAtlasSecurityScan_FailurePath(t *testing.T) {
	rows := []struct {
		name    string
		body    string
		wantErr string
	}{
		{
			name:    "an identifier that names no level",
			body:    "  security {\n    fail_on = MEDIUM\n  }\n",
			wantErr: `cannot evaluate atlas\.hcl "fail_on" at atlas\.hcl:5: .*There is no variable named "MEDIUM".*`,
		},
		{
			name:    "a number",
			body:    "  security {\n    min_severity = 7\n  }\n",
			wantErr: `atlas\.hcl "min_severity" at atlas\.hcl:5 must be NORMAL, ELEVATED, HIGH or CRITICAL`,
		},
		{
			name:    "an ignore that is not a list",
			body:    "  security {\n    cve {\n      ignore = \"CVE-2026-1\"\n    }\n  }\n",
			wantErr: `.*"ignore" at atlas\.hcl:6.*`,
		},
		{
			name:    "two cve checks",
			body:    "  security {\n    cve {}\n    cve {}\n  }\n",
			wantErr: `unsupported atlas\.hcl construct "cve" at atlas\.hcl:6`,
		},
		{
			name:    "two blocks",
			body:    "  security {}\n  security {}\n",
			wantErr: `.*"security" at atlas\.hcl:5`,
		},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			cfg, err := projectconfig.ParseAtlas(driftEnv(row.body), "atlas.hcl", "local")

			c.Assert(err, qt.ErrorMatches, row.wantErr)
			c.Assert(cfg.SecurityScan, qt.IsNil)
		})
	}
}

// Under community compatibility the block is an unknown name, as it is to the
// pinned binary: its strings are ignored and its identifiers are unknown
// variables.
func TestParseAtlasSecurityScan_CommunityCompatibility(t *testing.T) {
	t.Run("a string", func(t *testing.T) {
		c := qt.New(t)
		cfg, err := projectconfig.ParseAtlasWithOptions(driftEnv("  security {\n    fail_on = \"HIGH\"\n  }\n"), "atlas.hcl",
			projectconfig.AtlasLoadOptions{EnvName: "local", IgnoreTests: true})
		c.Assert(err, qt.IsNil)
		c.Assert(cfg.SecurityScan, qt.IsNil)
		c.Assert(ignoredNames(cfg), qt.DeepEquals, []string{"security"})
	})
	t.Run("an identifier", func(t *testing.T) {
		c := qt.New(t)
		_, err := projectconfig.ParseAtlasWithOptions(driftEnv("  security {\n    fail_on = HIGH\n  }\n"), "atlas.hcl",
			projectconfig.AtlasLoadOptions{EnvName: "local", IgnoreTests: true})
		c.Assert(err, qt.ErrorMatches, `.*There is no variable named "HIGH".*`)
	})
}

// TestSecurityScanOrigin pins the phrase a diagnostic names the block by.
func TestSecurityScanOrigin(t *testing.T) {
	c := qt.New(t)
	c.Assert(projectconfig.SecurityScan{Filename: "deploy/atlas.hcl", Line: 12}.Origin(), qt.Equals,
		"atlas.hcl security at deploy/atlas.hcl:12")
}
