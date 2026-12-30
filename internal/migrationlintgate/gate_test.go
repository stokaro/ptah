package migrationlintgate_test

import (
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/builtintest"
	"ptah.run/internal/migrationlintgate"
	"ptah.run/migration/lint"
)

func TestAnalyze_HappyPath_AppliesPolicy(t *testing.T) {
	c := qt.New(t)
	fsys := fstest.MapFS{
		lint.ConfigFileName: {
			Data: []byte("dialect: sqlite\ndisabled-rules:\n  - destructive/drop-column\n"),
		},
		"0000000001_drop_column.up.sql": {
			Data: []byte("ALTER TABLE users DROP COLUMN legacy;\n"),
		},
		"0000000001_drop_column.down.sql": {
			Data: []byte("ALTER TABLE users ADD COLUMN legacy TEXT;\n"),
		},
	}

	findings, err := migrationlintgate.Analyze(c.Context(), builtintest.Runtime(), fsys, migrationlintgate.Pending{Versions: []int64{1}}, "sqlite", "")

	c.Assert(err, qt.IsNil)
	c.Assert(findings, qt.HasLen, 0)
}

func TestLoadPolicy_FailurePath_DialectMismatch(t *testing.T) {
	c := qt.New(t)
	fsys := fstest.MapFS{
		lint.ConfigFileName: {
			Data: []byte("dialect: postgres\n"),
		},
	}

	_, err := migrationlintgate.LoadPolicy(builtintest.Runtime(), fsys, "sqlite")

	c.Assert(err, qt.ErrorMatches, `lint dialect "postgres" does not match database dialect "sqlite"`)
}

func TestAnalyze_FailurePath_InvalidPolicy(t *testing.T) {
	c := qt.New(t)
	fsys := fstest.MapFS{
		lint.ConfigFileName: {
			Data: []byte("rules:\n  destructive/drop-table:\n    exclude:\n      - '[legacy/**'\n"),
		},
		"0000000001_drop.up.sql": {
			Data: []byte("DROP TABLE users;\n"),
		},
		"0000000001_drop.down.sql": {
			Data: []byte("CREATE TABLE users (id INTEGER);\n"),
		},
	}

	findings, err := migrationlintgate.Analyze(c.Context(), builtintest.Runtime(), fsys, migrationlintgate.Pending{Versions: []int64{1}}, "sqlite", "")

	c.Assert(err, qt.ErrorMatches, `.*rule destructive/drop-table has invalid exclude pattern "\[legacy/\*\*": syntax error in pattern`)
	c.Assert(findings, qt.IsNil)
}

func TestLoadPolicy_FailurePath_UnregisteredRuleSelectors(t *testing.T) {
	tests := []struct {
		name   string
		config string
	}{
		{
			name:   "disabled rule selector",
			config: "disabled-rules:\n  - design/zz404\n",
		},
		{
			name:   "configured rule selector",
			config: "rules:\n  design/zz404:\n    severity: error\n",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			fsys := fstest.MapFS{
				lint.ConfigFileName: {Data: []byte(test.config)},
			}

			_, err := migrationlintgate.LoadPolicy(builtintest.Runtime(), fsys, "sqlite")

			c.Assert(err, qt.ErrorMatches, `.*"design/zz404" is not the name of a .*lint rule; .*`)
		})
	}
}

func TestLoadPolicy_FailurePath_NonNormalizedExclusionGlob(t *testing.T) {
	c := qt.New(t)
	fsys := fstest.MapFS{
		lint.ConfigFileName: {
			Data: []byte("rules:\n  destructive/drop-table:\n    exclude:\n      - '**/../**'\n"),
		},
	}

	_, err := migrationlintgate.LoadPolicy(builtintest.Runtime(), fsys, "sqlite")

	c.Assert(err, qt.ErrorMatches, `.*rule destructive/drop-table has invalid exclude pattern "\*\*/\.\./\*\*": pattern must be a normalized slash-separated path`)
}

func TestApplyGateStillReportsGuardedDrops(t *testing.T) {
	c := qt.New(t)
	fsys := fstest.MapFS{
		"0000000001_drop_table.up.sql": {Data: []byte(`-- +ptah check assert="SELECT NOT EXISTS (SELECT 1 FROM users)"
DROP TABLE users;`)},
		"0000000001_drop_table.down.sql": {Data: []byte("CREATE TABLE users(id int);")},
	}
	findings, err := migrationlintgate.Analyze(c.Context(), builtintest.Runtime(), fsys, migrationlintgate.Pending{Versions: []int64{1}}, "sqlite", "")
	c.Assert(err, qt.IsNil)
	c.Assert(findings, qt.HasLen, 1)
	c.Assert(findings[0].Rule, qt.Equals, "destructive/drop-table")
}
