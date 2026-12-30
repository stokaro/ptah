package migrationlintgate_test

import (
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/builtintest"
	"ptah.run/internal/migrationlintgate"
	"ptah.run/migration/lint"
)

// The apply path is where a policy's server-version finally has a dialect to
// be resolved against: the configuration may leave the dialect out, and the
// connection reported it. Without the resolution a value that names no server
// is refused by `migrations lint` and accepted in silence by `migrations up`,
// on the same policy file (stokaro/ptah#3420).
func TestLoadPolicy_ServerVersion_HappyPath(t *testing.T) {
	t.Run("a version the connected dialect recognizes", func(t *testing.T) {
		c := qt.New(t)
		fsys := fstest.MapFS{
			lint.ConfigFileName: {Data: []byte("server-version: \"16\"\n")},
		}

		policy, err := migrationlintgate.LoadPolicy(builtintest.Runtime(), fsys, "postgres")

		c.Assert(err, qt.IsNil)
		c.Assert(policy.BlockingRules(), qt.Contains, "destructive/drop-table")
	})

	t.Run("no version at all", func(t *testing.T) {
		c := qt.New(t)
		fsys := fstest.MapFS{
			lint.ConfigFileName: {Data: []byte("dialect: postgres\n")},
		}

		_, err := migrationlintgate.LoadPolicy(builtintest.Runtime(), fsys, "postgres")

		c.Assert(err, qt.IsNil)
	})
}

func TestLoadPolicy_ServerVersion_FailurePath(t *testing.T) {
	t.Run("a version that names no server", func(t *testing.T) {
		c := qt.New(t)
		fsys := fstest.MapFS{
			lint.ConfigFileName: {Data: []byte("server-version: seventeen\n")},
		}

		_, err := migrationlintgate.LoadPolicy(builtintest.Runtime(), fsys, "postgres")

		c.Assert(err, qt.ErrorMatches, `"seventeen" is not a recognized postgres server version.*`)
	})

	t.Run("a version naming another product than the connection", func(t *testing.T) {
		c := qt.New(t)
		fsys := fstest.MapFS{
			lint.ConfigFileName: {Data: []byte("server-version: 10.11.6-MariaDB\n")},
		}

		_, err := migrationlintgate.LoadPolicy(builtintest.Runtime(), fsys, "postgres")

		c.Assert(err, qt.ErrorMatches, `.*mariadb.*`)
	})
}

func TestLoadPolicy_Oracle_HappyPath(t *testing.T) {
	c := qt.New(t)
	fsys := fstest.MapFS{
		lint.ConfigFileName: {Data: []byte("disabled-rules:\n  - file-form/file-name\n")},
	}

	policy, err := migrationlintgate.LoadPolicy(builtintest.Runtime(), fsys, "oracle")

	c.Assert(err, qt.IsNil)
	c.Assert(policy.BlockingRules(), qt.Contains, "destructive/drop-table")
}

// A version requires a release ladder.
func TestLoadPolicy_UnsupportedLintDialect_FailurePath(t *testing.T) {
	c := qt.New(t)
	fsys := fstest.MapFS{
		lint.ConfigFileName: {Data: []byte("server-version: \"23\"\n")},
	}

	_, err := migrationlintgate.LoadPolicy(builtintest.Runtime(), fsys, "otherdb")

	c.Assert(err, qt.ErrorMatches,
		`lint server-version "23" cannot be resolved against database dialect "otherdb".*`)
}

// The gate is what an Oracle apply actually runs, and it reaches further than
// LoadPolicy: AnalyzeWithPolicy hands the policy's target to AnalyzeFS, which
// resolves a default of its own when none was given. A refusal there fails
// every Oracle apply just as surely (stokaro/ptah#3420).
func TestAnalyze_Oracle_HappyPath(t *testing.T) {
	c := qt.New(t)
	fsys := fstest.MapFS{
		lint.ConfigFileName: {Data: []byte("disabled-rules:\n  - file-form/file-name\n")},
		"0000000001_drop_column.up.sql": {
			Data: []byte("ALTER TABLE users DROP COLUMN legacy;\n"),
		},
		"0000000001_drop_column.down.sql": {
			Data: []byte("ALTER TABLE users ADD COLUMN legacy TEXT;\n"),
		},
	}

	findings, err := migrationlintgate.Analyze(c.Context(), builtintest.Runtime(), fsys, migrationlintgate.Pending{Versions: []int64{1}}, "oracle", "")

	c.Assert(err, qt.IsNil)
	// The dialect-independent data-safety rule still protects the apply.
	c.Assert(findings, qt.Not(qt.HasLen), 0)
}
